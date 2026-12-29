// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The detail window over random calls: who is in it, what they do, and a
//! host that moves its window at any moment, also while a new order is
//! held back. Judged on what a subscriber was last given, since that is
//! all a host has to draw from.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;

use super::*;
use crate::tile::TileKind;

const MEMBERS: usize = 10;
const KINDS: [MediaStreamKind; 3] = [
    MediaStreamKind::Microphone,
    MediaStreamKind::Camera,
    MediaStreamKind::ScreenShare,
];

#[derive(Clone, Debug)]
enum Step {
    /// Their membership arrives or goes; what they publish on the SFU
    /// is not touched, so either can come first.
    Membership(usize),
    /// Publishes, unpublishes, mutes or unmutes one kind.
    Track(usize, usize),
    Mute(usize, usize),
    LeaveSfu(usize),
    /// The SFU's snapshot of who speaks, one bit per member.
    Speakers(u16),
    Hand(usize),
    /// Ranks, and tiles by name, whether or not they exist.
    Window {
        offset: u32,
        len: u32,
        also: Vec<(usize, bool)>,
    },
    Threshold(u32),
    Wait(u64),
}

fn step() -> impl Strategy<Value = Step> {
    let member = 0..MEMBERS;
    let kind = 0..KINDS.len();
    prop_oneof![
        5 => member.clone().prop_map(Step::Membership),
        5 => (member.clone(), kind.clone()).prop_map(|(m, k)| Step::Track(m, k)),
        3 => (member.clone(), kind).prop_map(|(m, k)| Step::Mute(m, k)),
        1 => member.clone().prop_map(Step::LeaveSfu),
        3 => any::<u16>().prop_map(Step::Speakers),
        2 => member.clone().prop_map(Step::Hand),
        5 => (
            0u32..14,
            prop_oneof![0u32..8, Just(u32::MAX)],
            proptest::collection::vec((member, any::<bool>()), 0..3),
        )
            .prop_map(|(offset, len, also)| Step::Window { offset, len, also }),
        1 => (0u32..8).prop_map(Step::Threshold),
        6 => prop_oneof![1u64..350, Just(1500), Just(4000)].prop_map(Step::Wait),
    ]
}

fn name(member: usize) -> String {
    format!("m{member}")
}

fn tile_id(member: usize, is_share: bool) -> TileId {
    TileId {
        member_id: name(member),
        kind: if is_share {
            TileKind::ScreenShare
        } else {
            TileKind::Person
        },
    }
}

/// What the call is, told from the steps alone.
#[derive(Default)]
struct Model {
    members: BTreeSet<usize>,
    /// Whether each published stream is muted.
    tracks: BTreeMap<(usize, usize), bool>,
    speaking: BTreeSet<usize>,
    /// Has spoken since their membership arrived.
    has_spoken: BTreeSet<usize>,
    hands: BTreeMap<usize, u64>,
    hands_raised: u64,
    window: DetailWindow,
    threshold: usize,
}

impl Model {
    fn tiles(&self) -> HashMap<TileId, (usize, bool)> {
        let people = self.members.iter().map(|m| (*m, false));
        let shares = self
            .members
            .iter()
            .filter(|m| self.tracks.contains_key(&(**m, 2)))
            .map(|m| (*m, true));
        people
            .chain(shares)
            .map(|(m, share)| (tile_id(m, share), (m, share)))
            .collect()
    }

    fn is_live(&self, member: usize, kind: usize) -> bool {
        self.tracks.get(&(member, kind)) == Some(&false)
    }

    /// Every third member's membership carries no time.
    fn joined_at(member: usize) -> Option<u64> {
        (!member.is_multiple_of(3)).then(|| 1000 - member as u64)
    }

    /// Whether `a` may come right before `b` once nothing is pending.
    /// Who spoke last is not modelled, so two tiles only that could
    /// tell apart may come either way.
    fn may_precede(&self, a: (usize, bool), b: (usize, bool), by_activity: bool) -> bool {
        let hand = |m: usize| self.hands.get(&m).copied().unwrap_or(u64::MAX);
        let activity = |(m, share): (usize, bool)| {
            (
                hand(m),
                !self.speaking.contains(&m),
                !self.is_live(m, if share { 2 } else { 1 }),
            )
        };
        let joined = |(m, _): (usize, bool)| (Self::joined_at(m).unwrap_or(u64::MAX), name(m));
        if a.1 != b.1 {
            return a.1;
        }
        if by_activity {
            if activity(a) != activity(b) {
                return activity(a) < activity(b);
            }
            if self.has_spoken.contains(&a.0) || self.has_spoken.contains(&b.0) {
                return true;
            }
        }
        joined(a) < joined(b)
    }

    /// Holds whenever the engine has handled what it was sent, a held
    /// order included.
    fn check(&self, given: &TileRoster) -> Result<(), TestCaseError> {
        let tiles = self.tiles();
        let order: Vec<&TileId> = given.order.iter().map(|tile| &tile.id).collect();
        let unique: HashSet<&TileId> = order.iter().copied().collect();
        prop_assert_eq!(unique.len(), order.len(), "a tile is listed twice");
        for id in &order {
            prop_assert!(tiles.contains_key(*id), "{:?} is gone but listed", id);
        }

        let ranks = self.window.offset as usize
            ..(self.window.offset as usize).saturating_add(self.window.len as usize);
        let wanted: Vec<TileId> = order
            .iter()
            .enumerate()
            .filter(|(rank, id)| ranks.contains(rank) || self.window.also.contains(**id))
            .map(|(_, id)| (*id).clone())
            .collect();
        let detail: Vec<TileId> = given.detail.iter().map(CallTile::id).collect();
        prop_assert_eq!(detail, wanted, "not the records asked for");

        for record in &given.detail {
            let (member, share) = tiles[&record.id()];
            let expected = (
                self.is_live(member, if share { 2 } else { 1 }),
                !self.is_live(member, 0),
                self.speaking.contains(&member),
                self.hands.get(&member).copied(),
            );
            let actual = (
                record.has_video,
                record.microphone_muted,
                record.speaking,
                record.hand_raised_at_ms,
            );
            prop_assert_eq!(actual, expected, "stale record of {:?}", record.id());
        }
        Ok(())
    }

    /// Holds as well once every timer has run out.
    fn check_settled(&self, given: &TileRoster) -> Result<(), TestCaseError> {
        self.check(given)?;
        let tiles = self.tiles();
        prop_assert_eq!(given.order.len(), tiles.len(), "a tile is missing");
        let by_activity = tiles.len() > self.threshold;
        for pair in given.order.windows(2) {
            prop_assert!(
                self.may_precede(tiles[&pair[0].id], tiles[&pair[1].id], by_activity),
                "{:?} is ranked before {:?}",
                pair[0].id,
                pair[1].id
            );
        }
        Ok(())
    }
}

fn send_speakers(model: &Model, connection: &UnboundedSender<ConnectionEvent>) {
    let names: Vec<String> = model.speaking.iter().map(|m| name(*m)).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    connection.send(speakers(&names)).unwrap();
}

fn apply(
    step: &Step,
    model: &mut Model,
    fx: &Fixture,
    connection: &UnboundedSender<ConnectionEvent>,
) {
    match step {
        Step::Membership(m) => {
            if !model.members.remove(m) {
                model.members.insert(*m);
            }
            model.speaking.remove(m);
            model.has_spoken.remove(m);
            let memberships = std::iter::once(member("own", "@alice:example.org"))
                .chain(model.members.iter().map(|m| JoinedMembership {
                    origin_server_ts: Model::joined_at(*m),
                    ..member(&name(*m), &format!("@{}:example.org", name(*m)))
                }))
                .collect();
            fx.memberships.send(memberships).unwrap();
        }
        Step::Track(m, k) => {
            let identity = format!("id-{}", name(*m));
            let kind = KINDS[*k];
            let event = if model.tracks.remove(&(*m, *k)).is_some() {
                ConnectionEvent::TrackRemoved { identity, kind }
            } else {
                model.tracks.insert((*m, *k), false);
                ConnectionEvent::TrackAdded {
                    identity,
                    kind,
                    track: Arc::new(FakeTrack::new(kind)),
                }
            };
            connection.send(event).unwrap();
        }
        Step::Mute(m, k) => {
            let Some(muted) = model.tracks.get_mut(&(*m, *k)) else {
                return;
            };
            *muted = !*muted;
            let identity = format!("id-{}", name(*m));
            let kind = KINDS[*k];
            let event = if *muted {
                ConnectionEvent::TrackMuted { identity, kind }
            } else {
                ConnectionEvent::TrackUnmuted { identity, kind }
            };
            connection.send(event).unwrap();
        }
        Step::LeaveSfu(m) => {
            if model.speaking.remove(m) {
                send_speakers(model, connection);
            }
            let identity = format!("id-{}", name(*m));
            // The transport reports each track going, then them.
            for (k, kind) in KINDS.into_iter().enumerate() {
                if model.tracks.remove(&(*m, k)).is_some() {
                    let identity = identity.clone();
                    connection
                        .send(ConnectionEvent::TrackRemoved { identity, kind })
                        .unwrap();
                }
            }
            connection
                .send(ConnectionEvent::RemoteLeft { identity })
                .unwrap();
        }
        Step::Speakers(mask) => {
            let members = model.members.iter().copied();
            model.speaking = members.filter(|m| mask & (1 << m) != 0).collect();
            model.has_spoken.extend(&model.speaking);
            send_speakers(model, connection);
        }
        Step::Hand(m) => {
            if model.hands.remove(m).is_none() {
                model.hands_raised += 1;
                model.hands.insert(*m, model.hands_raised);
            }
            let hands = model.hands.iter().map(|(m, at)| hand(&name(*m), *at));
            fx.raised_hands.send(hands.collect()).unwrap();
        }
        Step::Window { offset, len, also } => {
            let also = also.iter().map(|(m, share)| tile_id(*m, *share));
            model.window = DetailWindow {
                offset: *offset,
                len: *len,
                also: also.collect(),
            };
            fx.engine
                .set_detail_window(*offset, *len, model.window.also.clone());
        }
        Step::Threshold(tiles) => {
            model.threshold = *tiles as usize;
            fx.engine.set_ranking_threshold(*tiles);
        }
        Step::Wait(_) => {}
    }
}

async fn run(steps: Vec<Step>) -> Result<(), TestCaseError> {
    let fx = fixture();
    in_call(&fx).await;
    let connection = adopt(&fx);
    settle(&fx.engine).await;
    let given = Arc::new(StdMutex::new(fx.engine.tiles()));
    let mut tiles = fx.engine.subscribe_tiles();
    let sink = given.clone();
    tokio::spawn(async move {
        while tiles.changed().await.is_ok() {
            *sink.lock().unwrap() = tiles.borrow_and_update().clone();
        }
    });

    let mut model = Model::default();
    // Steps between two waits reach the engine together, in an order
    // `select!` picks. Not so around a membership or a speaker
    // snapshot: a snapshot naming someone unknown is dropped until the
    // SFU sends the next, and which came first would decide it.
    for step in steps {
        let is_ordered = matches!(step, Step::Membership(_) | Step::Speakers(_));
        if is_ordered {
            after(1).await;
        }
        apply(&step, &mut model, &fx, &connection);
        if let Step::Wait(ms) = step {
            after(ms).await;
            let given = given.lock().unwrap().clone();
            if ms >= 4000 {
                model.check_settled(&given)?;
            } else {
                model.check(&given)?;
            }
        }
    }
    after(4000).await;
    let given = given.lock().unwrap().clone();
    model.check_settled(&given)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// C12: the records are those of the last window declared, over
    /// the order they come with, whatever happened on the way.
    #[test]
    fn a_host_is_given_the_records_of_the_window_it_declared(
        steps in proptest::collection::vec(step(), 1..60),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(run(steps))?;
    }
}
