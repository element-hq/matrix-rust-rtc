// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The call engine over a fake transport whose connection events each test
//! sends itself. The shared fixture is here; larger topics have their own file.

use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use futures_core::stream::BoxStream;
use futures_util::StreamExt;
use matrix_rtc_call::{CallEnd, CallStatus};
use matrix_rtc_core::{EventOrigin, LeaveCode, LiveKitTransport, RtcTransport};

use crate::event::FrameEncryptionDiagnostic;
use matrix_rtc_core::KeyRejection;
use tokio::sync::mpsc::UnboundedSender;

use super::*;
use matrix_rtc_transport::pool::{CONSTRAINTS_DEBOUNCE, IDLE_GRACE};
use matrix_rtc_transport::{
    AudioFrame, LocalTrackHandle, OwnMemberClaims, SpeakingParticipant, VideoSourceConfig,
};

mod detail_window;
mod resilience;
mod stability;
mod tiles;

const OWN_FOCUS: &str = "https://sfu.example.org";
const PEER_FOCUS: &str = "https://sfu-b.example.org";

/// Shared observable state of the fake transport: which keys got
/// connected/closed, and the live event senders per key.
#[derive(Default)]
struct TransportState {
    connects: StdMutex<Vec<String>>,
    closes: StdMutex<Vec<String>>,
    senders: StdMutex<HashMap<String, UnboundedSender<ConnectionEvent>>>,
    /// Number of connect attempts (per key) that fail before succeeding.
    fail_attempts: AtomicU32,
    /// `(connection_key, kind, muted)` of every publish call.
    published: StdMutex<Vec<(String, MediaStreamKind, bool)>>,
    /// `(identity, kind, resolved)` of every apply_constraints call.
    applied: StdMutex<
        Vec<(
            String,
            MediaStreamKind,
            matrix_rtc_transport::ResolvedConstraints,
        )>,
    >,
    /// `(kind, muted)` of every local mute call that reached the transport.
    local_mutes: StdMutex<Vec<(MediaStreamKind, bool)>>,
    /// Kind of every unpublish call that reached the transport.
    unpublished: StdMutex<Vec<MediaStreamKind>>,
    /// Makes the next unpublish calls fail at the transport.
    fail_unpublish: AtomicBool,
    /// What a key's token is for, where it is not a connection of its
    /// own (067).
    resolved: StdMutex<HashMap<String, matrix_rtc_transport::ResolvedConnection>>,
    /// Whether our own handle's connects succeed.
    own_connects: AtomicBool,
    /// Closes and our own handle's connects, in order.
    order: StdMutex<Vec<String>>,
}

struct FakeTransport {
    state: Arc<TransportState>,
}

#[async_trait::async_trait]
impl MediaTransport for FakeTransport {
    fn transport_type(&self) -> &'static str {
        "fake"
    }

    fn connection_key(&self, transport: &RtcTransport, _publisher_user_id: &str) -> Option<String> {
        match transport {
            RtcTransport::LiveKit(livekit) => livekit.livekit_service_url().map(str::to_owned),
            RtcTransport::Unsupported(_) => None,
        }
    }

    fn remote_identity(&self, member: &JoinedMembership) -> Option<matrix_rtc_core::RtcIdentity> {
        // A member whose id starts with `both-` stands for one publishing
        // both LiveKit token flows (spec 049): `h-…` or `id-…` on the SFU.
        if member.member_id.starts_with("both-") {
            return Some(matrix_rtc_core::RtcIdentity::Transition {
                hashed: format!("h-{}", member.member_id),
                legacy: format!("id-{}", member.member_id),
            });
        }
        Some(format!("id-{}", member.member_id).into())
    }

    fn prepare(
        &self,
        connection_key: &str,
        _ctx: &ConnectionContext,
    ) -> Box<dyn TransportConnection> {
        Box::new(FakeConnection {
            key: connection_key.to_owned(),
            state: self.state.clone(),
            peer: true,
        })
    }
}

struct FakeConnection {
    key: String,
    state: Arc<TransportState>,
    /// A handle the pool prepared for a peer's focus, not our own.
    peer: bool,
}

#[async_trait::async_trait]
impl TransportConnection for FakeConnection {
    fn connection_key(&self) -> &str {
        &self.key
    }

    async fn publish(
        &self,
        options: PublishOptions,
    ) -> Result<Arc<dyn LocalTrackHandle>, TransportError> {
        self.state
            .published
            .lock()
            .unwrap()
            .push((self.key.clone(), options.kind, options.muted));
        Ok(Arc::new(FakeLocalTrack::new(
            options.kind,
            Arc::clone(&self.state),
        )))
    }

    async fn apply_constraints(
        &self,
        identity: &str,
        kind: MediaStreamKind,
        resolved: matrix_rtc_transport::ResolvedConstraints,
    ) -> Result<(), TransportError> {
        self.state
            .applied
            .lock()
            .unwrap()
            .push((identity.to_owned(), kind, resolved));
        Ok(())
    }

    async fn resolve(
        &self,
        _fresh_token: bool,
    ) -> Result<matrix_rtc_transport::ResolvedConnection, TransportError> {
        let resolved = self.state.resolved.lock().unwrap().get(&self.key).cloned();
        Ok(
            resolved.unwrap_or_else(|| matrix_rtc_transport::ResolvedConnection {
                sfu: self.key.clone(),
                room: "room".to_owned(),
                identity: "me".to_owned(),
            }),
        )
    }

    async fn reconnect(&self) -> Result<mpsc::UnboundedReceiver<ConnectionEvent>, TransportError> {
        if !self.peer {
            // Our own handle: connectable only where a test says so.
            if !self.state.own_connects.load(Ordering::SeqCst) {
                return Err(TransportError::Unsupported("not in this test".into()));
            }
            self.state
                .order
                .lock()
                .unwrap()
                .push(format!("connect own {}", self.key));
            let (tx, rx) = mpsc::unbounded_channel();
            self.state
                .senders
                .lock()
                .unwrap()
                .insert(self.key.clone(), tx);
            return Ok(rx);
        }
        self.state.connects.lock().unwrap().push(self.key.clone());
        if self.state.fail_attempts.load(Ordering::SeqCst) > 0 {
            self.state.fail_attempts.fetch_sub(1, Ordering::SeqCst);
            return Err(TransportError::Connect("fake failure".into()));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        self.state
            .senders
            .lock()
            .unwrap()
            .insert(self.key.clone(), tx);
        Ok(rx)
    }

    async fn close(&self) -> Result<(), TransportError> {
        self.state.closes.lock().unwrap().push(self.key.clone());
        self.state
            .order
            .lock()
            .unwrap()
            .push(format!("close {}", self.key));
        Ok(())
    }
}

struct FakeLocalTrack {
    kind: MediaStreamKind,
    state: Arc<TransportState>,
}

impl FakeLocalTrack {
    fn new(kind: MediaStreamKind, state: Arc<TransportState>) -> Self {
        Self { kind, state }
    }
}

#[async_trait::async_trait]
impl LocalTrackHandle for FakeLocalTrack {
    fn kind(&self) -> MediaStreamKind {
        self.kind
    }

    fn set_muted(&self, muted: bool) -> Result<(), TransportError> {
        self.state
            .local_mutes
            .lock()
            .unwrap()
            .push((self.kind, muted));
        Ok(())
    }

    async fn unpublish(&self) -> Result<(), TransportError> {
        if self.state.fail_unpublish.load(Ordering::SeqCst) {
            return Err(TransportError::Closed("fake unpublish failure".into()));
        }
        self.state.unpublished.lock().unwrap().push(self.kind);
        Ok(())
    }
}

fn fake_connection(
    state: &Arc<TransportState>,
    key: &str,
) -> (
    Box<dyn TransportConnection>,
    mpsc::UnboundedReceiver<ConnectionEvent>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    state.senders.lock().unwrap().insert(key.to_owned(), tx);
    (
        Box::new(FakeConnection {
            key: key.to_owned(),
            state: state.clone(),
            peer: false,
        }),
        rx,
    )
}

struct FakeTrack {
    kind: MediaStreamKind,
    /// What `receive_stats` reports; `None` models a transport with no
    /// counters (the trait default).
    stats: Option<ReceiveStats>,
    /// A barrier every `receive_stats` waits at before answering, so a
    /// test can prove several were in flight together.
    gate: Option<Arc<tokio::sync::Barrier>>,
}

impl FakeTrack {
    fn new(kind: MediaStreamKind) -> Self {
        Self {
            kind,
            stats: None,
            gate: None,
        }
    }

    fn with_stats(kind: MediaStreamKind, stats: ReceiveStats) -> Self {
        Self {
            kind,
            stats: Some(stats),
            gate: None,
        }
    }
}

#[async_trait::async_trait]
impl RemoteTrackHandle for FakeTrack {
    fn kind(&self) -> MediaStreamKind {
        self.kind
    }

    fn audio_frames(&self) -> Option<BoxStream<'static, AudioFrame>> {
        let frame = AudioFrame {
            data: vec![1, -1],
            sample_rate: 48_000,
            num_channels: 1,
            samples_per_channel: 2,
        };
        Some(futures_util::stream::iter([frame]).boxed())
    }

    async fn receive_stats(&self) -> Option<ReceiveStats> {
        if let Some(gate) = &self.gate {
            gate.wait().await;
        }
        self.stats.clone()
    }
}

fn member_on(member_id: &str, user_id: &str, focus: &str) -> JoinedMembership {
    JoinedMembership {
        room_id: "!room:example.org".to_owned(),
        slot_id: "m.call#room".to_owned(),
        sender: user_id.to_owned(),
        origin: EventOrigin::encrypted(Some("DEVICE".to_owned())),
        sticky_key: member_id.to_owned(),
        member_id: member_id.to_owned(),
        membership_event_id: None,
        membership_ts: None,
        origin_server_ts: None,
        application: "m.call".into(),
        transports: vec![RtcTransport::LiveKit(LiveKitTransport::service(
            focus.to_owned(),
        ))],
        can_subscribe: vec!["livekit".to_owned()],
    }
}

fn member(member_id: &str, user_id: &str) -> JoinedMembership {
    member_on(member_id, user_id, OWN_FOCUS)
}

struct Fixture {
    engine: CallEngine,
    events: broadcast::Receiver<CallEvent>,
    memberships: watch::Sender<Vec<JoinedMembership>>,
    raised_hands: watch::Sender<Vec<RaisedHand>>,
    reactions: broadcast::Sender<ReceivedReaction>,
    ended: watch::Sender<Option<LeaveReason>>,
    signalling: watch::Sender<SignallingHealth>,
    lapsed: watch::Sender<bool>,
    /// The status a call would show, our media already connected.
    status: watch::Receiver<CallStatus>,
    state: Arc<TransportState>,
}

fn fixture() -> Fixture {
    fixture_with(StabilityConfig::default())
}

fn fixture_with(stability: StabilityConfig) -> Fixture {
    let mut fx = unsubscribed_fixture(stability);
    fx.events = fx.engine.subscribe_events();
    fx
}

/// A fixture whose `events` is a placeholder: nothing has subscribed to
/// the engine yet, so the first `subscribe_events` is still to come.
fn unsubscribed_fixture(stability: StabilityConfig) -> Fixture {
    let state = Arc::new(TransportState::default());
    let (memberships, memberships_rx) = watch::channel(Vec::new());
    let (raised_hands, raised_hands_rx) = watch::channel(Vec::new());
    let (reactions, reactions_rx) = broadcast::channel(8);
    let (ended, ended_rx) = watch::channel(None);
    let (signalling, signalling_rx) = watch::channel(SignallingHealth::Reachable);
    let (lapsed, lapsed_rx) = watch::channel(false);
    let (media_status, status) = MediaStatusReporter::standalone();
    media_status.connected();
    let engine = CallEngine::new(
        EngineConfig {
            transports: vec![Arc::new(FakeTransport {
                state: state.clone(),
            })],
            own_member_id: "own".to_owned(),
            ctx: ConnectionContext {
                room_id: "!room:example.org".to_owned(),
                slot_id: "m.call#room".to_owned(),
                member: OwnMemberClaims {
                    member_id: "own".to_owned(),
                    user_id: "@alice:example.org".to_owned(),
                    device_id: "DEVICE".to_owned(),
                },
                e2ee: true,
            },
            own_connection_key: Some(OWN_FOCUS.to_owned()),
            raised_hands: Some(raised_hands_rx),
            reactions: Some(reactions_rx),
            ended: Some(ended_rx),
            media_status: Some(media_status),
            stability,
            signalling: Some(signalling_rx),
            own_membership_lapsed: Some(lapsed_rx),
            own_reconnect_budget: matrix_rtc_transport::pool::OWN_RECONNECT_BUDGET,
            sfu_fallback: false,
        },
        memberships_rx,
    );
    Fixture {
        engine,
        events: broadcast::channel(1).1,
        memberships,
        raised_hands,
        reactions,
        ended,
        signalling,
        lapsed,
        status,
        state,
    }
}

fn degraded(fx: &Fixture) -> Option<bool> {
    match *fx.status.borrow() {
        CallStatus::Connected { degraded, .. } => Some(degraded),
        _ => None,
    }
}

/// Events emitted before anyone subscribes reach the first subscriber.
/// Hosts replay held keys while media is still connecting, before they
/// subscribe; with a plain broadcast those `KeyImported`s were dropped, and
/// each host had to get its call order right to see them.
#[tokio::test]
async fn the_first_subscriber_sees_events_from_before_it_subscribed() {
    let fx = unsubscribed_fixture(StabilityConfig::default());

    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    fx.engine.notify_key_imported("id-bob", 0);
    wait_until(|| fx.engine.participants().len() == 2).await;
    tokio::task::yield_now().await;

    let mut events = fx.engine.subscribe_events();
    assert_eq!(
        next_event(&mut events).await,
        CallEvent::ParticipantJoined {
            member_id: "bob".to_owned(),
            user_id: "@bob:example.org".to_owned(),
            participant_count: 2,
        }
    );
    assert_eq!(
        next_event(&mut events).await,
        CallEvent::KeyImported {
            member_id: "bob".to_owned(),
            identity: "id-bob".to_owned(),
            key_index: 0,
        }
    );
}

fn participant(fx: &Fixture, member_id: &str) -> Participant {
    fx.engine
        .participants()
        .into_iter()
        .find(|p| p.member_id == member_id)
        .unwrap()
}

fn reaction_from(member_id: &str) -> ReceivedReaction {
    ReceivedReaction {
        member_id: member_id.to_owned(),
        sender: format!("@{member_id}:example.org"),
        emoji: "👏".to_owned(),
        name: "clapping".to_owned(),
        sound: matrix_rtc_call::ReactionSound::Named("clap".to_owned()),
    }
}

fn clapped(member_id: &str) -> CallEvent {
    CallEvent::Reaction {
        member_id: member_id.to_owned(),
        emoji: "👏".to_owned(),
        name: "clapping".to_owned(),
        sound: "clap".to_owned(),
    }
}

/// The hands up when we arrive, and the hand a member arrives with, are
/// state on the roster, not news. The core accepts a live hand only once
/// it knows the membership, so a hand that was up before we saw the member
/// comes from the relations backfill. The reaction after them is the first
/// event: nothing about a hand came before it.
#[tokio::test]
async fn hands_already_up_are_on_the_roster_but_not_announced() {
    let mut fx = fixture();
    let backfilled = |member_id: &str, raised_at_ms: u64| RaisedHand {
        from_backfill: true,
        ..hand(member_id, raised_at_ms)
    };

    // Known before the membership: parked, then applied.
    fx.raised_hands.send(vec![backfilled("bob", 42)]).unwrap();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    wait_until(|| participant(&fx, "bob").hand_raised_at_ms == Some(42)).await;
    assert_eq!(participant(&fx, "bob").hand_raised_position, Some(1));

    // Carol arrives with her hand up.
    fx.raised_hands
        .send(vec![backfilled("bob", 42), backfilled("carol", 50)])
        .unwrap();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "carol".to_owned(),
            user_id: "@carol:example.org".to_owned(),
            participant_count: 3,
        }
    );
    wait_until(|| participant(&fx, "carol").hand_raised_position == Some(2)).await;

    fx.reactions.send(reaction_from("bob")).unwrap();
    assert_eq!(next_event(&mut fx.events).await, clapped("bob"));
}

/// In the call, a hand seen going up is announced; one the relations
/// backfill found is not, nor a hand that stays up under a new annotation.
/// Lowering is announced and renumbers the queue.
#[tokio::test]
async fn a_hand_raised_in_the_call_is_announced() {
    let mut fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    let _ = next_event(&mut fx.events).await; // ParticipantJoined bob
    let _ = next_event(&mut fx.events).await; // ParticipantJoined carol

    let bob_backfilled = RaisedHand {
        from_backfill: true,
        ..hand("bob", 10)
    };
    fx.raised_hands.send(vec![bob_backfilled.clone()]).unwrap();
    wait_until(|| participant(&fx, "bob").hand_raised_position == Some(1)).await;

    fx.raised_hands
        .send(vec![bob_backfilled, hand("carol", 20)])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::HandRaised {
            member_id: "carol".to_owned(),
            raised_at_ms: 20,
        },
        "bob's backfilled hand was never announced"
    );
    assert_eq!(participant(&fx, "carol").hand_raised_position, Some(2));

    fx.raised_hands.send(vec![hand("carol", 20)]).unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::HandLowered {
            member_id: "bob".to_owned(),
        }
    );
    let carol = participant(&fx, "carol");
    assert_eq!(carol.hand_raised_position, Some(1), "the queue renumbers");
    assert_eq!(participant(&fx, "bob").hand_raised_position, None);

    // Carol's refresh: the hand moves to a new annotation, same time.
    fx.raised_hands
        .send(vec![RaisedHand {
            reaction_event_id: "$carol-again".to_owned(),
            ..hand("carol", 20)
        }])
        .unwrap();
    fx.reactions.send(reaction_from("carol")).unwrap();
    assert_eq!(next_event(&mut fx.events).await, clapped("carol"));
}

/// A hand of a member not on the roster yet takes no place in the queue,
/// and a departure renumbers the rest.
#[tokio::test]
async fn positions_count_the_roster_only() {
    let fx = fixture();
    fx.raised_hands
        .send(vec![hand("dave", 1), hand("bob", 2), hand("carol", 3)])
        .unwrap();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob", "carol"]).await;
    wait_until(|| participant(&fx, "carol").hand_raised_position == Some(2)).await;
    assert_eq!(participant(&fx, "bob").hand_raised_position, Some(1));
    assert_eq!(participant(&fx, "own").hand_raised_position, None);

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("dave", "@dave:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["dave"]).await;
    assert_eq!(participant(&fx, "dave").hand_raised_position, Some(1));
    assert_eq!(participant(&fx, "carol").hand_raised_position, Some(2));
}

/// Until our membership first lands, hands and reactions still land on
/// the roster (or are dropped) silently.
#[tokio::test]
async fn no_hand_or_reaction_is_announced_before_our_membership_lands() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    fx.raised_hands.send(vec![hand("bob", 5)]).unwrap();
    wait_until(|| participant(&fx, "bob").hand_raised_at_ms == Some(5)).await;
    fx.reactions.send(reaction_from("bob")).unwrap();
    fx.raised_hands.send(Vec::new()).unwrap();
    wait_until(|| participant(&fx, "bob").hand_raised_at_ms.is_none()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(fx.events.try_recv().is_err());
}

async fn next_event(events: &mut broadcast::Receiver<CallEvent>) -> CallEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("timed out waiting for a call event")
        .expect("event channel closed")
}

/// Land our own membership: the roster every later change is announced
/// against.
async fn in_call(fx: &Fixture) {
    fx.memberships
        .send(vec![member("own", "@alice:example.org")])
        .unwrap();
    rostered(fx, &["own"]).await;
}

/// Wait until every one of `member_ids` is on the roster. The roster we
/// arrive to is not announced, so this, not the event stream, is how a
/// test sees a snapshot land.
async fn rostered(fx: &Fixture, member_ids: &[&str]) {
    wait_until(|| {
        let roster = fx.engine.participants();
        member_ids
            .iter()
            .all(|id| roster.iter().any(|p| p.member_id == *id))
    })
    .await;
}

/// Poll until `predicate` holds (paused-clock tests auto-advance timers).
async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition not reached in time");
}

/// Let the actor apply everything queued so far.
///
/// `publish` resolves as soon as the transport answered, while the
/// `LocalPublished` that puts the stream on the roster is still queued —
/// and the membership watch is a different `select!` branch, so a test that
/// publishes and then feeds a snapshot would race the two. Muting a kind
/// that was never published is answered without touching any state, so its
/// reply proves every message queued before it has been applied.
async fn settle(engine: &CallEngine) {
    engine
        .set_local_muted(MediaStreamKind::Data, true)
        .await
        .expect_err("nothing of that kind is published");
}

/// Adopt an own-focus connection into the engine, returning its sender.
fn adopt(fx: &Fixture) -> UnboundedSender<ConnectionEvent> {
    let (connection, events) = fake_connection(&fx.state, OWN_FOCUS);
    fx.engine.adopt_own_connection(
        connection,
        events,
        ResolvedConnection {
            sfu: OWN_FOCUS.to_owned(),
            room: "room".to_owned(),
            identity: "me".to_owned(),
        },
    );
    wait_sender(fx, OWN_FOCUS)
}

fn wait_sender(fx: &Fixture, key: &str) -> UnboundedSender<ConnectionEvent> {
    fx.state
        .senders
        .lock()
        .unwrap()
        .get(key)
        .expect("connection sender should exist")
        .clone()
}

fn peer_sender(fx: &Fixture, key: &str) -> Option<UnboundedSender<ConnectionEvent>> {
    fx.state.senders.lock().unwrap().get(key).cloned()
}

fn connect_count(fx: &Fixture, key: &str) -> usize {
    fx.state
        .connects
        .lock()
        .unwrap()
        .iter()
        .filter(|k| *k == key)
        .count()
}

fn closed(fx: &Fixture, key: &str) -> bool {
    fx.state.closes.lock().unwrap().iter().any(|k| k == key)
}

fn order_ids(fx: &Fixture) -> Vec<String> {
    fx.engine
        .tiles()
        .order
        .iter()
        .map(|r| r.id.member_id.clone())
        .collect()
}

/// For a paused clock, which only moves once every task is idle: the actor has
/// always drained its mailbox, and handled any timer that fired on the way, by
/// the time this returns.
async fn after(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn speakers(ids: &[&str]) -> ConnectionEvent {
    ConnectionEvent::ActiveSpeakers {
        speakers: ids
            .iter()
            .map(|id| SpeakingParticipant {
                identity: format!("id-{id}"),
                level: 0.5,
            })
            .collect(),
    }
}

fn hand(member_id: &str, raised_at_ms: u64) -> RaisedHand {
    RaisedHand {
        member_id: member_id.to_owned(),
        sender: format!("@{member_id}:example.org"),
        reaction_event_id: format!("${member_id}"),
        raised_at_ms,
        from_backfill: false,
    }
}

#[tokio::test]
async fn snapshot_builds_the_roster() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();

    // The roster we arrive to is not news: no join is announced for it,
    // ours included.
    rostered(&fx, &["own", "bob"]).await;
    assert!(fx.events.try_recv().is_err());

    let participants = fx.engine.participants();
    assert_eq!(participants.len(), 2);
    let own = participants.iter().find(|p| p.member_id == "own").unwrap();
    assert!(own.is_local);
    let bob = participants.iter().find(|p| p.member_id == "bob").unwrap();
    assert!(!bob.is_local);
    assert_eq!(bob.connection, ConnectionState::Connected);
    assert_eq!(bob.device_id.as_deref(), Some("DEVICE"));

    // Everyone is on the own focus, which awaits adoption: the engine
    // must not have opened a connection itself.
    assert_eq!(connect_count(&fx, OWN_FOCUS), 0);
}

/// Another device of ours is a participant of its own, and its arrival
/// is news like anyone else's.
#[tokio::test]
async fn a_second_device_of_ours_is_announced() {
    let mut fx = fixture();
    in_call(&fx).await;

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("own-2", "@alice:example.org"),
        ])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "own-2".to_owned(),
            user_id: "@alice:example.org".to_owned(),
            participant_count: 2,
        }
    );
}

/// One snapshot can carry a departure and an arrival: both are announced,
/// each with the count after the whole change.
#[tokio::test]
async fn a_swap_announces_both_with_the_count_after_it() {
    let mut fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    let _ = next_event(&mut fx.events).await; // ParticipantJoined

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantLeft {
            member_id: "bob".to_owned(),
            participant_count: 2,
        }
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "carol".to_owned(),
            user_id: "@carol:example.org".to_owned(),
            participant_count: 2,
        }
    );
}

/// 034 R16: our membership lapses while bob is with us; the catch-up set
/// brings us back with carol, who joined meanwhile. carol is announced as
/// a join, bob is not re-announced, and our own entry never is.
#[tokio::test]
async fn a_member_found_in_the_catch_up_is_announced_as_a_join() {
    let mut fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    let _ = next_event(&mut fx.events).await; // ParticipantJoined

    // Our membership lapses: the roster follows, nothing about us is said.
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    wait_until(|| fx.engine.participants().len() == 1).await;
    assert!(fx.events.try_recv().is_err());

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "carol".to_owned(),
            user_id: "@carol:example.org".to_owned(),
            participant_count: 3,
        }
    );
    rostered(&fx, &["own", "bob", "carol"]).await;
    assert!(fx.events.try_recv().is_err(), "nothing else");
}

/// The roster found before our own membership first lands was there
/// before us: none of it is announced.
#[tokio::test]
async fn the_roster_before_our_membership_lands_is_not_announced() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    wait_until(|| fx.engine.participants().len() == 1).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    assert!(fx.events.try_recv().is_err());
}

/// Once the call has ended for us, the roster may still be torn down by
/// later snapshots, but none of it is announced.
#[tokio::test(start_paused = true)]
async fn nothing_is_announced_after_the_call_ended() {
    let mut fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    let _ = next_event(&mut fx.events).await; // ParticipantJoined

    fx.ended
        .send_replace(Some(LeaveReason::new(LeaveCode::SlotClosed)));
    settle(&fx.engine).await;

    fx.raised_hands.send(vec![hand("bob", 5)]).unwrap();
    wait_until(|| participant(&fx, "bob").hand_raised_at_ms == Some(5)).await;
    fx.reactions.send(reaction_from("bob")).unwrap();
    fx.memberships
        .send(vec![member("own", "@alice:example.org")])
        .unwrap();
    wait_until(|| fx.engine.participants().len() == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(fx.events.try_recv().is_err());
}

#[tokio::test]
async fn member_without_supported_transport_is_unreachable() {
    let fx = fixture();
    let mut eve = member("eve", "@eve:example.org");
    eve.transports = vec![RtcTransport::Unsupported(
        matrix_rtc_core::UnsupportedTransport {
            transport_type: "p2p".to_owned(),
            extra_fields: Default::default(),
        },
    )];
    fx.memberships.send(vec![eve]).unwrap();

    rostered(&fx, &["eve"]).await;
    let participants = fx.engine.participants();
    assert_eq!(participants[0].connection, ConnectionState::Unreachable);
}

#[tokio::test]
async fn track_maps_to_member_and_yields_frames() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );

    let track = fx
        .engine
        .remote_track("bob", MediaStreamKind::Microphone)
        .expect("track handle should be available");
    let frames: Vec<AudioFrame> = track.audio_frames().unwrap().collect().await;
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].sample_rate, 48_000);

    // Mute, then removal.
    connection
        .send(ConnectionEvent::TrackMuted {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        })
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamMuted {
            member_id: "bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    connection
        .send(ConnectionEvent::TrackRemoved {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        })
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStopped {
            member_id: "bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert!(
        fx.engine
            .remote_track("bob", MediaStreamKind::Microphone)
            .is_none()
    );
}

#[tokio::test]
async fn early_media_waits_for_its_membership() {
    let mut fx = fixture();
    in_call(&fx).await;
    let connection = adopt(&fx);

    // Track and key arrive before the sticky membership.
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Camera,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
        })
        .unwrap();
    fx.engine.notify_key_imported("id-bob", 3);

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "bob".to_owned(),
            user_id: "@bob:example.org".to_owned(),
            participant_count: 2,
        }
    );
    // The buffered track and key both flush on the membership; their
    // relative order depends on when the connection forwarder ran.
    let flushed = [
        next_event(&mut fx.events).await,
        next_event(&mut fx.events).await,
    ];
    assert!(flushed.contains(&CallEvent::StreamStarted {
        member_id: "bob".to_owned(),
        kind: MediaStreamKind::Camera,
    }));
    assert!(flushed.contains(&CallEvent::KeyImported {
        member_id: "bob".to_owned(),
        identity: "id-bob".to_owned(),
        key_index: 3,
    }));
}

/// Spec 049 R3, R4: a member whose transport names both token flows is one
/// participant whichever identity its media comes under, even both at once
/// (an old and a new client of the same member).
#[tokio::test]
async fn a_member_naming_both_flows_is_one_participant_under_either_identity() {
    let mut fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("both-bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "both-bob"]).await;
    let connection = adopt(&fx);
    let _ = next_event(&mut fx.events).await; // joined

    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-both-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "both-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "h-both-bob".to_owned(),
            kind: MediaStreamKind::Camera,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
        })
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "both-bob".to_owned(),
            kind: MediaStreamKind::Camera,
        }
    );
    fx.engine.notify_key_imported("h-both-bob", 0);
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::KeyImported {
            member_id: "both-bob".to_owned(),
            identity: "h-both-bob".to_owned(),
            key_index: 0,
        }
    );

    assert_eq!(fx.engine.participants().len(), 2, "us and bob, once");
    for kind in [MediaStreamKind::Microphone, MediaStreamKind::Camera] {
        assert!(fx.engine.remote_track("both-bob", kind).is_some());
    }
}

/// Spec 049 R5: media and a key under the identity the member's flow
/// minted, arriving before its membership, wait for it.
#[tokio::test]
async fn early_media_under_either_identity_waits_for_its_membership() {
    let mut fx = fixture();
    in_call(&fx).await;
    let connection = adopt(&fx);

    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "h-both-bob".to_owned(),
            kind: MediaStreamKind::Camera,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
        })
        .unwrap();
    fx.engine.notify_key_imported("h-both-bob", 2);

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("both-bob", "@bob:example.org"),
        ])
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "both-bob".to_owned(),
            user_id: "@bob:example.org".to_owned(),
            participant_count: 2,
        }
    );
    let flushed = [
        next_event(&mut fx.events).await,
        next_event(&mut fx.events).await,
    ];
    assert!(flushed.contains(&CallEvent::StreamStarted {
        member_id: "both-bob".to_owned(),
        kind: MediaStreamKind::Camera,
    }));
    assert!(flushed.contains(&CallEvent::KeyImported {
        member_id: "both-bob".to_owned(),
        identity: "h-both-bob".to_owned(),
        key_index: 2,
    }));
}

/// More than one key can be imported before a membership lands — a first key
/// plus a rotation, which is exactly what a rejoin produces. Keeping only the
/// latest index left the host believing the transport held one key when it
/// held several, and unable to tell which.
#[tokio::test]
async fn every_early_key_surfaces_once_the_membership_lands() {
    let mut fx = fixture();
    in_call(&fx).await;

    fx.engine.notify_key_imported("id-bob", 0);
    fx.engine.notify_key_imported("id-bob", 1);
    // A repeat of an index already buffered is still just one import.
    fx.engine.notify_key_imported("id-bob", 1);

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "bob".to_owned(),
            user_id: "@bob:example.org".to_owned(),
            participant_count: 2,
        }
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::KeyImported {
            member_id: "bob".to_owned(),
            identity: "id-bob".to_owned(),
            key_index: 0,
        }
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::KeyImported {
            member_id: "bob".to_owned(),
            identity: "id-bob".to_owned(),
            key_index: 1,
        }
    );
}

/// A departure must take its identity-keyed buffers with it, or a key
/// imported for the member who left resurfaces against whoever next occupies
/// that identity.
#[tokio::test]
async fn a_departure_forgets_the_keys_buffered_against_its_identity() {
    let mut fx = fixture();
    in_call(&fx).await;

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "bob".to_owned(),
            user_id: "@bob:example.org".to_owned(),
            participant_count: 2,
        }
    );

    // Bob leaves, and a key for his identity lands late.
    fx.memberships
        .send(vec![member("own", "@alice:example.org")])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantLeft {
            member_id: "bob".to_owned(),
            participant_count: 1,
        }
    );
    fx.engine.notify_key_imported("id-bob", 7);

    // Bob rejoins under a fresh member id, as MSC4143 requires. The stale
    // index must not be attributed to the new participation.
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob-2", "@bob:example.org"),
        ])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantJoined {
            member_id: "bob-2".to_owned(),
            user_id: "@bob:example.org".to_owned(),
            participant_count: 2,
        }
    );
}

#[tokio::test]
async fn a_decryption_failure_is_surfaced_against_the_membership() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::EncryptionStateChanged {
            identity: "id-bob".to_owned(),
            state: FrameEncryptionState::MissingKey,
        })
        .unwrap();

    // The host learns which *member* is undecryptable, not which opaque
    // transport identity — and that no key ever reached them, which is the
    // difference between a signalling bug and a rotation in flight.
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::FrameEncryptionState {
            member_id: "bob".to_owned(),
            state: FrameEncryptionState::MissingKey,
            diagnostic: FrameEncryptionDiagnostic::NoKeyInstalled,
        }
    );
}

/// The same failure means something different once a key *has* been
/// installed: the frames are carrying an index we were not given, so the key
/// path is working and a rotation is simply in flight.
#[tokio::test]
async fn a_failure_after_an_import_reports_the_keys_it_holds() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    fx.engine.notify_key_imported("id-bob", 4);
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::KeyImported {
            member_id: "bob".to_owned(),
            identity: "id-bob".to_owned(),
            key_index: 4,
        }
    );

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::EncryptionStateChanged {
            identity: "id-bob".to_owned(),
            state: FrameEncryptionState::MissingKey,
        })
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::FrameEncryptionState {
            member_id: "bob".to_owned(),
            state: FrameEncryptionState::MissingKey,
            diagnostic: FrameEncryptionDiagnostic::KeysInstalled {
                key_indices: vec![4]
            },
        }
    );
}

/// A refused key must reach the host, with the reason and the device that
/// sent it. It is reported against a `member_id` and needs no membership or
/// transport identity: the core refuses the key before either applies, and a
/// key naming a member we have never seen is exactly the case worth reporting.
#[tokio::test]
async fn a_refused_key_surfaces_with_its_reason() {
    let mut fx = fixture();

    fx.engine.notify_key_discarded(DiscardedKey {
        member_id: "bob".to_owned(),
        key_index: Some(2),
        sender_user_id: Some("@bob:example.org".to_owned()),
        sender_device_id: Some("BOBDEV".to_owned()),
        reason: KeyRejection::SenderNotConfirmed,
    });

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::KeyDiscarded {
            member_id: "bob".to_owned(),
            key_index: Some(2),
            sender_user_id: Some("@bob:example.org".to_owned()),
            sender_device_id: Some("BOBDEV".to_owned()),
            reason: KeyRejection::SenderNotConfirmed,
        }
    );
}

/// A recovery carries no diagnostic — there is nothing to explain, and an
/// `Ok` that still named a reason would read as a lingering fault.
#[tokio::test]
async fn a_recovered_stream_reports_no_diagnostic() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::EncryptionStateChanged {
            identity: "id-bob".to_owned(),
            state: FrameEncryptionState::Ok,
        })
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::FrameEncryptionState {
            member_id: "bob".to_owned(),
            state: FrameEncryptionState::Ok,
            diagnostic: FrameEncryptionDiagnostic::NotApplicable,
        }
    );
}

/// "Who is talking" and "how loud" arrive in the same transport event, so
/// they must leave together: a host that gets only the identities has to
/// meter the PCM itself, decoding audio it may not otherwise need to answer
/// a question the SFU already answered.
#[tokio::test]
async fn active_speakers_carry_their_audio_level() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::ActiveSpeakers {
            speakers: vec![
                SpeakingParticipant {
                    identity: "id-bob".to_owned(),
                    level: 0.75,
                },
                // No membership maps to this one, so it cannot be attributed
                // and is dropped rather than reported against nobody.
                SpeakingParticipant {
                    identity: "id-ghost".to_owned(),
                    level: 0.9,
                },
            ],
        })
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ActiveSpeakers {
            speakers: vec![SpeakingMember {
                member_id: "bob".to_owned(),
                level: 0.75,
            }],
        }
    );
}

#[tokio::test]
async fn an_encryption_state_for_an_unmapped_identity_is_dropped() {
    let mut fx = fixture();
    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::EncryptionStateChanged {
            identity: "id-nobody".to_owned(),
            state: FrameEncryptionState::DecryptionFailed,
        })
        .unwrap();
    // Followed by something we can wait for, to prove the first produced
    // no event rather than merely being slower.
    connection
        .send(ConnectionEvent::ActiveSpeakers {
            speakers: Vec::new(),
        })
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ActiveSpeakers {
            speakers: Vec::new(),
        }
    );
}

#[tokio::test]
async fn receive_stats_come_from_the_subscribed_track() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    // RTP arriving, nothing decoding: the exact case that is invisible at
    // the frame level, because frames are produced either way.
    let reported = ReceiveStats {
        packets_received: 900,
        bytes_received: 120_000,
        frames_decoded: 0,
        concealed_samples: 48_000,
        total_samples_received: 48_000,
        ..ReceiveStats::default()
    };
    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::with_stats(
                MediaStreamKind::Microphone,
                reported.clone(),
            )),
        })
        .unwrap();
    let _ = next_event(&mut fx.events).await; // StreamStarted

    assert_eq!(
        fx.engine
            .receive_stats("bob", MediaStreamKind::Microphone)
            .await,
        Some(reported)
    );
}

#[tokio::test]
async fn the_receive_stats_future_is_send() {
    // uniffi's async exports require `Future + Send`. A `!Send` future
    // here would only break the FFI crate, which cannot be built without
    // libwebrtc — so assert it in the crate that can.
    fn assert_send<T: Send>(_: T) {}
    let fx = fixture();
    assert_send(fx.engine.receive_stats("bob", MediaStreamKind::Microphone));
}

fn stats_with(packets_received: u64) -> ReceiveStats {
    ReceiveStats {
        packets_received,
        ..ReceiveStats::default()
    }
}

/// Own connection adopted and one fake track per `(member, kind)` added,
/// each answering `receive_stats` with the given counters.
async fn with_tracks(fx: &Fixture, tracks: Vec<(&str, MediaStreamKind, FakeTrack)>) {
    let connection = adopt(fx);
    for (member_id, kind, track) in tracks {
        connection
            .send(ConnectionEvent::TrackAdded {
                identity: format!("id-{member_id}"),
                kind,
                track: Arc::new(track),
            })
            .unwrap();
        wait_until(|| fx.engine.remote_track(member_id, kind).is_some()).await;
    }
}

#[tokio::test]
async fn batched_receive_stats_follow_request_order_with_none_for_unknown() {
    use MediaStreamKind::{Camera, Microphone, ScreenShare};
    let fx = fixture();
    fx.memberships
        .send(vec![
            member("bob", "@bob:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    wait_until(|| fx.engine.participants().len() == 2).await;
    with_tracks(
        &fx,
        vec![
            (
                "bob",
                Microphone,
                FakeTrack::with_stats(Microphone, stats_with(1)),
            ),
            ("bob", Camera, FakeTrack::with_stats(Camera, stats_with(2))),
            (
                "carol",
                Microphone,
                FakeTrack::with_stats(Microphone, stats_with(3)),
            ),
        ],
    )
    .await;

    let request = [
        ("carol".to_owned(), Microphone),
        ("bob".to_owned(), Camera),
        ("dave".to_owned(), Microphone), // unknown member
        ("bob".to_owned(), Microphone),
        ("bob".to_owned(), ScreenShare),  // unsubscribed kind
        ("carol".to_owned(), Microphone), // duplicate: answered twice
    ];
    let results = fx.engine.receive_stats_for(&request).await;

    assert_eq!(
        results,
        vec![
            Some(stats_with(3)),
            Some(stats_with(2)),
            None,
            Some(stats_with(1)),
            None,
            Some(stats_with(3)),
        ]
    );
}

/// Three tracks share a barrier of three: only if all three
/// `receive_stats` are in flight together does any of them return. A
/// sequential loop deadlocks on the first, and the timeout says so.
#[tokio::test]
async fn batched_receive_stats_are_awaited_concurrently() {
    use MediaStreamKind::Microphone;
    let fx = fixture();
    fx.memberships
        .send(vec![
            member("a", "@a:example.org"),
            member("b", "@b:example.org"),
            member("c", "@c:example.org"),
        ])
        .unwrap();
    wait_until(|| fx.engine.participants().len() == 3).await;
    let gate = Arc::new(tokio::sync::Barrier::new(3));
    let gated = |n: u64| FakeTrack {
        kind: Microphone,
        stats: Some(stats_with(n)),
        gate: Some(gate.clone()),
    };
    with_tracks(
        &fx,
        vec![
            ("a", Microphone, gated(1)),
            ("b", Microphone, gated(2)),
            ("c", Microphone, gated(3)),
        ],
    )
    .await;

    let request: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|m| (m.to_owned(), Microphone))
        .collect();
    let results = tokio::time::timeout(
        Duration::from_secs(2),
        fx.engine.receive_stats_for(&request),
    )
    .await
    .expect("stats were awaited one at a time: a barrier of three never released");

    assert_eq!(
        results,
        vec![
            Some(stats_with(1)),
            Some(stats_with(2)),
            Some(stats_with(3))
        ]
    );
}

#[tokio::test]
async fn batched_receive_stats_for_an_empty_request_are_empty() {
    let fx = fixture();
    assert!(fx.engine.receive_stats_for(&[]).await.is_empty());
}

#[tokio::test]
async fn the_batched_receive_stats_future_is_send() {
    fn assert_send<T: Send>(_: T) {}
    let fx = fixture();
    let request = [("bob".to_owned(), MediaStreamKind::Microphone)];
    assert_send(fx.engine.receive_stats_for(&request));
}

#[tokio::test]
async fn receive_stats_are_none_without_a_subscribed_stream() {
    let fx = fixture();
    assert_eq!(
        fx.engine
            .receive_stats("bob", MediaStreamKind::Microphone)
            .await,
        None
    );
}

#[tokio::test]
async fn receive_stats_are_none_when_the_transport_reports_nothing() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            // `FakeTrack::new` leaves the trait default in place.
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();
    let _ = next_event(&mut fx.events).await;

    assert_eq!(
        fx.engine
            .receive_stats("bob", MediaStreamKind::Microphone)
            .await,
        None
    );
}

#[tokio::test]
async fn departure_cleans_up_roster_and_tracks() {
    let mut fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();
    let _ = next_event(&mut fx.events).await; // ParticipantJoined
    let _ = next_event(&mut fx.events).await; // StreamStarted

    fx.memberships
        .send(vec![member("own", "@alice:example.org")])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::ParticipantLeft {
            member_id: "bob".to_owned(),
            participant_count: 1,
        }
    );
    assert_eq!(fx.engine.participants().len(), 1);
    assert!(
        fx.engine
            .remote_track("bob", MediaStreamKind::Microphone)
            .is_none()
    );
}

/// 034 R24: a closed own connection is reconnected, and only a budget
/// spent ends the call; never before 60 s.
#[tokio::test(start_paused = true)]
async fn the_reconnect_budget_ends_the_call_after_sixty_seconds() {
    let fx = fixture();
    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::Closed {
            message: "server shutting down".to_owned(),
            reason: matrix_rtc_transport::CloseReason::Other,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(matches!(*fx.status.borrow(), CallStatus::Connected { .. }));

    wait_until(|| {
        matches!(
            &*fx.status.borrow(),
            CallStatus::Ended {
                reason: CallEnd::ConnectionClosed {
                    reason: matrix_rtc_call::ConnectionLossReason::Budget,
                    ..
                },
            }
        )
    })
    .await;
    assert_eq!(
        fx.engine.interruptions().own_media,
        ConnectionState::Unreachable
    );
}

#[tokio::test]
async fn reconnect_cycle_reports_degraded_media() {
    let fx = fixture();
    let connection = adopt(&fx);
    connection.send(ConnectionEvent::Reconnecting).unwrap();
    wait_until(|| degraded(&fx) == Some(true)).await;
    connection.send(ConnectionEvent::Reconnecting).unwrap(); // deduplicated
    connection.send(ConnectionEvent::Reconnected).unwrap();
    wait_until(|| degraded(&fx) == Some(false)).await;
}

#[tokio::test(start_paused = true)]
async fn peer_focus_gets_its_own_connection() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member_on("bob", "@bob:example.org", PEER_FOCUS),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;

    // The engine connects to bob's focus by itself...
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;
    assert_eq!(connect_count(&fx, PEER_FOCUS), 1);
    // ...but never to the own focus (that one is adopted).
    assert_eq!(connect_count(&fx, OWN_FOCUS), 0);

    // Media flowing over the peer connection maps onto the roster.
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn failed_peer_connect_retries_with_backoff() {
    let fx = fixture();
    fx.state.fail_attempts.store(2, Ordering::SeqCst);

    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();

    // Two failures, then success on the third attempt (timers auto-advance
    // under the paused clock).
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;
    assert_eq!(connect_count(&fx, PEER_FOCUS), 3);
}

#[tokio::test(start_paused = true)]
async fn peer_connection_loss_drops_streams_and_reconnects() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;

    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();
    let _ = next_event(&mut fx.events).await; // StreamStarted

    // The peer focus dies: bob's streams stop, media degrades, the call
    // does NOT end, and a reconnect follows.
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(ConnectionEvent::Closed {
            message: "gone".to_owned(),
            reason: matrix_rtc_transport::CloseReason::Other,
        })
        .unwrap();

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStopped {
            member_id: "bob".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    wait_until(|| degraded(&fx) == Some(true)).await;
    wait_until(|| connect_count(&fx, PEER_FOCUS) >= 2).await;
    wait_until(|| degraded(&fx) == Some(false)).await;
    assert!(
        fx.engine
            .participants()
            .iter()
            .any(|p| p.member_id == "bob")
    );
}

#[tokio::test(start_paused = true)]
async fn idle_peer_connection_closes_after_grace() {
    let fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;

    // Bob leaves; the connection lingers for the grace period, then closes.
    fx.memberships.send(Vec::new()).unwrap();
    wait_until(|| fx.engine.participants().is_empty()).await;
    assert!(!closed(&fx, PEER_FOCUS));
    wait_until(|| closed(&fx, PEER_FOCUS)).await;
    assert_eq!(connect_count(&fx, PEER_FOCUS), 1);
}

#[tokio::test(start_paused = true)]
async fn returning_member_cancels_idle_close() {
    let fx = fixture();
    let bob = || member_on("bob", "@bob:example.org", PEER_FOCUS);
    fx.memberships.send(vec![bob()]).unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;

    // Bob flaps: leaves and returns within the grace period.
    fx.memberships.send(Vec::new()).unwrap();
    wait_until(|| fx.engine.participants().is_empty()).await;
    tokio::time::sleep(IDLE_GRACE / 2).await;
    fx.memberships.send(vec![bob()]).unwrap();
    rostered(&fx, &["bob"]).await;

    // Well past the original grace deadline the connection is still the
    // first one, never closed or re-opened.
    tokio::time::sleep(IDLE_GRACE * 2).await;
    assert!(!closed(&fx, PEER_FOCUS));
    assert_eq!(connect_count(&fx, PEER_FOCUS), 1);
}

/// A host must be able to render itself from the same roster it renders
/// everyone else from. Publishing raised no event, so its own entry lacked
/// the microphone it was actively capturing — and alone in a call nothing
/// later prompted a re-read to correct it.
#[tokio::test]
async fn publishing_puts_the_stream_on_our_own_roster_entry() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    let own = fx
        .engine
        .participants()
        .into_iter()
        .find(|p| p.is_local)
        .expect("we are on our own roster");
    assert_eq!(own.streams.len(), 1);
    assert_eq!(own.streams[0].kind, MediaStreamKind::Microphone);
    assert!(!own.streams[0].muted);
}

/// The reverse order of the test above, and the normal one: the SFU
/// connection is adopted and published on before our own membership has
/// round-tripped through the homeserver. The publication is live either
/// way, so our roster entry has to show it once the membership lands —
/// nothing publishes again later to correct it.
#[tokio::test]
async fn publishing_before_our_membership_lands_still_rosters_the_stream() {
    let mut fx = fixture();
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");
    settle(&fx.engine).await;

    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();

    // Our own arrival is not announced; its streams still are.
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    let own = fx
        .engine
        .participants()
        .into_iter()
        .find(|p| p.is_local)
        .expect("we are on our own roster");
    assert_eq!(
        own.streams,
        vec![StreamState {
            kind: MediaStreamKind::Microphone,
            muted: false,
        }],
    );
}

/// A mute applied while our membership is still in flight reaches the
/// transport, and a mute is signalling rather than media — peers see it
/// whether or not they can decrypt our frames yet. Seeding the roster entry
/// as unmuted when the membership lands would therefore contradict what the
/// SFU is already telling everyone.
#[tokio::test]
async fn muting_before_our_membership_lands_is_reflected_when_it_does() {
    let mut fx = fixture();
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");
    fx.engine
        .set_local_muted(MediaStreamKind::Microphone, true)
        .await
        .expect("muting a live publication should succeed");

    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();

    // Our own arrival is not announced; its streams still are.
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamMuted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    let own = fx
        .engine
        .participants()
        .into_iter()
        .find(|p| p.is_local)
        .expect("we are on our own roster");
    assert_eq!(
        own.streams,
        vec![StreamState {
            kind: MediaStreamKind::Microphone,
            muted: true,
        }],
    );
}

/// Our membership can leave the roster and come back mid-call — a sticky
/// entry that expired a moment before its refresh landed. The publication
/// never went anywhere, so the rebuilt entry must carry it again.
#[tokio::test]
async fn our_streams_survive_our_membership_being_re_created() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStarted

    // Neither our lapse nor our return is announced.
    fx.memberships.send(Vec::new()).unwrap();
    wait_until(|| fx.engine.participants().is_empty()).await;

    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    let own = fx
        .engine
        .participants()
        .into_iter()
        .find(|p| p.is_local)
        .expect("we are back on our own roster");
    assert_eq!(
        own.streams,
        vec![StreamState {
            kind: MediaStreamKind::Microphone,
            muted: false,
        }],
    );
}

/// A lobby that joins muted publishes muted: the mute is announced with the
/// track rather than applied after, so there is no window with a live
/// unmuted microphone at the SFU. Both the transport and our own roster
/// entry have to start out that way.
#[tokio::test]
async fn publishing_muted_tells_the_transport_and_starts_muted_on_the_roster() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone().muted())
        .await
        .expect("publish should succeed");

    assert_eq!(
        fx.state.published.lock().unwrap().as_slice(),
        &[(OWN_FOCUS.to_owned(), MediaStreamKind::Microphone, true)],
        "the mute must travel with the publish, or the track is live unmuted first",
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamMuted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        fx.engine
            .participants()
            .into_iter()
            .find(|p| p.is_local)
            .expect("we are on our own roster")
            .streams,
        vec![StreamState {
            kind: MediaStreamKind::Microphone,
            muted: true,
        }],
    );
    assert!(
        fx.state.local_mutes.lock().unwrap().is_empty(),
        "a pre-muted publish needs no follow-up mute call",
    );
}

/// The same publish with our membership still in flight: the seeded entry
/// has to carry the mute too, or the lobby's choice is invisible until
/// something else nudges the roster.
#[tokio::test]
async fn publishing_muted_before_our_membership_lands_stays_muted() {
    let mut fx = fixture();
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone().muted())
        .await
        .expect("publish should succeed");
    settle(&fx.engine).await;

    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();

    rostered(&fx, &["own"]).await;
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamMuted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        fx.engine
            .participants()
            .into_iter()
            .find(|p| p.is_local)
            .expect("we are on our own roster")
            .streams,
        vec![StreamState {
            kind: MediaStreamKind::Microphone,
            muted: true,
        }],
    );
}

/// Unmuting a publication that went up muted is a plain flag flip — the
/// point of publishing muted rather than not publishing at all.
#[tokio::test]
async fn unmuting_a_pre_muted_publication_needs_no_republish() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone().muted())
        .await
        .expect("publish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStarted
    let _ = next_event(&mut fx.events).await; // StreamMuted

    fx.engine
        .set_local_muted(MediaStreamKind::Microphone, false)
        .await
        .expect("unmuting a live publication should succeed");

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamUnmuted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        *fx.state.local_mutes.lock().unwrap(),
        vec![(MediaStreamKind::Microphone, false)],
    );
    assert_eq!(
        fx.state.published.lock().unwrap().len(),
        1,
        "unmuting must not republish",
    );
}

/// Muting must reach the transport (so peers are told, rather than seeing a
/// sender that merely stopped) *and* the roster, so the host does not have to
/// keep its own copy of the answer.
#[tokio::test]
async fn muting_ourselves_reaches_the_transport_and_the_roster() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStarted

    fx.engine
        .set_local_muted(MediaStreamKind::Microphone, true)
        .await
        .expect("muting a live publication should succeed");

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamMuted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        *fx.state.local_mutes.lock().unwrap(),
        vec![(MediaStreamKind::Microphone, true)],
        "the mute must reach the transport, or peers just see a stalled sender",
    );
    assert!(
        fx.engine
            .participants()
            .into_iter()
            .find(|p| p.is_local)
            .expect("we are on our own roster")
            .streams[0]
            .muted
    );
}

/// Muting something we never published is an error, not a silent no-op that
/// leaves the host believing it is muted.
#[tokio::test]
async fn muting_an_unpublished_kind_fails() {
    let fx = fixture();
    let _connection = adopt(&fx);

    assert!(
        fx.engine
            .set_local_muted(MediaStreamKind::Camera, true)
            .await
            .is_err()
    );
}

/// Unpublishing must reach the transport (so peers drop the stream rather
/// than rendering an empty tile — the stopped-screen-share case) *and*
/// remove it from our own roster entry.
#[tokio::test]
async fn unpublishing_removes_the_stream_from_our_roster_and_reaches_the_transport() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::screen_share(VideoSourceConfig {
            width: 1920,
            height: 1080,
        }))
        .await
        .expect("publish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStarted

    fx.engine
        .unpublish(MediaStreamKind::ScreenShare)
        .await
        .expect("unpublishing a live publication should succeed");

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStopped {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::ScreenShare,
        }
    );
    assert_eq!(
        *fx.state.unpublished.lock().unwrap(),
        vec![MediaStreamKind::ScreenShare],
        "the unpublish must reach the transport, or peers keep the stream",
    );
    assert!(
        fx.engine
            .participants()
            .into_iter()
            .find(|p| p.is_local)
            .expect("we are on our own roster")
            .streams
            .is_empty()
    );
}

/// Unpublishing something we never published is an error, mirroring mute.
#[tokio::test]
async fn unpublishing_an_unpublished_kind_fails() {
    let fx = fixture();
    let _connection = adopt(&fx);

    assert!(
        fx.engine
            .unpublish(MediaStreamKind::ScreenShare)
            .await
            .is_err()
    );
}

/// A fresh publish of the same kind after an unpublish must come back on
/// the roster — nothing of the retracted publication may linger.
#[tokio::test]
async fn republishing_after_unpublish_puts_the_stream_back() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStarted
    fx.engine
        .unpublish(MediaStreamKind::Microphone)
        .await
        .expect("unpublish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStopped

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("re-publishing after an unpublish should succeed");

    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStarted {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(fx.state.published.lock().unwrap().len(), 2);
    let own = fx
        .engine
        .participants()
        .into_iter()
        .find(|p| p.is_local)
        .expect("we are on our own roster");
    assert_eq!(own.streams.len(), 1);
    assert_eq!(own.streams[0].kind, MediaStreamKind::Microphone);
}

/// A failed retraction keeps the publication: the transport already maps
/// the room-closed case to success, so a failure means the room is live
/// and the track is still published at the SFU. Dropping local state then
/// would leave a stream peers keep rendering but that nothing can mute or
/// retract anymore — for a screen share, a privacy bug.
#[tokio::test]
async fn unpublish_keeps_the_publication_when_the_transport_errors() {
    let mut fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    rostered(&fx, &["own"]).await;
    let _connection = adopt(&fx);

    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed");
    let _ = next_event(&mut fx.events).await; // StreamStarted

    fx.state.fail_unpublish.store(true, Ordering::SeqCst);
    assert!(
        fx.engine
            .unpublish(MediaStreamKind::Microphone)
            .await
            .is_err()
    );

    // The stream is still on our roster and the publication still usable.
    assert_eq!(
        fx.engine
            .participants()
            .into_iter()
            .find(|p| p.is_local)
            .expect("we are on our own roster")
            .streams
            .len(),
        1
    );
    fx.engine
        .set_local_muted(MediaStreamKind::Microphone, true)
        .await
        .expect("the engine still holds the publication");
    let _ = next_event(&mut fx.events).await; // StreamMuted

    // A retry once the transport recovers retracts it for real.
    fx.state.fail_unpublish.store(false, Ordering::SeqCst);
    fx.engine
        .unpublish(MediaStreamKind::Microphone)
        .await
        .expect("the retry should succeed");
    assert_eq!(
        next_event(&mut fx.events).await,
        CallEvent::StreamStopped {
            member_id: "own".to_owned(),
            kind: MediaStreamKind::Microphone,
        }
    );
    assert_eq!(
        *fx.state.unpublished.lock().unwrap(),
        vec![MediaStreamKind::Microphone],
    );
}

#[tokio::test]
async fn publish_targets_the_own_focus_connection() {
    let fx = fixture();

    // Before the own connection is adopted, publishing fails.
    assert!(
        fx.engine
            .publish(PublishOptions::microphone())
            .await
            .is_err()
    );

    let _own = adopt(&fx);
    let handle = fx
        .engine
        .publish(PublishOptions::microphone())
        .await
        .expect("publish should succeed once the own focus is up");
    assert_eq!(handle.kind(), MediaStreamKind::Microphone);
    assert_eq!(
        fx.state.published.lock().unwrap().as_slice(),
        &[(OWN_FOCUS.to_owned(), MediaStreamKind::Microphone, false)]
    );
}

#[tokio::test(start_paused = true)]
async fn constraints_are_debounced_and_apply_the_latest_value() {
    let fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;

    // Two rapid updates: only the final state reaches the transport.
    fx.engine.set_constraints(
        "bob",
        MediaStreamKind::Camera,
        MediaConstraints {
            visible: false,
            ..Default::default()
        },
    );
    fx.engine.set_constraints(
        "bob",
        MediaStreamKind::Camera,
        MediaConstraints {
            visible: true,
            detail: matrix_rtc_transport::VideoDetail::Quality(
                matrix_rtc_transport::QualityLimit::Low,
            ),
            ..Default::default()
        },
    );

    wait_until(|| !fx.state.applied.lock().unwrap().is_empty()).await;
    // Give any stale timer a chance to (wrongly) fire as well.
    tokio::time::sleep(CONSTRAINTS_DEBOUNCE * 3).await;

    let applied = fx.state.applied.lock().unwrap().clone();
    assert_eq!(applied.len(), 1, "debounce should coalesce to one apply");
    let (identity, kind, resolved) = &applied[0];
    assert_eq!(identity, "id-bob");
    assert_eq!(*kind, MediaStreamKind::Camera);
    assert_eq!(resolved.demand, matrix_rtc_transport::StreamDemand::Active);
    assert_eq!(
        resolved.detail,
        matrix_rtc_transport::VideoDetail::Quality(matrix_rtc_transport::QualityLimit::Low)
    );
}

#[tokio::test(start_paused = true)]
async fn constraints_reapply_on_stream_start_and_reconnect() {
    let fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;

    fx.engine.set_constraints(
        "bob",
        MediaStreamKind::Camera,
        MediaConstraints {
            visible: false,
            ..Default::default()
        },
    );
    wait_until(|| fx.state.applied.lock().unwrap().len() == 1).await;

    // The stream appearing re-applies immediately (fresh subscriptions
    // start from server defaults)...
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Camera,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
        })
        .unwrap();
    wait_until(|| fx.state.applied.lock().unwrap().len() == 2).await;
    // Invisibility folds video to a pause (subscription kept).
    assert_eq!(
        fx.state.applied.lock().unwrap()[1].2.demand,
        matrix_rtc_transport::StreamDemand::Paused
    );

    // ...and so does a transport-level reconnect.
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(ConnectionEvent::Reconnected)
        .unwrap();
    wait_until(|| fx.state.applied.lock().unwrap().len() == 3).await;
}

/// A host hides the video of a member it shows unable to decrypt; the stream
/// keeps flowing at the lowest layer meanwhile, so a key that arrives later
/// can be seen to work, and the host's own constraints come back with it.
#[tokio::test(start_paused = true)]
async fn an_undecryptable_members_hidden_video_keeps_flowing_until_it_decrypts() {
    let fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;
    let last = |fx: &Fixture| fx.state.applied.lock().unwrap().last().map(|(_, _, r)| *r);
    let encryption = |state| ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state,
    };

    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(encryption(FrameEncryptionState::MissingKey))
        .unwrap();
    fx.engine.set_constraints(
        "bob",
        MediaStreamKind::Camera,
        MediaConstraints {
            visible: false,
            ..Default::default()
        },
    );
    wait_until(|| !fx.state.applied.lock().unwrap().is_empty()).await;
    let probing = last(&fx).unwrap();
    assert_eq!(probing.demand, matrix_rtc_transport::StreamDemand::Active);
    assert_eq!(
        probing.detail,
        matrix_rtc_transport::VideoDetail::Quality(matrix_rtc_transport::QualityLimit::Low)
    );

    let applied = fx.state.applied.lock().unwrap().len();
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(encryption(FrameEncryptionState::Ok))
        .unwrap();
    wait_until(|| fx.state.applied.lock().unwrap().len() > applied).await;
    assert_eq!(
        last(&fx).unwrap().demand,
        matrix_rtc_transport::StreamDemand::Paused,
        "decrypting again, the host's hidden stream pauses as it asked"
    );
}

/// 055: the undecryptable probe never lifts the receive switch, or a
/// member we cannot decrypt would stream through Low bandwidth mode.
#[tokio::test(start_paused = true)]
async fn not_receiving_video_wins_over_the_undecryptable_probe() {
    let fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;
    assert!(fx.engine.receives_video());
    fx.engine.set_receive_video(false);
    assert!(!fx.engine.receives_video());
    peer_sender(&fx, PEER_FOCUS)
        .unwrap()
        .send(ConnectionEvent::EncryptionStateChanged {
            identity: "id-bob".to_owned(),
            state: FrameEncryptionState::MissingKey,
        })
        .unwrap();
    fx.engine.set_constraints(
        "bob",
        MediaStreamKind::Camera,
        MediaConstraints {
            visible: false,
            ..Default::default()
        },
    );
    wait_until(|| !fx.state.applied.lock().unwrap().is_empty()).await;
    assert_eq!(
        fx.state.applied.lock().unwrap().last().unwrap().2.demand,
        matrix_rtc_transport::StreamDemand::Paused
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_detaches_media_and_closes_peer_connections() {
    let fx = fixture();
    fx.memberships
        .send(vec![member_on("bob", "@bob:example.org", PEER_FOCUS)])
        .unwrap();
    rostered(&fx, &["bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;
    let own = adopt(&fx);

    fx.engine.shutdown().await;
    assert_eq!(*fx.status.borrow(), CallStatus::Connecting);
    wait_until(|| closed(&fx, PEER_FOCUS)).await;
    // The adopted own connection is left to its owner.
    assert!(!closed(&fx, OWN_FOCUS));
    drop(own);
}

#[tokio::test(start_paused = true)]
async fn a_closed_slot_ends_the_call_and_closes_the_own_connection() {
    let fx = fixture();
    let _own = adopt(&fx);
    settle(&fx.engine).await;

    fx.ended
        .send_replace(Some(LeaveReason::new(LeaveCode::SlotClosed)));

    wait_until(|| closed(&fx, OWN_FOCUS)).await;
    // The host's own teardown afterwards is harmless.
    fx.engine.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_host_leave_ends_the_call_and_closes_the_own_connection() {
    let fx = fixture();
    let _own = adopt(&fx);
    settle(&fx.engine).await;

    fx.ended
        .send_replace(Some(LeaveReason::new(LeaveCode::Leave)));

    wait_until(|| closed(&fx, OWN_FOCUS)).await;
}
