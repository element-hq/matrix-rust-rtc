// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The pool against a fake transport, driven the way an owner drives it: a
//! snapshot or a call in, the inbox drained, the returned events checked.
//! The call SDK's engine tests cover the same behaviour through the roster.

use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicU32, Ordering};

use matrix_rtc_core::{EventOrigin, LiveKitTransport, RtcTransport};
use tokio::sync::mpsc::UnboundedSender;

use super::*;
use crate::{OwnMemberClaims, ResolvedConstraints, StreamDemand};

const OWN_FOCUS: &str = "https://sfu.example.org";
const PEER_FOCUS: &str = "https://sfu-b.example.org";

#[derive(Default)]
struct TransportState {
    connects: StdMutex<Vec<String>>,
    closes: StdMutex<Vec<String>>,
    senders: StdMutex<HashMap<String, UnboundedSender<ConnectionEvent>>>,
    /// Connect attempts that fail before one succeeds.
    fail_attempts: AtomicU32,
    applied: StdMutex<Vec<(String, MediaStreamKind, ResolvedConstraints)>>,
    /// Outcomes of the own connection's `reconnect` calls, in order; `Ok`
    /// once they run out.
    reconnect_outcomes: StdMutex<std::collections::VecDeque<Reconnect>>,
    /// `(when, fresh_token)` of every `reconnect` call.
    reconnects: StdMutex<Vec<(tokio::time::Instant, bool)>>,
    /// Every connection key the own handle took over.
    takeovers: StdMutex<Vec<String>>,
    /// The last wanted set each connection key was handed.
    wanted: StdMutex<HashMap<String, Vec<String>>>,
    /// `set_receive_video` and `set_wanted` calls per connection key, in
    /// order: `"video on"`, `"video off"` or `"wanted"`.
    told: StdMutex<Vec<(String, &'static str)>>,
    /// Another key for a connection key's members once a subscription on it
    /// failed, as the LiveKit transport falls back to `/sfu/get` (spec 049).
    fallbacks: StdMutex<HashMap<String, String>>,
    failed_over: StdMutex<HashSet<String>>,
    /// The key of every token request, a peer handle's or our own's (067).
    resolves: StdMutex<Vec<String>>,
    /// What a key's token is for, where it is not a connection of its own.
    resolved: StdMutex<HashMap<String, ResolvedConnection>>,
    /// Keys whose token cannot be obtained.
    no_token: StdMutex<HashSet<String>>,
    /// Steps that wait for the test before they complete, by
    /// `"resolve <key>"`, `"connect <key>"` or `"close <key>"`.
    gates: StdMutex<HashMap<String, tokio::sync::oneshot::Receiver<()>>>,
    /// Every completed resolve, connect and close, in order, named as the
    /// gates are.
    order: StdMutex<Vec<String>>,
}

impl TransportState {
    /// Waits for the test where it gated `step`, then records the step.
    async fn step(&self, step: String) {
        let gate = self.gates.lock().unwrap().remove(&step);
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        self.order.lock().unwrap().push(step);
    }
}

/// What a key's token is for unless a test says otherwise: a connection no
/// other key leads to.
fn own_resolved(key: &str) -> ResolvedConnection {
    ResolvedConnection {
        sfu: key.to_owned(),
        room: "room".to_owned(),
        identity: "me".to_owned(),
    }
}

#[derive(Clone, Copy, Debug)]
enum Reconnect {
    Ok,
    Fail,
    TokenRejected,
    Refused,
    /// Never answers.
    Hang,
}

struct FakeTransport(Arc<TransportState>);

#[async_trait::async_trait]
impl MediaTransport for FakeTransport {
    fn transport_type(&self) -> &'static str {
        "fake"
    }

    fn connection_key(&self, transport: &RtcTransport, _publisher_user_id: &str) -> Option<String> {
        match transport {
            RtcTransport::LiveKit(livekit) => livekit.livekit_service_url().map(|key| {
                if self.0.failed_over.lock().unwrap().contains(key) {
                    self.0.fallbacks.lock().unwrap()[key].clone()
                } else {
                    key.to_owned()
                }
            }),
            RtcTransport::Unsupported(_) => None,
        }
    }

    fn subscription_failed(&self, connection_key: &str) -> bool {
        self.0
            .fallbacks
            .lock()
            .unwrap()
            .contains_key(connection_key)
            && self
                .0
                .failed_over
                .lock()
                .unwrap()
                .insert(connection_key.to_owned())
    }

    fn remote_identity(&self, member: &JoinedMembership) -> Option<matrix_rtc_core::RtcIdentity> {
        // A member whose id starts with `both-` stands for one publishing both
        // token flows (spec 049): `h-…` or `id-…` on the SFU.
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
            state: self.0.clone(),
            peer: true,
            fresh_token: std::sync::atomic::AtomicBool::new(false),
        })
    }
}

struct FakeConnection {
    key: String,
    state: Arc<TransportState>,
    /// A handle the pool prepared for a peer's focus, not our own.
    peer: bool,
    /// Whether the token last resolved was asked for afresh.
    fresh_token: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl TransportConnection for FakeConnection {
    fn connection_key(&self) -> &str {
        &self.key
    }

    fn set_receive_video(&self, receive: bool) {
        self.state.told.lock().unwrap().push((
            self.key.clone(),
            if receive { "video on" } else { "video off" },
        ));
    }

    fn set_wanted(&self, identities: &[String]) {
        self.state
            .told
            .lock()
            .unwrap()
            .push((self.key.clone(), "wanted"));
        self.state
            .wanted
            .lock()
            .unwrap()
            .insert(self.key.clone(), identities.to_vec());
    }

    async fn publish(
        &self,
        _options: crate::PublishOptions,
    ) -> Result<Arc<dyn crate::LocalTrackHandle>, TransportError> {
        Err(TransportError::Unsupported("not in these tests".into()))
    }

    async fn apply_constraints(
        &self,
        identity: &str,
        kind: MediaStreamKind,
        resolved: ResolvedConstraints,
    ) -> Result<(), TransportError> {
        self.state
            .applied
            .lock()
            .unwrap()
            .push((identity.to_owned(), kind, resolved));
        Ok(())
    }

    async fn resolve(&self, fresh_token: bool) -> Result<ResolvedConnection, TransportError> {
        self.state.resolves.lock().unwrap().push(self.key.clone());
        self.fresh_token.store(fresh_token, Ordering::SeqCst);
        self.state.step(format!("resolve {}", self.key)).await;
        if self.state.no_token.lock().unwrap().contains(&self.key) {
            return Err(TransportError::Connect("no token".into()));
        }
        // Our own handle is on the focus it last took over (034 R25).
        let on = match self.state.takeovers.lock().unwrap().last() {
            Some(taken) if !self.peer => taken.clone(),
            _ => self.key.clone(),
        };
        let resolved = self.state.resolved.lock().unwrap().get(&on).cloned();
        Ok(resolved.unwrap_or_else(|| own_resolved(&on)))
    }

    async fn reconnect(&self) -> Result<mpsc::UnboundedReceiver<ConnectionEvent>, TransportError> {
        if self.peer {
            self.state.connects.lock().unwrap().push(self.key.clone());
            self.state.step(format!("connect {}", self.key)).await;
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
            return Ok(rx);
        }
        self.state.reconnects.lock().unwrap().push((
            tokio::time::Instant::now(),
            self.fresh_token.load(Ordering::SeqCst),
        ));
        self.state.step(format!("connect {}", self.key)).await;
        let outcome = self
            .state
            .reconnect_outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Reconnect::Ok);
        match outcome {
            Reconnect::Ok => {
                let (tx, rx) = mpsc::unbounded_channel();
                self.state
                    .senders
                    .lock()
                    .unwrap()
                    .insert(self.key.clone(), tx);
                Ok(rx)
            }
            Reconnect::Fail => Err(TransportError::Connect("unreachable".into())),
            Reconnect::TokenRejected => Err(TransportError::TokenRejected("401".into())),
            Reconnect::Refused => Err(TransportError::Refused("403".into())),
            Reconnect::Hang => std::future::pending().await,
        }
    }

    fn hand_over(&self) -> Option<Box<dyn std::any::Any>> {
        Some(Box::new(self.key.clone()))
    }

    fn take_over(&self, handover: Box<dyn std::any::Any>) -> Result<(), TransportError> {
        let key = handover.downcast::<String>().expect("a fake's handover");
        self.state.takeovers.lock().unwrap().push(*key);
        Ok(())
    }

    async fn close(&self) -> Result<(), TransportError> {
        self.state.step(format!("close {}", self.key)).await;
        self.state.closes.lock().unwrap().push(self.key.clone());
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
            fresh_token: std::sync::atomic::AtomicBool::new(false),
        }),
        rx,
    )
}

struct FakeTrack(MediaStreamKind);

#[async_trait::async_trait]
impl RemoteTrackHandle for FakeTrack {
    fn kind(&self) -> MediaStreamKind {
        self.0
    }
}

fn member_on(member_id: &str, focus: &str) -> JoinedMembership {
    JoinedMembership {
        room_id: "!room:example.org".to_owned(),
        slot_id: "m.call#room".to_owned(),
        sender: format!("@{member_id}:example.org"),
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

struct Fixture {
    pool: MediaPool,
    inbox: mpsc::UnboundedReceiver<PoolMessage>,
    state: Arc<TransportState>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_fallback(false)
    }

    fn with_fallback(sfu_fallback: bool) -> Self {
        let state = Arc::new(TransportState::default());
        let (pool, inbox) = MediaPool::new(PoolConfig {
            transports: vec![Arc::new(FakeTransport(state.clone()))],
            ctx: ConnectionContext {
                room_id: "!room:example.org".to_owned(),
                slot_id: "m.call#room".to_owned(),
                member: OwnMemberClaims {
                    member_id: "own".to_owned(),
                    user_id: "@own:example.org".to_owned(),
                    device_id: "DEVICE".to_owned(),
                },
                e2ee: true,
            },
            own_connection_key: Some(OWN_FOCUS.to_owned()),
            own_reconnect_budget: OWN_RECONNECT_BUDGET,
            sfu_fallback,
        });
        Self { pool, inbox, state }
    }

    /// Adopt an own-focus connection; returns its event sender.
    fn adopt(&mut self) -> UnboundedSender<ConnectionEvent> {
        let (connection, events) = fake_connection(&self.state, OWN_FOCUS);
        let resolved = self.state.resolved.lock().unwrap().get(OWN_FOCUS).cloned();
        self.pool.adopt_own_connection(
            connection,
            events,
            resolved.unwrap_or_else(|| own_resolved(OWN_FOCUS)),
        );
        self.sender(OWN_FOCUS)
    }

    fn sender(&self, key: &str) -> UnboundedSender<ConnectionEvent> {
        self.state.senders.lock().unwrap()[key].clone()
    }

    /// Let spawned connects, forwarders and timers run, and feed everything
    /// they sent back into the pool, until nothing more arrives.
    async fn drain(&mut self) -> Vec<PoolEvent> {
        let mut events = Vec::new();
        loop {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            let mut any = false;
            while let Ok(message) = self.inbox.try_recv() {
                any = true;
                events.extend(self.pool.handle(message));
            }
            if !any {
                return events;
            }
        }
    }

    fn wanted(&self, key: &str) -> Option<Vec<String>> {
        self.state.wanted.lock().unwrap().get(key).cloned()
    }

    fn connects(&self, key: &str) -> usize {
        let connects = self.state.connects.lock().unwrap();
        connects.iter().filter(|k| *k == key).count()
    }

    /// How many tokens were asked for `key`.
    fn resolves(&self, key: &str) -> usize {
        let resolves = self.state.resolves.lock().unwrap();
        resolves.iter().filter(|k| *k == key).count()
    }

    /// From now on `key`'s token is for the same SFU room and identity as
    /// `other`'s: two token services in front of one SFU.
    fn same_connection(&self, key: &str, other: &str) {
        let mut resolved = self.state.resolved.lock().unwrap();
        let shared = resolved
            .get(other)
            .cloned()
            .unwrap_or_else(|| own_resolved(other));
        resolved.insert(key.to_owned(), shared);
    }

    fn set_token_available(&self, key: &str, available: bool) {
        let mut no_token = self.state.no_token.lock().unwrap();
        if available {
            no_token.remove(key);
        } else {
            no_token.insert(key.to_owned());
        }
    }

    /// Makes `step` (`"resolve <key>"`, `"connect <key>"`, `"close <key>"`)
    /// wait until the returned sender is used or dropped.
    fn gate(&self, step: &str) -> tokio::sync::oneshot::Sender<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.state.gates.lock().unwrap().insert(step.to_owned(), rx);
        tx
    }

    /// The completed resolves, connects and closes so far, in order.
    fn order(&self) -> Vec<String> {
        self.state.order.lock().unwrap().clone()
    }

    /// Our own focus through the checked path: prepared, then connected by
    /// the pool.
    fn connect_own(&mut self) -> Vec<PoolEvent> {
        let (connection, _) = fake_connection(&self.state, OWN_FOCUS);
        self.state.senders.lock().unwrap().remove(OWN_FOCUS);
        self.pool.connect_own(connection)
    }
}

fn track_added(identity: &str, kind: MediaStreamKind) -> ConnectionEvent {
    ConnectionEvent::TrackAdded {
        identity: identity.to_owned(),
        kind,
        track: Arc::new(FakeTrack(kind)),
    }
}

#[tokio::test]
async fn media_and_keys_that_beat_the_membership_are_released_when_it_lands() {
    let mut fx = Fixture::new();
    let own = fx.adopt();

    own.send(track_added("id-bob", MediaStreamKind::Microphone))
        .unwrap();
    assert!(fx.drain().await.is_empty());
    assert!(fx.pool.key_imported("id-bob".into(), 0).is_empty());
    assert!(fx.pool.key_imported("id-bob".into(), 1).is_empty());

    let events = fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    assert_eq!(
        events,
        vec![
            PoolEvent::StreamAdded {
                member_id: "bob".into(),
                kind: MediaStreamKind::Microphone,
            },
            PoolEvent::KeyImported {
                member_id: "bob".into(),
                identity: "id-bob".into(),
                key_index: 0,
            },
            PoolEvent::KeyImported {
                member_id: "bob".into(),
                identity: "id-bob".into(),
                key_index: 1,
            },
        ]
    );
    assert!(
        fx.pool
            .remote_tracks()
            .get("bob", MediaStreamKind::Microphone)
            .is_some()
    );
}

#[tokio::test]
async fn a_departure_forgets_its_buffers_and_tracks() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    own.send(track_added("id-bob", MediaStreamKind::Camera))
        .unwrap();
    fx.drain().await;

    // Gone, and a key that arrives for the identity afterwards is parked —
    // then dropped with nothing to release it into.
    fx.pool.apply_snapshot(&[]);
    assert!(
        fx.pool
            .remote_tracks()
            .get("bob", MediaStreamKind::Camera)
            .is_none()
    );
    assert!(fx.pool.key_imported("id-bob".into(), 3).is_empty());
}

/// The transport reports a mute once, so one that comes while no membership
/// maps to the track must still be there when one does: before the first, and
/// between a membership that lapsed and its return.
#[tokio::test]
async fn a_mute_reported_without_a_membership_is_told_once_there_is_one() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    let kind = MediaStreamKind::Microphone;
    let identity = || "id-bob".to_owned();
    let is_muted = |events: &[PoolEvent]| {
        events.iter().rev().find_map(|event| match event {
            PoolEvent::StreamMuted { muted, .. } => Some(*muted),
            PoolEvent::StreamAdded { .. } => Some(false),
            _ => None,
        })
    };

    own.send(track_added("id-bob", kind)).unwrap();
    own.send(ConnectionEvent::TrackMuted {
        identity: identity(),
        kind,
    })
    .unwrap();
    fx.drain().await;
    let events = fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    assert_eq!(is_muted(&events), Some(true), "muted before they mapped");

    fx.pool.apply_snapshot(&[]);
    let events = fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    assert_eq!(is_muted(&events), Some(true), "still muted on their return");

    fx.pool.apply_snapshot(&[]);
    own.send(ConnectionEvent::TrackUnmuted {
        identity: identity(),
        kind,
    })
    .unwrap();
    fx.drain().await;
    let events = fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    assert_eq!(is_muted(&events), Some(false), "unmuted while away");
}

#[tokio::test]
async fn transport_events_are_reported_per_member() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);

    own.send(ConnectionEvent::RemoteJoined {
        identity: "id-stranger".into(),
    })
    .unwrap();
    own.send(ConnectionEvent::TrackMuted {
        identity: "id-bob".into(),
        kind: MediaStreamKind::Microphone,
    })
    .unwrap();
    own.send(ConnectionEvent::ActiveSpeakers {
        speakers: vec![
            crate::SpeakingParticipant {
                identity: "id-bob".into(),
                level: 0.5,
            },
            crate::SpeakingParticipant {
                identity: "id-stranger".into(),
                level: 0.9,
            },
        ],
    })
    .unwrap();
    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".into(),
        state: FrameEncryptionState::MissingKey,
    })
    .unwrap();

    assert_eq!(
        fx.drain().await,
        vec![
            PoolEvent::UnknownParticipant {
                identity: "id-stranger".into(),
            },
            PoolEvent::StreamMuted {
                member_id: "bob".into(),
                kind: MediaStreamKind::Microphone,
                muted: true,
            },
            PoolEvent::ActiveSpeakers {
                speakers: vec![ActiveSpeaker {
                    member_id: "bob".into(),
                    level: 0.5,
                }],
            },
            PoolEvent::EncryptionStateChanged {
                member_id: "bob".into(),
                state: FrameEncryptionState::MissingKey,
            },
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_peer_focus_is_connected_and_reconnected_when_it_drops() {
    let mut fx = Fixture::new();
    fx.adopt();
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    // The own focus is adopted, never connected by the pool.
    assert_eq!(fx.connects(OWN_FOCUS), 0);
    assert_eq!(fx.connects(PEER_FOCUS), 1);

    let peer = fx.sender(PEER_FOCUS);
    peer.send(track_added("id-carol", MediaStreamKind::Camera))
        .unwrap();
    fx.drain().await;
    drop(peer);
    fx.state.senders.lock().unwrap().remove(PEER_FOCUS);

    // The stream ending is the connection dropping.
    assert_eq!(
        fx.drain().await,
        vec![
            PoolEvent::StreamRemoved {
                member_id: "carol".into(),
                kind: MediaStreamKind::Camera,
            },
            PoolEvent::Degraded(true),
            reconnecting(PEER_FOCUS),
        ]
    );
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Reconnecting)
    );
    assert_eq!(
        fx.pool.member_connection("own"),
        Some(ConnectionState::Connected)
    );
    tokio::time::sleep(BACKOFF_BASE * 2).await;
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(false), connected(PEER_FOCUS)]
    );
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Connected)
    );
    assert_eq!(fx.connects(PEER_FOCUS), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failed_connect_backs_off_and_retries() {
    let mut fx = Fixture::new();
    fx.state.fail_attempts.store(2, Ordering::SeqCst);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(true), reconnecting(PEER_FOCUS)]
    );

    tokio::time::sleep(backoff_delay(1)).await;
    fx.drain().await;
    assert_eq!(fx.connects(PEER_FOCUS), 2);

    tokio::time::sleep(backoff_delay(2)).await;
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(false), connected(PEER_FOCUS)]
    );
    assert_eq!(fx.connects(PEER_FOCUS), 3);
}

/// Spec 049 R13: a subscription the transport can take another way moves its
/// members there at once, and the failed connection is dropped.
#[tokio::test(start_paused = true)]
async fn a_failed_subscription_regroups_onto_the_fallback() {
    const FALLBACK: &str = "https://sfu-b.example.org/sfu-get";
    let mut fx = Fixture::new();
    fx.state
        .fallbacks
        .lock()
        .unwrap()
        .insert(PEER_FOCUS.to_owned(), FALLBACK.to_owned());
    fx.state.fail_attempts.store(1, Ordering::SeqCst);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    assert_eq!(fx.connects(FALLBACK), 1);
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Connected)
    );

    tokio::time::sleep(IDLE_GRACE * 2).await;
    fx.drain().await;
    assert_eq!(fx.connects(PEER_FOCUS), 1);
    assert!(!fx.pool.pool.contains_key(PEER_FOCUS));
}

#[tokio::test(start_paused = true)]
async fn an_idle_peer_focus_closes_after_the_grace_unless_a_member_returns() {
    let mut fx = Fixture::new();
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;

    // A flap: gone and back inside the grace keeps the connection.
    fx.pool.apply_snapshot(&[]);
    tokio::time::sleep(IDLE_GRACE / 2).await;
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    tokio::time::sleep(IDLE_GRACE).await;
    fx.drain().await;
    assert!(fx.state.closes.lock().unwrap().is_empty());

    fx.pool.apply_snapshot(&[]);
    tokio::time::sleep(IDLE_GRACE * 2).await;
    fx.drain().await;
    assert_eq!(*fx.state.closes.lock().unwrap(), vec![PEER_FOCUS]);
    assert_eq!(fx.connects(PEER_FOCUS), 1);
}

/// 034 R24: the transport giving up is not the end: the own focus is
/// reconnected behind the same handle, at once and then on backoff, reusing
/// the token; `close` still spares it.
#[tokio::test(start_paused = true)]
async fn the_own_focus_is_reconnected_after_the_transport_gives_up() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    let start = tokio::time::Instant::now();
    own.send(ConnectionEvent::Reconnecting).unwrap();
    fx.drain().await;
    tokio::time::sleep(Duration::from_secs(50)).await;
    fx.state
        .reconnect_outcomes
        .lock()
        .unwrap()
        .push_back(Reconnect::Fail);
    own.send(ConnectionEvent::Closed {
        message: "ten attempts spent".into(),
        reason: CloseReason::Other,
    })
    .unwrap();
    let mut events = fx.drain().await;
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        events.extend(fx.drain().await);
    }

    let attempts: Vec<(u64, bool)> = fx
        .state
        .reconnects
        .lock()
        .unwrap()
        .iter()
        .map(|(at, fresh)| ((*at - start).as_secs(), *fresh))
        .collect();
    assert_eq!(attempts, [(50, false), (51, false)], "token reused");
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PoolEvent::OwnConnectionLost { .. }))
    );
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
    assert!(fx.pool.own_connection().is_some());

    fx.pool.close();
    fx.drain().await;
    assert!(fx.state.closes.lock().unwrap().is_empty());
}

/// 034 R24 as sharpened: from a loss the transport gave up on, attempts at
/// most 10 s apart and one at the budget's end, so an SFU back at 35 s is
/// reconnected, and one back at 60 s still counts.
#[tokio::test(start_paused = true)]
async fn the_own_focus_is_tried_every_ten_seconds_and_at_the_budget_end() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.state
        .reconnect_outcomes
        .lock()
        .unwrap()
        .extend([Reconnect::Fail; 9]);
    let start = tokio::time::Instant::now();
    own.send(ConnectionEvent::Closed {
        message: "gone".into(),
        reason: CloseReason::Other,
    })
    .unwrap();
    let mut events = Vec::new();
    for _ in 0..70 {
        events.extend(fx.drain().await);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let attempts: Vec<u64> = fx
        .state
        .reconnects
        .lock()
        .unwrap()
        .iter()
        .map(|(at, _)| (*at - start).as_secs())
        .collect();
    assert_eq!(attempts, [0, 1, 3, 7, 15, 25, 35, 45, 55, 60]);
    assert_eq!(lost(&events), None, "the attempt at 60 s landed");
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
}

/// The last attempt gets ten seconds to answer before the focus is given up.
#[tokio::test(start_paused = true)]
async fn a_last_attempt_that_never_answers_ends_ten_seconds_later() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.state
        .reconnect_outcomes
        .lock()
        .unwrap()
        .extend([Reconnect::Fail; 9].into_iter().chain([Reconnect::Hang]));
    own.send(ConnectionEvent::Closed {
        message: "gone".into(),
        reason: CloseReason::Other,
    })
    .unwrap();
    let mut lost_at = None;
    let start = tokio::time::Instant::now();
    for _ in 0..80 {
        if lost(&fx.drain().await).is_some() && lost_at.is_none() {
            lost_at = Some((tokio::time::Instant::now() - start).as_secs());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(lost_at, Some(70));
}

fn lost(events: &[PoolEvent]) -> Option<OwnConnectionLoss> {
    events.iter().find_map(|event| match event {
        PoolEvent::OwnConnectionLost { reason, .. } => Some(*reason),
        _ => None,
    })
}

/// 034 R24: a token the SFU rejects is fetched again, once.
#[tokio::test(start_paused = true)]
async fn a_rejected_token_is_fetched_again_once() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.state
        .reconnect_outcomes
        .lock()
        .unwrap()
        .push_back(Reconnect::TokenRejected);
    own.send(ConnectionEvent::Closed {
        message: "gone".into(),
        reason: CloseReason::Other,
    })
    .unwrap();
    fx.drain().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    fx.drain().await;
    let fresh: Vec<bool> = fx
        .state
        .reconnects
        .lock()
        .unwrap()
        .iter()
        .map(|(_, fresh)| *fresh)
        .collect();
    assert_eq!(fresh, [false, true]);
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
}

/// 034 R24: rejected again after the refetch, or any stated refusal, ends
/// the budget at once.
#[tokio::test(start_paused = true)]
async fn a_token_rejected_again_after_one_refetch_ends_the_budget_at_once() {
    for outcomes in [
        vec![Reconnect::TokenRejected, Reconnect::TokenRejected],
        vec![Reconnect::Refused],
    ] {
        let mut fx = Fixture::new();
        let own = fx.adopt();
        let start = tokio::time::Instant::now();
        fx.state.reconnect_outcomes.lock().unwrap().extend(outcomes);
        own.send(ConnectionEvent::Closed {
            message: "gone".into(),
            reason: CloseReason::Other,
        })
        .unwrap();
        let mut events = fx.drain().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        events.extend(fx.drain().await);
        assert_eq!(lost(&events), Some(OwnConnectionLoss::Refused));
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "at once, not at 60 s"
        );
        let attempts = fx.state.reconnects.lock().unwrap().len();
        tokio::time::sleep(Duration::from_secs(120)).await;
        fx.drain().await;
        assert_eq!(
            fx.state.reconnects.lock().unwrap().len(),
            attempts,
            "never retried"
        );
        assert_eq!(fx.pool.own_connection_state(), ConnectionState::Unreachable);
    }
}

/// 034 R24: the budget runs from the first sign of the loss, and ends the
/// own focus at 60 s, not before.
#[tokio::test(start_paused = true)]
async fn the_reconnect_budget_ends_the_own_focus_after_sixty_seconds() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.state
        .reconnect_outcomes
        .lock()
        .unwrap()
        .extend(std::iter::repeat_n(Reconnect::Fail, 100));
    own.send(ConnectionEvent::Reconnecting).unwrap();
    fx.drain().await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    own.send(ConnectionEvent::Closed {
        message: "gone".into(),
        reason: CloseReason::Other,
    })
    .unwrap();
    fx.drain().await;
    tokio::time::sleep(Duration::from_millis(49_900)).await;
    assert_eq!(lost(&fx.drain().await), None, "not before 60 s");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(lost(&fx.drain().await), Some(OwnConnectionLoss::Budget));
}

/// 034 R24, C10: the first connect runs under the budget from the request;
/// never established, it is `NeverConnected`; established, it is up.
#[tokio::test(start_paused = true)]
async fn the_first_connect_runs_under_the_budget() {
    let mut fx = Fixture::new();
    fx.state
        .reconnect_outcomes
        .lock()
        .unwrap()
        .extend(std::iter::repeat_n(Reconnect::Fail, 100));
    let (connection, _) = fake_connection(&fx.state, OWN_FOCUS);
    let events = fx.pool.connect_own(connection);
    assert!(events.contains(&PoolEvent::Degraded(true)));
    assert_eq!(
        fx.pool.own_connection_state(),
        ConnectionState::Connecting,
        "starting, not interrupted"
    );
    assert!(
        fx.pool.own_handle().is_some(),
        "publishable before it is up"
    );
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(
        lost(&fx.drain().await),
        Some(OwnConnectionLoss::NeverConnected)
    );

    let mut fx = Fixture::new();
    let (connection, _) = fake_connection(&fx.state, OWN_FOCUS);
    fx.pool.connect_own(connection);
    let events = fx.drain().await;
    assert!(events.contains(&connected(OWN_FOCUS)));
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
    assert!(fx.pool.own_connection().is_some());
}

#[tokio::test(start_paused = true)]
async fn constraints_are_debounced_and_follow_the_stream() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);

    let hidden = MediaConstraints {
        visible: false,
        ..MediaConstraints::default()
    };
    fx.pool.set_constraints(
        "bob".into(),
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    fx.pool
        .set_constraints("bob".into(), MediaStreamKind::Camera, hidden);
    tokio::time::sleep(CONSTRAINTS_DEBOUNCE * 2).await;
    fx.drain().await;
    let expected = (
        "id-bob".to_owned(),
        MediaStreamKind::Camera,
        hidden.resolve(MediaStreamKind::Camera),
    );
    // Only the latest of the burst reaches the connection.
    assert_eq!(*fx.state.applied.lock().unwrap(), vec![expected.clone()]);

    // A fresh subscription starts from server defaults: pushed again, at once.
    own.send(track_added("id-bob", MediaStreamKind::Camera))
        .unwrap();
    fx.drain().await;
    assert_eq!(
        *fx.state.applied.lock().unwrap(),
        vec![expected.clone(), expected]
    );
}

/// The last demand applied to `identity`'s `kind`, if any.
fn last_applied(fx: &Fixture, identity: &str, kind: MediaStreamKind) -> Option<StreamDemand> {
    fx.state
        .applied
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(applied, applied_kind, _)| applied == identity && *applied_kind == kind)
        .map(|(_, _, resolved)| resolved.demand)
}

/// 055: turning video off pauses every video stream at once, over the
/// stream's own constraints and over a stage write that lands later; audio
/// is left alone, and turning it on restores each stream's own value.
#[tokio::test(start_paused = true)]
async fn not_receiving_video_pauses_video_over_its_own_constraints() {
    let mut fx = Fixture::new();
    fx.adopt();
    fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    for kind in [
        MediaStreamKind::Camera,
        MediaStreamKind::ScreenShare,
        MediaStreamKind::Microphone,
    ] {
        fx.pool
            .set_constraints("bob".into(), kind, MediaConstraints::default());
    }
    tokio::time::sleep(CONSTRAINTS_DEBOUNCE * 2).await;
    fx.drain().await;
    fx.state.applied.lock().unwrap().clear();

    // No debounce: applied before any timer could fire.
    fx.pool.set_receive_video(false);
    fx.drain().await;
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::Camera),
        Some(StreamDemand::Paused)
    );
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::ScreenShare),
        Some(StreamDemand::Paused)
    );
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::Microphone),
        None
    );

    // The stage keeps writing; nothing it writes lifts the switch.
    fx.pool.set_constraints(
        "bob".into(),
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    tokio::time::sleep(CONSTRAINTS_DEBOUNCE * 2).await;
    fx.drain().await;
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::Camera),
        Some(StreamDemand::Paused)
    );

    fx.pool.set_receive_video(true);
    fx.drain().await;
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::Camera),
        Some(StreamDemand::Active)
    );
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::ScreenShare),
        Some(StreamDemand::Active)
    );
}

/// 055 R13: the switch outlives a transport reconnect, which re-applies
/// every stream's constraints.
#[tokio::test(start_paused = true)]
async fn not_receiving_video_holds_across_a_reconnect() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool.apply_snapshot(&[member_on("bob", OWN_FOCUS)]);
    fx.pool.set_constraints(
        "bob".into(),
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    fx.pool.set_receive_video(false);
    tokio::time::sleep(CONSTRAINTS_DEBOUNCE * 2).await;
    fx.drain().await;
    fx.state.applied.lock().unwrap().clear();

    own.send(ConnectionEvent::Reconnecting).unwrap();
    own.send(ConnectionEvent::Reconnected).unwrap();
    fx.drain().await;
    assert_eq!(
        last_applied(&fx, "id-bob", MediaStreamKind::Camera),
        Some(StreamDemand::Paused)
    );
}

/// 055 R1: a connection made while video is off hears so before it is told
/// whom to receive, so it never subscribes a joiner's video.
#[tokio::test(start_paused = true)]
async fn a_new_connection_is_told_video_is_off_before_whom_to_receive() {
    let mut fx = Fixture::new();
    fx.adopt();
    fx.pool.set_receive_video(false);
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    let told: Vec<&str> = fx
        .state
        .told
        .lock()
        .unwrap()
        .iter()
        .filter(|(key, _)| key == PEER_FOCUS)
        .map(|(_, what)| *what)
        .collect();
    assert_eq!(told.first(), Some(&"video off"));
    assert!(told.contains(&"wanted"));
    assert!(!told.contains(&"video on"));
}

fn reconnecting(key: &str) -> PoolEvent {
    PoolEvent::ConnectionState {
        connection_key: key.into(),
        state: ConnectionState::Reconnecting,
    }
}

fn connected(key: &str) -> PoolEvent {
    PoolEvent::ConnectionState {
        connection_key: key.into(),
        state: ConnectionState::Connected,
    }
}

/// 034 R30: a member's focus is retried on capped backoff for as long as
/// they publish there, and only their departure stops it.
#[tokio::test(start_paused = true)]
async fn a_peer_focus_is_retried_for_as_long_as_a_member_publishes_there() {
    let mut fx = Fixture::new();
    fx.state.fail_attempts.store(u32::MAX, Ordering::SeqCst);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    for _ in 0..100 {
        tokio::time::sleep(BACKOFF_MAX).await;
        fx.drain().await;
    }
    let attempts = fx.connects(PEER_FOCUS);
    assert!(attempts >= 95, "still trying at 50 min: {attempts}");
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Reconnecting)
    );

    fx.pool.apply_snapshot(&[]);
    tokio::time::sleep(BACKOFF_MAX * 4).await;
    fx.drain().await;
    assert!(
        fx.connects(PEER_FOCUS) <= attempts + 1,
        "stopped with the member"
    );
}

/// 034 R16, R28: unmappable identities are listed until they map or leave;
/// a member with no supported transport is unreachable; our own media is
/// connecting until the own focus is adopted, reconnecting once it was up.
#[tokio::test(start_paused = true)]
async fn unmappable_identities_and_unreachable_members_are_reported() {
    let mut fx = Fixture::new();
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connecting);
    let own = fx.adopt();
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
    fx.pool.apply_snapshot(&[member_on("own", OWN_FOCUS)]);

    own.send(ConnectionEvent::RemoteJoined {
        identity: "id-bob".into(),
    })
    .unwrap();
    own.send(ConnectionEvent::RemoteJoined {
        identity: "id-stranger".into(),
    })
    .unwrap();
    fx.drain().await;
    assert_eq!(fx.pool.unmappable(), ["id-bob", "id-stranger"]);

    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("bob", OWN_FOCUS)]);
    assert_eq!(fx.pool.unmappable(), ["id-stranger"], "bob mapped");
    own.send(ConnectionEvent::RemoteLeft {
        identity: "id-stranger".into(),
    })
    .unwrap();
    fx.drain().await;
    assert!(fx.pool.unmappable().is_empty(), "the stranger left");

    own.send(ConnectionEvent::Reconnecting).unwrap();
    fx.drain().await;
    assert_eq!(
        fx.pool.own_connection_state(),
        ConnectionState::Reconnecting
    );
    assert_eq!(
        fx.pool.member_connection("bob"),
        Some(ConnectionState::Reconnecting)
    );
}

mod fallback {
    //! 034 R25: our own focus down past the grace, with signalling working
    //! and a peer connection up, moves our media onto the busiest peer focus.

    use super::*;

    const THIRD_FOCUS: &str = "https://sfu-c.example.org";

    /// Own focus adopted; bob and carol on the peer focus, dave on a third.
    async fn call(sfu_fallback: bool) -> (Fixture, UnboundedSender<ConnectionEvent>) {
        let mut fx = Fixture::with_fallback(sfu_fallback);
        let own = fx.adopt();
        fx.pool.apply_snapshot(&[
            member_on("own", OWN_FOCUS),
            member_on("bob", PEER_FOCUS),
            member_on("carol", PEER_FOCUS),
            member_on("dave", THIRD_FOCUS),
        ]);
        fx.drain().await;
        (fx, own)
    }

    /// The transport gives our own focus up, and every reconnect fails.
    fn lose_own(fx: &Fixture, own: &UnboundedSender<ConnectionEvent>) {
        fx.state
            .reconnect_outcomes
            .lock()
            .unwrap()
            .extend([Reconnect::Fail; 40]);
        own.send(ConnectionEvent::Closed {
            message: "gone".into(),
            reason: CloseReason::Other,
        })
        .unwrap();
    }

    /// Runs `secs` seconds a second at a time; every event with the second
    /// it came at, counted from `start`.
    async fn run(
        fx: &mut Fixture,
        start: tokio::time::Instant,
        secs: u64,
    ) -> Vec<(u64, PoolEvent)> {
        let mut events = Vec::new();
        for _ in 0..secs {
            let at = (tokio::time::Instant::now() - start).as_secs();
            events.extend(fx.drain().await.into_iter().map(|event| (at, event)));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        events
    }

    fn moved(events: &[(u64, PoolEvent)]) -> Option<(u64, String)> {
        events.iter().find_map(|(at, event)| match event {
            PoolEvent::OwnFocusMoved {
                connection_key,
                transport,
            } => {
                assert_eq!(
                    *transport,
                    RtcTransport::LiveKit(LiveKitTransport::service(connection_key.clone()))
                );
                Some((*at, connection_key.clone()))
            }
            _ => None,
        })
    }

    fn lost_at(events: &[(u64, PoolEvent)]) -> Option<(u64, OwnConnectionLoss)> {
        events.iter().find_map(|(at, event)| match event {
            PoolEvent::OwnConnectionLost { reason, .. } => Some((*at, *reason)),
            _ => None,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn the_busiest_peer_connection_is_taken_over_at_ten_seconds() {
        let (mut fx, own) = call(true).await;
        let start = tokio::time::Instant::now();
        lose_own(&fx, &own);
        let events = run(&mut fx, start, 70).await;

        assert_eq!(moved(&events), Some((10, PEER_FOCUS.to_owned())));
        assert_eq!(*fx.state.takeovers.lock().unwrap(), [PEER_FOCUS]);
        assert_eq!(lost_at(&events), None);
        assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
        let after: Vec<u64> = fx
            .state
            .reconnects
            .lock()
            .unwrap()
            .iter()
            .map(|(at, _)| (*at - start).as_secs())
            .filter(|at| *at >= 10)
            .collect();
        assert!(after.is_empty(), "the own attempt dropped: {after:?}");
        // The old focus has nobody else on it: nothing to reconnect.
        assert_eq!(fx.connects(OWN_FOCUS), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn without_the_host_flag_the_budget_runs_out() {
        let (mut fx, own) = call(false).await;
        let start = tokio::time::Instant::now();
        lose_own(&fx, &own);
        let events = run(&mut fx, start, 70).await;
        assert_eq!(moved(&events), None);
        assert_eq!(lost_at(&events), Some((60, OwnConnectionLoss::Budget)));
    }

    #[tokio::test(start_paused = true)]
    async fn no_fallback_while_every_connection_is_down() {
        let (mut fx, own) = call(true).await;
        let start = tokio::time::Instant::now();
        fx.sender(PEER_FOCUS)
            .send(ConnectionEvent::Reconnecting)
            .unwrap();
        fx.sender(THIRD_FOCUS)
            .send(ConnectionEvent::Reconnecting)
            .unwrap();
        lose_own(&fx, &own);
        let events = run(&mut fx, start, 70).await;
        assert_eq!(moved(&events), None);
        assert!(fx.state.takeovers.lock().unwrap().is_empty());
        assert_eq!(lost_at(&events), Some((60, OwnConnectionLoss::Budget)));
    }

    #[tokio::test(start_paused = true)]
    async fn no_fallback_in_a_single_sfu_call() {
        let mut fx = Fixture::with_fallback(true);
        let own = fx.adopt();
        fx.pool
            .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("bob", OWN_FOCUS)]);
        fx.drain().await;
        let start = tokio::time::Instant::now();
        lose_own(&fx, &own);
        let events = run(&mut fx, start, 70).await;
        assert_eq!(moved(&events), None);
        assert_eq!(lost_at(&events), Some((60, OwnConnectionLoss::Budget)));
    }

    /// The busiest focus is down while another peer's is up: the move waits
    /// for it, and happens as it comes back.
    #[tokio::test(start_paused = true)]
    async fn a_peer_connection_coming_back_mid_outage_enables_the_fallback() {
        let (mut fx, own) = call(true).await;
        let start = tokio::time::Instant::now();
        let peer = fx.sender(PEER_FOCUS);
        peer.send(ConnectionEvent::Reconnecting).unwrap();
        lose_own(&fx, &own);
        let mut events = run(&mut fx, start, 25).await;
        assert_eq!(moved(&events), None);
        peer.send(ConnectionEvent::Reconnected).unwrap();
        events.extend(run(&mut fx, start, 5).await);
        assert_eq!(moved(&events), Some((25, PEER_FOCUS.to_owned())));
    }

    #[tokio::test(start_paused = true)]
    async fn the_fallback_needs_signalling() {
        let (mut fx, own) = call(true).await;
        let start = tokio::time::Instant::now();
        fx.pool.set_signalling_reachable(false);
        lose_own(&fx, &own);
        let mut events = run(&mut fx, start, 20).await;
        assert_eq!(moved(&events), None);
        events.extend(
            fx.pool
                .set_signalling_reachable(true)
                .into_iter()
                .map(|event| (20, event)),
        );
        assert_eq!(moved(&events), Some((20, PEER_FOCUS.to_owned())));
    }

    /// Our own focus back first: the pending fallback is dropped.
    #[tokio::test(start_paused = true)]
    async fn our_own_focus_back_first_wins() {
        let (mut fx, own) = call(true).await;
        let start = tokio::time::Instant::now();
        let peer = fx.sender(PEER_FOCUS);
        peer.send(ConnectionEvent::Reconnecting).unwrap();
        fx.state
            .reconnect_outcomes
            .lock()
            .unwrap()
            .extend([Reconnect::Fail; 4]);
        own.send(ConnectionEvent::Closed {
            message: "gone".into(),
            reason: CloseReason::Other,
        })
        .unwrap();
        // Attempts at 0, 1, 3, 7 fail; the one at 15 lands.
        let mut events = run(&mut fx, start, 18).await;
        peer.send(ConnectionEvent::Reconnected).unwrap();
        events.extend(run(&mut fx, start, 5).await);
        assert_eq!(moved(&events), None);
        assert!(fx.state.takeovers.lock().unwrap().is_empty());
        assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
    }

    /// Whoever else publishes on the old focus is subscribed to as a peer's.
    #[tokio::test(start_paused = true)]
    async fn the_old_focus_is_connected_as_a_peer_when_others_remain_there() {
        let (mut fx, own) = call(true).await;
        fx.pool.apply_snapshot(&[
            member_on("own", OWN_FOCUS),
            member_on("erin", OWN_FOCUS),
            member_on("bob", PEER_FOCUS),
            member_on("carol", PEER_FOCUS),
        ]);
        let start = tokio::time::Instant::now();
        lose_own(&fx, &own);
        let events = run(&mut fx, start, 12).await;
        assert_eq!(moved(&events), Some((10, PEER_FOCUS.to_owned())));
        assert_eq!(fx.connects(OWN_FOCUS), 1);
        assert_eq!(
            fx.pool.member_connection("erin"),
            Some(ConnectionState::Connected)
        );
    }
    #[derive(Clone, Debug)]
    enum Step {
        OwnClosed,
        PeerReconnecting,
        PeerReconnected,
        Signalling(bool),
        Wait(u64),
    }

    fn step() -> impl proptest::strategy::Strategy<Value = Step> {
        use proptest::prelude::*;
        prop_oneof![
            Just(Step::OwnClosed),
            Just(Step::PeerReconnecting),
            Just(Step::PeerReconnected),
            any::<bool>().prop_map(Step::Signalling),
            (1u64..20).prop_map(Step::Wait),
        ]
    }

    proptest::proptest! {
            #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

            /// Whatever the order of losses, reconnect outcomes, peer outages and
            /// signalling: our media moves only with the host flag, only while
            /// signalling is reachable, first to the busiest focus, never back to
            /// our own, and again (or given up) only once the focus it moved to
            /// was lost in turn.
            #[test]
            fn a_fallback_is_taken_only_on_its_terms(
                sfu_fallback: bool,
                fails in proptest::collection::vec(proptest::bool::ANY, 0..40),
                steps in proptest::collection::vec(step(), 1..30),
            ) {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .start_paused(true)
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    let (mut fx, own) = call(sfu_fallback).await;
                    fx.state.reconnect_outcomes.lock().unwrap().extend(
                        fails
                            .iter()
                            .map(|fail| if *fail { Reconnect::Fail } else { Reconnect::Ok }),
                    );
                    let peer = fx.sender(PEER_FOCUS);
                    let mut reachable = true;
                    let mut moves = 0;
                    let mut new_focus_lost = false;
                    for step in steps {
                        new_focus_lost |= moves > 0 && matches!(step, Step::PeerReconnecting);
                        let events = match step {
                            Step::OwnClosed => {
                                let _ = own.send(ConnectionEvent::Closed {
                                    message: "gone".into(),
    reason: CloseReason::Other,
                                });
                                fx.drain().await
                            }
                            Step::PeerReconnecting => {
                                let _ = peer.send(ConnectionEvent::Reconnecting);
                                fx.drain().await
                            }
                            Step::PeerReconnected => {
                                let _ = peer.send(ConnectionEvent::Reconnected);
                                fx.drain().await
                            }
                            Step::Signalling(now) => {
                                reachable = now;
                                let mut events = fx.pool.set_signalling_reachable(now);
                                events.extend(fx.drain().await);
                                events
                            }
                            Step::Wait(secs) => {
                                let mut events = Vec::new();
                                for _ in 0..secs {
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                    events.extend(fx.drain().await);
                                }
                                events
                            }
                        };
                        for event in &events {
                            if let PoolEvent::OwnFocusMoved { connection_key, .. } = event {
                                assert!(sfu_fallback, "moved without the host flag");
                                assert!(reachable, "moved while signalling was down");
                                assert_ne!(connection_key, OWN_FOCUS, "never back");
                                if moves == 0 {
                                    assert_eq!(connection_key, PEER_FOCUS, "the busiest focus");
                                } else {
                                    assert!(new_focus_lost, "moved again with no new loss");
                                }
                                moves += 1;
                            }
                            if matches!(event, PoolEvent::OwnConnectionLost { .. }) {
                                assert!(moves == 0 || new_focus_lost, "given up after moving away");
                            }
                        }
                    }
                });
            }
        }
}

/// Found by the identity property: a membership that lapses and returns
/// under the same member id (a republish after an outage, 034 R17/R19) gets
/// its media back. The SFU kept carrying it and will not announce it again.
#[tokio::test(start_paused = true)]
async fn a_member_returning_under_the_same_member_id_gets_their_media_back() {
    let mut fx = Fixture::new();
    fx.pool.apply_snapshot(&[member_on("bob", PEER_FOCUS)]);
    fx.drain().await;
    fx.sender(PEER_FOCUS)
        .send(track_added("id-bob", MediaStreamKind::Microphone))
        .unwrap();
    fx.drain().await;

    fx.pool.apply_snapshot(&[]);
    assert!(
        fx.pool
            .remote_tracks()
            .get("bob", MediaStreamKind::Microphone)
            .is_none()
    );
    let events = fx.pool.apply_snapshot(&[member_on("bob", PEER_FOCUS)]);

    assert!(events.contains(&PoolEvent::StreamAdded {
        member_id: "bob".into(),
        kind: MediaStreamKind::Microphone,
    }));
    assert!(
        fx.pool
            .remote_tracks()
            .get("bob", MediaStreamKind::Microphone)
            .is_some()
    );
}

/// 034 R25: a member moving focus is added on the new connection before the
/// old one removes them: the replaced track is reported removed and added,
/// so readers reopen, and the late removal leaves the new track alone.
#[tokio::test(start_paused = true)]
async fn a_late_removal_from_the_old_connection_keeps_the_moved_track() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("bob", OWN_FOCUS)]);
    own.send(track_added("id-bob", MediaStreamKind::Camera))
        .unwrap();
    fx.drain().await;

    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("bob", PEER_FOCUS)]);
    fx.drain().await;
    fx.sender(PEER_FOCUS)
        .send(track_added("id-bob", MediaStreamKind::Camera))
        .unwrap();
    own.send(ConnectionEvent::TrackRemoved {
        identity: "id-bob".into(),
        kind: MediaStreamKind::Camera,
    })
    .unwrap();
    let events = fx.drain().await;
    let streams: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                PoolEvent::StreamRemoved { .. } | PoolEvent::StreamAdded { .. }
            )
        })
        .collect();
    assert_eq!(
        streams,
        [
            &PoolEvent::StreamRemoved {
                member_id: "bob".into(),
                kind: MediaStreamKind::Camera,
            },
            &PoolEvent::StreamAdded {
                member_id: "bob".into(),
                kind: MediaStreamKind::Camera,
            },
        ],
        "one pair for the replacement, nothing for the late removal"
    );
    assert!(
        fx.pool
            .remote_tracks()
            .get("bob", MediaStreamKind::Camera)
            .is_some()
    );
}

mod identity {
    //! The identity mapping under arbitrary interleavings of membership
    //! snapshots, SFU events (members' and strangers'), key imports,
    //! connections dropping and time, checked after every step against a
    //! model of what is published where:
    //!
    //! 1. a stream is reported added only when absent and removed only when
    //!    present, and the reported streams are exactly the subscribed tracks;
    //! 2. every subscribed track is a current member's, and every track a
    //!    current member has live on a connection is subscribed (media that
    //!    beat its membership included);
    //! 3. a key is reported only for a current member, under their identity,
    //!    and one imported before the membership is reported when it lands;
    //! 4. `unmappable()` is exactly the identities that joined a live
    //!    connection while mapping to no member and have not left it or been
    //!    mapped since (034 R16: a participant whose membership we have not
    //!    seen; a member whose membership ends is not re-listed, or every
    //!    hang-up would flash an unknown participant until the SFU drops them).

    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;

    use super::*;

    const FOCI: [&str; 2] = ["https://sfu-a.example.org", "https://sfu-b.example.org"];
    const MEMBERS: [&str; 3] = ["m0", "m1", "m2"];
    const STRANGERS: [&str; 2] = ["s0", "s1"];
    const KINDS: [MediaStreamKind; 2] = [MediaStreamKind::Microphone, MediaStreamKind::Camera];

    /// Who an SFU event is about: a member (by index) or a stranger.
    #[derive(Clone, Copy, Debug)]
    enum Who {
        Member(usize),
        Stranger(usize),
    }

    impl Who {
        fn identity(self) -> String {
            match self {
                Who::Member(n) => format!("id-{}", MEMBERS[n]),
                Who::Stranger(n) => format!("id-{}", STRANGERS[n]),
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// The members in the snapshot, each on one focus.
        Snapshot(Vec<(usize, usize)>),
        TrackAdded(usize, Who, usize),
        TrackRemoved(usize, Who, usize),
        RemoteJoined(usize, Who),
        RemoteLeft(usize, Who),
        KeyImported(Who, u8),
        ConnectionDown(usize),
        Advance(u64),
    }

    fn who() -> impl Strategy<Value = Who> {
        prop_oneof![
            3 => (0..MEMBERS.len()).prop_map(Who::Member),
            1 => (0..STRANGERS.len()).prop_map(Who::Stranger),
        ]
    }

    fn step() -> impl Strategy<Value = Step> {
        let focus = 0..FOCI.len();
        let kind = 0..KINDS.len();
        prop_oneof![
            3 => proptest::collection::btree_map(0..MEMBERS.len(), 0..FOCI.len(), 0..=MEMBERS.len())
                .prop_map(|members| Step::Snapshot(members.into_iter().collect())),
            4 => (focus.clone(), who(), kind.clone())
                .prop_map(|(f, w, k)| Step::TrackAdded(f, w, k)),
            2 => (focus.clone(), who(), kind).prop_map(|(f, w, k)| Step::TrackRemoved(f, w, k)),
            2 => (focus.clone(), who()).prop_map(|(f, w)| Step::RemoteJoined(f, w)),
            1 => (focus.clone(), who()).prop_map(|(f, w)| Step::RemoteLeft(f, w)),
            2 => (who(), 0u8..3).prop_map(|(w, i)| Step::KeyImported(w, i)),
            1 => focus.prop_map(Step::ConnectionDown),
            2 => (0u64..12_000).prop_map(Step::Advance),
        ]
    }

    /// What the SFUs and the host have done, as far as the pool can know.
    #[derive(Default)]
    struct Model {
        /// The latest snapshot: member id → focus.
        snapshot: BTreeMap<String, String>,
        /// Tracks live on a connection: (identity, kind) → focus.
        published: BTreeMap<(String, MediaStreamKind), String>,
        /// Identities that joined a connection unmapped: identity → focus.
        unmapped: BTreeMap<String, String>,
        /// Keys imported for an identity no member had: identity → indexes.
        pending_keys: BTreeMap<String, BTreeSet<u8>>,
        /// Streams as the pool reported them.
        streams: BTreeSet<(String, MediaStreamKind)>,
    }

    fn member_of(identity: &str) -> Option<&'static str> {
        MEMBERS
            .iter()
            .find(|member| format!("id-{member}") == identity)
            .copied()
    }

    fn live(fx: &Fixture, focus: &str) -> Option<UnboundedSender<ConnectionEvent>> {
        let up = fx
            .pool
            .pool
            .get(focus)
            .is_some_and(|entry| matches!(entry.state, ConnState::Up { .. }));
        up.then(|| fx.state.senders.lock().unwrap().get(focus).cloned())
            .flatten()
    }

    /// The connection to `focus` is gone, as the pool will see it: what was
    /// on it is not any more.
    fn connection_gone(model: &mut Model, focus: &str) {
        model.published.retain(|_, on| on != focus);
        model.unmapped.retain(|_, on| on != focus);
    }

    fn apply(model: &mut Model, events: &[PoolEvent], step: &Step) {
        for event in events {
            match event {
                PoolEvent::StreamAdded { member_id, kind } => {
                    assert!(
                        model.streams.insert((member_id.clone(), *kind)),
                        "after {step:?}: {member_id} {kind:?} added twice"
                    );
                }
                PoolEvent::StreamRemoved { member_id, kind } => {
                    assert!(
                        model.streams.remove(&(member_id.clone(), *kind)),
                        "after {step:?}: {member_id} {kind:?} removed while absent"
                    );
                }
                PoolEvent::KeyImported {
                    member_id,
                    identity,
                    key_index,
                } => {
                    assert!(
                        model.snapshot.contains_key(member_id),
                        "after {step:?}: a key reported for {member_id}, not a member"
                    );
                    assert_eq!(*identity, format!("id-{member_id}"), "after {step:?}");
                    if let Some(pending) = model.pending_keys.get_mut(identity) {
                        pending.remove(key_index);
                    }
                }
                _ => {}
            }
        }
    }

    fn check(fx: &Fixture, model: &Model, step: &Step) {
        let tracks: BTreeSet<(String, MediaStreamKind)> =
            fx.pool.tracks.lock().unwrap().keys().cloned().collect();
        // 1.
        assert_eq!(
            tracks, model.streams,
            "after {step:?}: the subscribed tracks are not the reported streams"
        );
        // 2.
        for (member_id, _) in &tracks {
            assert!(
                model.snapshot.contains_key(member_id),
                "after {step:?}: a track of {member_id}, not a member"
            );
        }
        for (identity, kind) in model.published.keys() {
            if let Some(member) = member_of(identity)
                && model.snapshot.contains_key(member)
            {
                assert!(
                    tracks.contains(&(member.to_owned(), *kind)),
                    "after {step:?}: {member}'s live {kind:?} is not subscribed"
                );
            }
        }
        // 3.
        for (identity, pending) in &model.pending_keys {
            if member_of(identity).is_some_and(|member| model.snapshot.contains_key(member)) {
                assert!(
                    pending.is_empty(),
                    "after {step:?}: keys {pending:?} of {identity} never reported"
                );
            }
        }
        // 4.
        let expected: BTreeSet<String> = model.unmapped.keys().cloned().collect();
        let unmappable: BTreeSet<String> = fx.pool.unmappable().into_iter().collect();
        assert_eq!(
            unmappable, expected,
            "after {step:?}: unmappable identities"
        );
    }

    async fn run(steps: Vec<Step>) {
        let mut fx = Fixture::new();
        let mut model = Model::default();
        for step in steps {
            let mut events = Vec::new();
            match &step {
                Step::Snapshot(members) => {
                    let snapshot: Vec<JoinedMembership> = members
                        .iter()
                        .map(|(member, focus)| member_on(MEMBERS[*member], FOCI[*focus]))
                        .collect();
                    let departed: Vec<String> = model
                        .snapshot
                        .keys()
                        .filter(|member| {
                            !members.iter().any(|(m, _)| MEMBERS[*m] == member.as_str())
                        })
                        .cloned()
                        .collect();
                    // A departure takes its streams without events; the owner
                    // drops the member as a whole.
                    for member in &departed {
                        model.streams.retain(|(m, _)| m != member);
                    }
                    model.snapshot = members
                        .iter()
                        .map(|(member, focus)| {
                            (MEMBERS[*member].to_owned(), FOCI[*focus].to_owned())
                        })
                        .collect();
                    model.unmapped.retain(|identity, _| {
                        member_of(identity).is_none_or(|m| !model.snapshot.contains_key(m))
                    });
                    events.extend(fx.pool.apply_snapshot(&snapshot));
                }
                Step::TrackAdded(focus, who, kind) => {
                    if let Some(sender) = live(&fx, FOCI[*focus]) {
                        sender
                            .send(track_added(&who.identity(), KINDS[*kind]))
                            .unwrap();
                        model
                            .published
                            .insert((who.identity(), KINDS[*kind]), FOCI[*focus].to_owned());
                    }
                }
                Step::TrackRemoved(focus, who, kind) => {
                    if let Some(sender) = live(&fx, FOCI[*focus]) {
                        sender
                            .send(ConnectionEvent::TrackRemoved {
                                identity: who.identity(),
                                kind: KINDS[*kind],
                            })
                            .unwrap();
                        let key = (who.identity(), KINDS[*kind]);
                        if model.published.get(&key).map(String::as_str) == Some(FOCI[*focus]) {
                            model.published.remove(&key);
                        }
                    }
                }
                Step::RemoteJoined(focus, who) => {
                    if let Some(sender) = live(&fx, FOCI[*focus]) {
                        sender
                            .send(ConnectionEvent::RemoteJoined {
                                identity: who.identity(),
                            })
                            .unwrap();
                        let mapped = member_of(&who.identity())
                            .is_some_and(|m| model.snapshot.contains_key(m));
                        if !mapped {
                            model
                                .unmapped
                                .insert(who.identity(), FOCI[*focus].to_owned());
                        }
                    }
                }
                Step::RemoteLeft(focus, who) => {
                    if let Some(sender) = live(&fx, FOCI[*focus]) {
                        sender
                            .send(ConnectionEvent::RemoteLeft {
                                identity: who.identity(),
                            })
                            .unwrap();
                        model.unmapped.remove(&who.identity());
                    }
                }
                Step::KeyImported(who, index) => {
                    let mapped =
                        member_of(&who.identity()).is_some_and(|m| model.snapshot.contains_key(m));
                    if !mapped {
                        model
                            .pending_keys
                            .entry(who.identity())
                            .or_default()
                            .insert(*index);
                    }
                    events.extend(fx.pool.key_imported(who.identity(), *index));
                }
                Step::ConnectionDown(focus) => {
                    if live(&fx, FOCI[*focus]).is_some() {
                        fx.state.senders.lock().unwrap().remove(FOCI[*focus]);
                        connection_gone(&mut model, FOCI[*focus]);
                    }
                }
                Step::Advance(ms) => tokio::time::sleep(Duration::from_millis(*ms)).await,
            }
            events.extend(fx.drain().await);
            // A connection closed for being idle took what was on it.
            for focus in FOCI {
                if !fx.pool.pool.contains_key(focus) {
                    connection_gone(&mut model, focus);
                }
            }
            apply(&mut model, &events, &step);
            check(&fx, &model, &step);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn the_identity_mapping_holds_whatever_arrives_first(
            steps in proptest::collection::vec(step(), 1..40),
        ) {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(run(steps));
        }
    }
}

/// 034 C6: a track refused as unencrypted is reported for its member, also
/// when it beat their membership, and forgotten once they leave the SFU.
#[tokio::test(start_paused = true)]
async fn a_track_sent_in_clear_is_reported_once_its_member_maps() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool.apply_snapshot(&[member_on("own", OWN_FOCUS)]);
    own.send(ConnectionEvent::TrackNotEncrypted {
        identity: "id-bob".into(),
        kind: MediaStreamKind::Camera,
    })
    .unwrap();
    assert!(
        !fx.drain()
            .await
            .iter()
            .any(|event| matches!(event, PoolEvent::SentInClear { .. })),
        "not a member yet"
    );

    let events = fx
        .pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("bob", OWN_FOCUS)]);
    assert!(events.contains(&PoolEvent::SentInClear {
        member_id: "bob".into()
    }));

    own.send(ConnectionEvent::RemoteLeft {
        identity: "id-bob".into(),
    })
    .unwrap();
    fx.drain().await;
    fx.pool.apply_snapshot(&[member_on("own", OWN_FOCUS)]);
    let events = fx
        .pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("bob", OWN_FOCUS)]);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PoolEvent::SentInClear { .. })),
        "left the SFU"
    );
}

/// Same SFU, one member through `/sfu/get`, one through the homeserver: two
/// connections, which is worth a log. Agreeing members are not reported.
#[test]
fn an_sfu_reached_through_both_token_flows_is_reported() {
    let on = |member_id: &str, transport: LiveKitTransport| JoinedMembership {
        transports: vec![RtcTransport::LiveKit(transport)],
        ..member_on(member_id, "unused")
    };
    let both = || {
        LiveKitTransport::new(
            Some("wss://sfu.example.org".into()),
            Some("https://jwt.example.org".into()),
            None,
        )
        .unwrap()
    };
    let bare = || LiveKitTransport::sfu("wss://sfu.example.org");

    assert_eq!(
        split_flow_sfus(&[on("alice", both()), on("bob", bare())]),
        vec!["wss://sfu.example.org".to_owned()]
    );
    assert!(split_flow_sfus(&[on("alice", both()), on("bob", both())]).is_empty());
    assert!(split_flow_sfus(&[on("alice", bare()), on("bob", bare())]).is_empty());
}

/// Each connection receives only the members it serves: a peer's once it is
/// up, and as members come; ours the peers on our focus, never ourselves.
#[tokio::test(start_paused = true)]
async fn each_connection_is_told_to_receive_only_its_own_members() {
    let mut fx = Fixture::new();
    fx.adopt();
    fx.pool.apply_snapshot(&[
        member_on("own", OWN_FOCUS),
        member_on("bob", OWN_FOCUS),
        member_on("carol", PEER_FOCUS),
    ]);
    fx.drain().await;
    assert_eq!(fx.wanted(OWN_FOCUS), Some(vec!["id-bob".to_owned()]));
    assert_eq!(fx.wanted(PEER_FOCUS), Some(vec!["id-carol".to_owned()]));

    fx.pool.apply_snapshot(&[
        member_on("own", OWN_FOCUS),
        member_on("bob", OWN_FOCUS),
        member_on("carol", PEER_FOCUS),
        member_on("dave", PEER_FOCUS),
    ]);
    fx.drain().await;
    assert_eq!(
        fx.wanted(PEER_FOCUS),
        Some(vec!["id-carol".to_owned(), "id-dave".to_owned()])
    );
    assert_eq!(fx.wanted(OWN_FOCUS), Some(vec!["id-bob".to_owned()]));
}

/// A peer connection still connecting has no one to tell; it is told the
/// moment it is up.
#[tokio::test(start_paused = true)]
async fn a_peer_connection_is_told_whom_to_receive_once_up() {
    let mut fx = Fixture::new();
    fx.adopt();
    fx.state.fail_attempts.store(1, Ordering::SeqCst);
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    assert_eq!(fx.wanted(PEER_FOCUS), None, "the first attempt failed");
    tokio::time::sleep(Duration::from_secs(30)).await;
    fx.drain().await;
    assert_eq!(fx.wanted(PEER_FOCUS), Some(vec!["id-carol".to_owned()]));
}

// Spec 049 R3, R5: a member publishing both token flows is found, and its
// keys reported, under whichever identity it turns up with.
#[tokio::test]
async fn a_member_naming_both_flows_is_found_under_either_identity() {
    let mut fx = Fixture::new();
    let own = fx.adopt();

    own.send(track_added("h-both-bob", MediaStreamKind::Microphone))
        .unwrap();
    fx.drain().await;
    assert!(fx.pool.key_imported("h-both-bob".into(), 0).is_empty());

    let events = fx.pool.apply_snapshot(&[member_on("both-bob", OWN_FOCUS)]);
    assert_eq!(
        events,
        vec![
            PoolEvent::StreamAdded {
                member_id: "both-bob".into(),
                kind: MediaStreamKind::Microphone,
            },
            PoolEvent::KeyImported {
                member_id: "both-bob".into(),
                identity: "h-both-bob".into(),
                key_index: 0,
            },
        ]
    );
    assert_eq!(
        fx.pool.key_imported("id-both-bob".into(), 1),
        vec![PoolEvent::KeyImported {
            member_id: "both-bob".into(),
            identity: "id-both-bob".into(),
            key_index: 1,
        }]
    );
    let mut wanted = fx.wanted(OWN_FOCUS).unwrap_or_default();
    wanted.sort();
    assert_eq!(wanted, ["h-both-bob", "id-both-bob"]);
}

// Spec 049 R4: present under both identities at once, the member is one
// member, and one identity leaving does not take the other's media.
#[tokio::test]
async fn a_member_present_under_both_identities_keeps_the_other_s_media() {
    let mut fx = Fixture::new();
    let own = fx.adopt();
    fx.pool.apply_snapshot(&[member_on("both-bob", OWN_FOCUS)]);

    own.send(track_added("id-both-bob", MediaStreamKind::Camera))
        .unwrap();
    own.send(track_added("h-both-bob", MediaStreamKind::Microphone))
        .unwrap();
    fx.drain().await;
    let tracks = fx.pool.remote_tracks();
    assert!(tracks.get("both-bob", MediaStreamKind::Camera).is_some());
    assert!(
        tracks
            .get("both-bob", MediaStreamKind::Microphone)
            .is_some()
    );

    // The legacy identity's camera is replaced by the hashed one's, then the
    // legacy identity drops its camera: the hashed one's stays.
    own.send(track_added("h-both-bob", MediaStreamKind::Camera))
        .unwrap();
    own.send(ConnectionEvent::TrackRemoved {
        identity: "id-both-bob".into(),
        kind: MediaStreamKind::Camera,
    })
    .unwrap();
    fx.drain().await;
    assert!(
        fx.pool
            .remote_tracks()
            .get("both-bob", MediaStreamKind::Camera)
            .is_some()
    );
}

// ---- one connection per SFU room and identity (spec 067) -----------------

/// A second JWT service in front of the SFU that `PEER_FOCUS` leads to.
const OTHER_FOCUS: &str = "https://jwt-c.example.org";
/// A third one.
const THIRD_FOCUS: &str = "https://jwt-d.example.org";

fn unreachable(key: &str) -> PoolEvent {
    PoolEvent::ConnectionState {
        connection_key: key.into(),
        state: ConnectionState::Unreachable,
    }
}

/// 067 R1, R15, R17: two keys whose tokens are for one SFU room and identity
/// are one connection. Each key still asked for its own token.
#[tokio::test(start_paused = true)]
async fn two_keys_for_one_sfu_room_and_identity_share_one_connection() {
    let mut fx = Fixture::new();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    let events = fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    assert!(events.is_empty());
    assert!(fx.drain().await.is_empty(), "nothing degrades");

    assert_eq!(fx.resolves(PEER_FOCUS), 1);
    assert_eq!(fx.resolves(OTHER_FOCUS), 1, "its own token was asked for");
    assert_eq!(fx.connects(PEER_FOCUS), 1);
    assert_eq!(fx.connects(OTHER_FOCUS), 0, "no second connection");
}

/// 067 R3: the check is on what the tokens say, whichever arrives first.
#[tokio::test(start_paused = true)]
async fn the_key_whose_token_arrives_first_connects_whatever_the_order() {
    let mut fx = Fixture::new();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    let slow = fx.gate(&format!("resolve {PEER_FOCUS}"));
    fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    fx.drain().await;
    assert_eq!(fx.connects(OTHER_FOCUS), 1);
    assert_eq!(fx.connects(PEER_FOCUS), 0);

    slow.send(()).unwrap();
    fx.drain().await;
    assert_eq!(fx.connects(OTHER_FOCUS), 1);
    assert_eq!(fx.connects(PEER_FOCUS), 0, "shared, not connected");
    assert_eq!(
        fx.wanted(OTHER_FOCUS),
        Some(vec!["id-carol".to_owned(), "id-dave".to_owned()])
    );
}

/// 067 R5: the same SFU and room under another identity, or another room,
/// is another connection.
#[tokio::test(start_paused = true)]
async fn another_identity_or_room_is_another_connection() {
    for other in [
        ResolvedConnection {
            identity: "someone else".into(),
            ..own_resolved(PEER_FOCUS)
        },
        ResolvedConnection {
            room: "another room".into(),
            ..own_resolved(PEER_FOCUS)
        },
        ResolvedConnection {
            // Compared as the token service gave it: no normalising.
            sfu: format!("{PEER_FOCUS}/"),
            ..own_resolved(PEER_FOCUS)
        },
    ] {
        let mut fx = Fixture::new();
        fx.state
            .resolved
            .lock()
            .unwrap()
            .insert(OTHER_FOCUS.to_owned(), other);
        fx.pool.apply_snapshot(&[
            member_on("carol", PEER_FOCUS),
            member_on("dave", OTHER_FOCUS),
        ]);
        fx.drain().await;
        assert_eq!(fx.connects(PEER_FOCUS), 1);
        assert_eq!(fx.connects(OTHER_FOCUS), 1);
    }
}

/// 067 R7, R8: a member whose key shares another's connection is received on
/// it, constrained on it, and reads its state.
#[tokio::test(start_paused = true)]
async fn a_member_on_a_shared_connection_is_received_and_reads_its_state() {
    let mut fx = Fixture::new();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    fx.drain().await;
    assert_eq!(
        fx.wanted(PEER_FOCUS),
        Some(vec!["id-carol".to_owned(), "id-dave".to_owned()])
    );

    let shared = fx.sender(PEER_FOCUS);
    shared
        .send(track_added("id-dave", MediaStreamKind::Camera))
        .unwrap();
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::StreamAdded {
            member_id: "dave".into(),
            kind: MediaStreamKind::Camera,
        }]
    );
    assert!(
        fx.pool
            .remote_tracks()
            .get("dave", MediaStreamKind::Camera)
            .is_some()
    );

    fx.pool.set_constraints(
        "dave".into(),
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    tokio::time::sleep(CONSTRAINTS_DEBOUNCE * 2).await;
    fx.drain().await;
    assert!(last_applied(&fx, "id-dave", MediaStreamKind::Camera).is_some());

    shared.send(ConnectionEvent::Reconnecting).unwrap();
    fx.drain().await;
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Reconnecting)
    );
    shared.send(ConnectionEvent::Reconnected).unwrap();
    fx.drain().await;
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Connected)
    );
}

/// 067 R12: a retry is checked like a first connect. A key that had a
/// connection of its own shares another's once its token says so.
#[tokio::test(start_paused = true)]
async fn a_retry_is_checked_again() {
    let mut fx = Fixture::new();
    fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    fx.drain().await;
    assert_eq!(fx.connects(OTHER_FOCUS), 1);

    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.sender(OTHER_FOCUS)
        .send(ConnectionEvent::Closed {
            message: "gone".into(),
            reason: CloseReason::Other,
        })
        .unwrap();
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(true), reconnecting(OTHER_FOCUS)]
    );
    tokio::time::sleep(BACKOFF_BASE * 2).await;
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(false), connected(OTHER_FOCUS)]
    );
    assert_eq!(fx.resolves(OTHER_FOCUS), 2);
    assert_eq!(fx.connects(OTHER_FOCUS), 1, "not connected again");
    assert_eq!(
        fx.wanted(PEER_FOCUS),
        Some(vec!["id-carol".to_owned(), "id-dave".to_owned()])
    );
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Connected)
    );
}

/// 067 R10, R16: a shared connection stays while anyone is carried on it,
/// whoever's key it was opened for, and closes after the last one left.
#[tokio::test(start_paused = true)]
async fn a_shared_connection_stays_until_its_last_member_left() {
    let mut fx = Fixture::new();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    fx.drain().await;

    // The member it was opened for leaves; the other is still carried.
    fx.pool.apply_snapshot(&[member_on("dave", OTHER_FOCUS)]);
    tokio::time::sleep(IDLE_GRACE * 2).await;
    fx.drain().await;
    assert!(fx.state.closes.lock().unwrap().is_empty());
    assert_eq!(fx.wanted(PEER_FOCUS), Some(vec!["id-dave".to_owned()]));
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Connected)
    );
    assert_eq!(fx.connects(PEER_FOCUS) + fx.connects(OTHER_FOCUS), 1);

    fx.pool.apply_snapshot(&[]);
    tokio::time::sleep(IDLE_GRACE * 2).await;
    fx.drain().await;
    assert_eq!(*fx.state.closes.lock().unwrap(), vec![PEER_FOCUS]);
}

/// 067 R11, R22: without a token nothing is connected and the member is on
/// no connection, even one in whose room they sit; the token is asked for
/// again as a failed connect is retried, and shared once it arrives.
#[tokio::test(start_paused = true)]
async fn a_key_without_a_token_is_on_no_connection() {
    let mut fx = Fixture::new();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.set_token_available(OTHER_FOCUS, false);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(true), reconnecting(OTHER_FOCUS)]
    );
    assert_eq!(fx.connects(OTHER_FOCUS), 0);
    assert_eq!(fx.wanted(PEER_FOCUS), Some(vec!["id-carol".to_owned()]));
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Reconnecting)
    );
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Connected)
    );

    // Retried as a failed connect always was.
    tokio::time::sleep(backoff_delay(1)).await;
    fx.drain().await;
    assert_eq!(fx.resolves(OTHER_FOCUS), 2);
    tokio::time::sleep(backoff_delay(2)).await;
    fx.drain().await;
    assert_eq!(fx.resolves(OTHER_FOCUS), 3);
    assert_eq!(fx.connects(OTHER_FOCUS), 0);

    fx.set_token_available(OTHER_FOCUS, true);
    tokio::time::sleep(backoff_delay(3)).await;
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::Degraded(false), connected(OTHER_FOCUS)]
    );
    assert_eq!(fx.connects(OTHER_FOCUS), 0);
    assert_eq!(
        fx.wanted(PEER_FOCUS),
        Some(vec!["id-carol".to_owned(), "id-dave".to_owned()])
    );
}

/// 067 R23: a shared connection that is lost belongs to no single key. Each
/// key that led to it asks for its token again, and the first to get one
/// reopens it, here not the one it was opened for.
#[tokio::test(start_paused = true)]
async fn a_lost_shared_connection_is_reopened_by_the_first_key_with_a_token() {
    let mut fx = Fixture::new();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.pool.apply_snapshot(&[member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    fx.pool.apply_snapshot(&[
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ]);
    fx.drain().await;
    assert_eq!(fx.connects(PEER_FOCUS), 1);

    fx.set_token_available(PEER_FOCUS, false);
    fx.sender(PEER_FOCUS)
        .send(ConnectionEvent::Closed {
            message: "gone".into(),
            reason: CloseReason::Other,
        })
        .unwrap();
    assert_eq!(
        fx.drain().await,
        vec![
            PoolEvent::Degraded(true),
            reconnecting(PEER_FOCUS),
            reconnecting(OTHER_FOCUS),
        ]
    );
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Reconnecting)
    );

    tokio::time::sleep(BACKOFF_BASE * 3 / 2).await;
    fx.drain().await;
    assert_eq!(fx.resolves(PEER_FOCUS), 2, "asked again");
    assert_eq!(fx.resolves(OTHER_FOCUS), 2, "asked again");
    assert_eq!(fx.connects(PEER_FOCUS), 1);
    assert_eq!(fx.connects(OTHER_FOCUS), 1, "the first token reopens it");
    assert_eq!(fx.wanted(OTHER_FOCUS), Some(vec!["id-dave".to_owned()]));
    assert_eq!(
        fx.pool.member_connection("dave"),
        Some(ConnectionState::Connected)
    );
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Reconnecting)
    );

    // The other key's token arrives later: it shares what is open now.
    fx.set_token_available(PEER_FOCUS, true);
    tokio::time::sleep(BACKOFF_MAX * 2).await;
    fx.drain().await;
    assert_eq!(fx.connects(PEER_FOCUS), 1, "not connected again");
    assert_eq!(fx.connects(OTHER_FOCUS), 1);
    assert_eq!(
        fx.wanted(OTHER_FOCUS),
        Some(vec!["id-carol".to_owned(), "id-dave".to_owned()])
    );
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Connected)
    );
}

/// 067 R9, R14: our own token is for a connection a peer's key already has
/// up. That one is closed, and ours connects only once it has closed; its
/// members are carried by ours, and the join does not fail.
#[tokio::test(start_paused = true)]
async fn our_own_connection_replaces_a_peer_s_once_that_one_has_closed() {
    let mut fx = Fixture::new();
    fx.same_connection(PEER_FOCUS, OWN_FOCUS);
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    assert_eq!(fx.connects(PEER_FOCUS), 1);
    fx.sender(PEER_FOCUS)
        .send(track_added("id-carol", MediaStreamKind::Camera))
        .unwrap();
    fx.drain().await;

    let closing = fx.gate(&format!("close {PEER_FOCUS}"));
    let mut events = fx.connect_own();
    events.extend(fx.drain().await);
    assert!(events.contains(&PoolEvent::StreamRemoved {
        member_id: "carol".into(),
        kind: MediaStreamKind::Camera,
    }));
    assert!(
        fx.state.reconnects.lock().unwrap().is_empty(),
        "ours waits for the close"
    );
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Reconnecting),
        "carried by ours from now"
    );

    closing.send(()).unwrap();
    events.extend(fx.drain().await);
    assert_eq!(
        fx.order(),
        [
            format!("resolve {PEER_FOCUS}"),
            format!("connect {PEER_FOCUS}"),
            format!("resolve {OWN_FOCUS}"),
            format!("close {PEER_FOCUS}"),
            format!("connect {OWN_FOCUS}"),
        ]
    );
    assert_eq!(lost(&events), None, "the join does not fail");
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
    assert_eq!(fx.wanted(OWN_FOCUS), Some(vec!["id-carol".to_owned()]));
    assert_eq!(
        fx.pool.member_connection("carol"),
        Some(ConnectionState::Connected)
    );

    fx.sender(OWN_FOCUS)
        .send(track_added("id-carol", MediaStreamKind::Camera))
        .unwrap();
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::StreamAdded {
            member_id: "carol".into(),
            kind: MediaStreamKind::Camera,
        }]
    );
    tokio::time::sleep(Duration::from_secs(120)).await;
    fx.drain().await;
    assert_eq!(fx.connects(PEER_FOCUS), 1, "never connected again");
    assert_eq!(*fx.state.closes.lock().unwrap(), vec![PEER_FOCUS]);
}

/// 067 R14: the peer's connect is still in flight when our token says it is
/// ours. It is closed as it lands, and only then does ours connect, so the
/// peer's join can never land second and evict ours.
#[tokio::test(start_paused = true)]
async fn our_own_connection_waits_for_a_peer_connect_still_in_flight() {
    let mut fx = Fixture::new();
    fx.same_connection(PEER_FOCUS, OWN_FOCUS);
    let connecting = fx.gate(&format!("connect {PEER_FOCUS}"));
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;

    let mut events = fx.connect_own();
    events.extend(fx.drain().await);
    assert!(
        fx.state.reconnects.lock().unwrap().is_empty(),
        "ours waits for the peer's connect to land and close"
    );

    connecting.send(()).unwrap();
    events.extend(fx.drain().await);
    assert_eq!(
        fx.order(),
        [
            format!("resolve {PEER_FOCUS}"),
            format!("resolve {OWN_FOCUS}"),
            format!("connect {PEER_FOCUS}"),
            format!("close {PEER_FOCUS}"),
            format!("connect {OWN_FOCUS}"),
        ]
    );
    assert_eq!(lost(&events), None);
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Connected);
    assert_eq!(fx.wanted(OWN_FOCUS), Some(vec!["id-carol".to_owned()]));
    assert_eq!(fx.connects(PEER_FOCUS), 1);
}

/// 067 R9: ours first. A peer's key that leads to it connects nothing.
#[tokio::test(start_paused = true)]
async fn a_peer_key_that_leads_to_our_own_connection_shares_it() {
    let mut fx = Fixture::new();
    fx.same_connection(PEER_FOCUS, OWN_FOCUS);
    fx.connect_own();
    fx.drain().await;
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    assert_eq!(fx.resolves(PEER_FOCUS), 1);
    assert_eq!(fx.connects(PEER_FOCUS), 0);
    assert_eq!(fx.wanted(OWN_FOCUS), Some(vec!["id-carol".to_owned()]));

    fx.sender(OWN_FOCUS)
        .send(track_added("id-carol", MediaStreamKind::Microphone))
        .unwrap();
    assert_eq!(
        fx.drain().await,
        vec![PoolEvent::StreamAdded {
            member_id: "carol".into(),
            kind: MediaStreamKind::Microphone,
        }]
    );
}

/// 067 R13, R18: the SFU closes our own connection because another one
/// joined under its identity. The call ends at once and nothing is asked
/// for or connected again.
#[tokio::test(start_paused = true)]
async fn our_own_connection_evicted_ends_the_call_at_once() {
    let mut fx = Fixture::new();
    fx.connect_own();
    fx.drain().await;
    let start = tokio::time::Instant::now();
    fx.sender(OWN_FOCUS)
        .send(ConnectionEvent::Closed {
            message: "duplicate identity".into(),
            reason: CloseReason::DuplicateIdentity,
        })
        .unwrap();
    let events = fx.drain().await;
    assert_eq!(lost(&events), Some(OwnConnectionLoss::Refused));
    assert!(
        !events.contains(&PoolEvent::Degraded(true)),
        "ended, not reconnecting"
    );
    assert!(start.elapsed() < Duration::from_secs(1), "at once");
    assert_eq!(fx.pool.own_connection_state(), ConnectionState::Unreachable);

    tokio::time::sleep(Duration::from_secs(120)).await;
    fx.drain().await;
    assert_eq!(fx.resolves(OWN_FOCUS), 1, "no token asked for again");
    assert_eq!(fx.state.reconnects.lock().unwrap().len(), 1);
}

/// 067 R13, R19: the SFU closes a connection we do not publish on because
/// another one joined under its identity. Its members are unreachable, the
/// call goes on, and that connection is not opened again for the rest of
/// the call, for a later joiner either. Any other close is still retried.
#[tokio::test(start_paused = true)]
async fn an_evicted_peer_connection_is_never_reconnected() {
    let mut fx = Fixture::new();
    fx.adopt();
    fx.same_connection(OTHER_FOCUS, PEER_FOCUS);
    fx.same_connection(THIRD_FOCUS, PEER_FOCUS);
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    let snapshot = vec![
        member_on("own", OWN_FOCUS),
        member_on("carol", PEER_FOCUS),
        member_on("dave", OTHER_FOCUS),
    ];
    fx.pool.apply_snapshot(&snapshot);
    fx.drain().await;
    fx.sender(PEER_FOCUS)
        .send(track_added("id-carol", MediaStreamKind::Camera))
        .unwrap();
    fx.drain().await;

    fx.sender(PEER_FOCUS)
        .send(ConnectionEvent::Closed {
            message: "duplicate identity".into(),
            reason: CloseReason::DuplicateIdentity,
        })
        .unwrap();
    let events = fx.drain().await;
    assert_eq!(
        events,
        vec![
            PoolEvent::StreamRemoved {
                member_id: "carol".into(),
                kind: MediaStreamKind::Camera,
            },
            unreachable(OTHER_FOCUS),
            unreachable(PEER_FOCUS),
        ],
        "no reconnecting, and the call goes on"
    );
    for member in ["carol", "dave"] {
        assert_eq!(
            fx.pool.member_connection(member),
            Some(ConnectionState::Unreachable)
        );
    }
    assert_eq!(
        fx.pool.member_connection("own"),
        Some(ConnectionState::Connected)
    );

    tokio::time::sleep(Duration::from_secs(300)).await;
    assert!(fx.drain().await.is_empty());
    assert_eq!(fx.connects(PEER_FOCUS), 1, "never retried");
    assert_eq!(fx.resolves(PEER_FOCUS), 1);
    assert_eq!(fx.resolves(OTHER_FOCUS), 1);
    assert_eq!(fx.connects(OTHER_FOCUS), 0);

    // A later joiner whose key leads there: its token is asked for, and the
    // connection is not opened.
    let mut later = snapshot.clone();
    later.push(member_on("erin", THIRD_FOCUS));
    fx.pool.apply_snapshot(&later);
    let events = fx.drain().await;
    assert_eq!(events, vec![unreachable(THIRD_FOCUS)]);
    assert_eq!(fx.resolves(THIRD_FOCUS), 1);
    assert_eq!(fx.connects(THIRD_FOCUS), 0);
    assert_eq!(
        fx.pool.member_connection("erin"),
        Some(ConnectionState::Unreachable)
    );
    tokio::time::sleep(Duration::from_secs(300)).await;
    fx.drain().await;
    assert_eq!(fx.resolves(THIRD_FOCUS), 1, "nor asked for again");
}

/// 067 R13, R18: our own token leading to a connection the SFU evicted is
/// not connected either, and it is the one we would publish on.
#[tokio::test(start_paused = true)]
async fn our_own_focus_leading_to_an_evicted_connection_ends_the_call() {
    let mut fx = Fixture::new();
    fx.same_connection(PEER_FOCUS, OWN_FOCUS);
    fx.pool
        .apply_snapshot(&[member_on("own", OWN_FOCUS), member_on("carol", PEER_FOCUS)]);
    fx.drain().await;
    fx.sender(PEER_FOCUS)
        .send(ConnectionEvent::Closed {
            message: "duplicate identity".into(),
            reason: CloseReason::DuplicateIdentity,
        })
        .unwrap();
    fx.drain().await;

    let mut events = fx.connect_own();
    events.extend(fx.drain().await);
    assert_eq!(lost(&events), Some(OwnConnectionLoss::Refused));
    assert!(fx.state.reconnects.lock().unwrap().is_empty());
}
