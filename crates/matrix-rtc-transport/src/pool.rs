// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The connection pool: a session's media over N transport connections, keyed
//! by `member_id`.
//!
//! # Connections (MSC4195 multi-SFU)
//!
//! Every member publishes media on the focus they announced in their
//! membership's `transports`; subscribing to them means connecting to *their*
//! focus. The pool groups members by [`MediaTransport::connection_key`], which
//! is one token request, and keeps at most one connection per key:
//!
//! - a key appearing in the snapshot gets a handle
//!   ([`MediaTransport::prepare`]) whose token is obtained
//!   ([`TransportConnection::resolve`]) and then connected with, retried with
//!   exponential backoff while members still need it;
//! - a key whose token is for a connection another key already holds opens
//!   nothing and shares that one (see below);
//! - a connection nobody's key leads to any more is closed after a short
//!   idle grace (so membership flaps don't churn connections);
//! - a peer-focus connection dying tears down its members' streams and
//!   reconnects — only the *own* focus (the one we publish on, adopted via
//!   [`MediaPool::adopt_own_connection`]) ending is reported as lost, once
//!   its reconnect budget is spent;
//! - with [`PoolConfig::sfu_fallback`], our own focus down for
//!   [`FALLBACK_GRACE`] while a peer's connection is up moves our media onto
//!   the busiest peer focus instead (034 R25).
//!
//! # One connection per SFU room and identity (spec 067)
//!
//! Two keys can lead to the same SFU room under the same identity (two JWT
//! services in front of one SFU), and a second connection there makes the SFU
//! close the first. Only the token says so, so every connect, first or
//! retry, ours or a peer's, passes one check between the token and the
//! connect (`admit_peer`, `admit_own`), against
//! what every other entry holds ([`ResolvedConnection`]):
//!
//! - nobody holds it: the entry holds it from now and connects;
//! - another entry holds it: this one is `Shared` onto that one
//!   and connects nothing; its members are received on the holder's
//!   connection and read its state;
//! - our own token is for what a peer's entry holds: that connection is
//!   closed, and only once it has closed is ours connected (R9, R14);
//! - the SFU closed it for a duplicate identity before: it is not connected
//!   again for the rest of the call (R13).
//!
//! A shared connection we do not publish on that is lost is reopened by
//! whichever of its keys obtains a token first (R23).
//!
//! # Identity mapping
//!
//! Transports know participants by their own identities (LiveKit: the MSC4195
//! pseudonymous identity), and the pool reverse-maps those to `member_id`s
//! using [`MediaTransport::remote_identity`]. Transport participants that map
//! to no membership never surface as members (and their media could not be
//! decrypted anyway — keys are distributed per membership). Media and keys
//! that arrive *before* their membership (SFU connects are often faster than
//! sticky event propagation) are buffered and flushed when the membership
//! lands.
//!
//! # Driving it
//!
//! The pool is a state machine, not a task: its owner (an application's actor,
//! the call SDK's engine for calls) feeds it membership snapshots and the
//! [`PoolMessage`]s from the inbox [`MediaPool::new`] returns, and applies the
//! [`PoolEvent`]s each call hands back. Owning the ordering is what lets that
//! actor keep its own state (a roster) consistent with the media, which a pool
//! running beside it could not. Connects and timers run on
//! [`matrix_rtc_core::executor`] and report back through the inbox.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrix_rtc_core::executor as rt;
use matrix_rtc_core::{JoinedMembership, LiveKitAuthFlow, RtcIdentity, RtcTransport};
use tokio::sync::mpsc;

use crate::{
    CloseReason, ConnectionContext, ConnectionEvent, ConnectionState, FrameEncryptionState,
    MediaConstraints, MediaStreamKind, MediaTransport, RemoteTrackHandle, ResolvedConnection,
    TransportConnection, TransportError,
};

/// How long a connection with no remaining members is kept before closing,
/// so a membership flap (sticky expiry glitch, quick rejoin) doesn't tear a
/// connection down just to rebuild it.
pub const IDLE_GRACE: Duration = Duration::from_secs(10);

/// First-retry delay after a failed connect; doubles per attempt.
const BACKOFF_BASE: Duration = Duration::from_secs(1);
/// Retry delay ceiling.
const BACKOFF_MAX: Duration = Duration::from_secs(30);

/// How long our own focus may stay unreachable, from the loss or the first
/// connect request, before the call ends (034 R24).
pub const OWN_RECONNECT_BUDGET: Duration = Duration::from_secs(60);

/// Our own focus's reconnect backoff ceiling: lower than a peer focus's, so
/// an SFU back late in the budget is tried before it runs out (034 R24).
const OWN_BACKOFF_MAX: Duration = Duration::from_secs(10);

/// How long the attempt made at the budget's end may take before our own
/// focus is given up regardless (034 R24).
const OWN_FINAL_ATTEMPT_GRACE: Duration = Duration::from_secs(10);

/// How long our own focus is down before our media may move to a peer's
/// focus, when the host allows it (034 R25). A first value: the core logs
/// each loss's time to recovery so real outages can tune it.
pub const FALLBACK_GRACE: Duration = Duration::from_secs(10);

/// Constraint changes are coalesced for this long before being applied —
/// scroll-driven visibility churn is the hot path, and only the final state
/// matters to the transport.
pub const CONSTRAINTS_DEBOUNCE: Duration = Duration::from_millis(150);

fn backoff_delay(attempt: u32) -> Duration {
    BACKOFF_BASE
        .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)))
        .min(BACKOFF_MAX)
}

/// Subscribed remote tracks, keyed by member and stream kind. Shared between
/// the pool (writes) and [`RemoteTracks`] (reads).
type TrackMap = Arc<Mutex<HashMap<(String, MediaStreamKind), PooledTrack>>>;

/// A subscribed track and the connection it came over. A member moving
/// focus (034 R25) is added on the new connection before the old one
/// removes them, and that late removal must not take the new track.
#[derive(Clone)]
struct PooledTrack {
    connection_key: String,
    /// The transport identity that published it: a member may be present
    /// under two (spec 049 R4), and only that one's removal removes it.
    identity: String,
    track: Arc<dyn RemoteTrackHandle>,
    /// Kept with the track because the transport reports a mute once, which
    /// may be while no membership maps to `identity`.
    muted: bool,
}

/// Tracks whose transport identity has no membership yet, buffered per
/// identity until the membership lands.
type PendingTracks = HashMap<String, Vec<(MediaStreamKind, PooledTrack)>>;

/// What connecting a peer's handle resolves to, as carried in the inbox: the
/// handle, now connected, and its events.
type ConnectOutcome = Result<
    (
        Box<dyn TransportConnection>,
        mpsc::UnboundedReceiver<ConnectionEvent>,
    ),
    TransportError,
>;

/// Static configuration of a [`MediaPool`].
pub struct PoolConfig {
    /// Transport backends, in descending order of preference.
    pub transports: Vec<Arc<dyn MediaTransport>>,
    /// Session-scoped context passed to [`MediaTransport::prepare`].
    pub ctx: ConnectionContext,
    /// Connection key of the focus we publish on. The pool never opens this
    /// one itself — the owner establishes it (so a join can fail fast) and
    /// hands it over via [`MediaPool::adopt_own_connection`].
    pub own_connection_key: Option<String>,
    /// [`OWN_RECONNECT_BUDGET`] unless a host configured another.
    pub own_reconnect_budget: Duration,
    /// Whether our media may move to a peer's focus while ours is down
    /// (034 R25). Off unless the host turns it on: the peer's SFU must accept
    /// a token for an account of another homeserver.
    pub sfu_fallback: bool,
}

/// Why our own focus was given up (034 R24, contract C10).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnConnectionLoss {
    /// Lost, and not back within the budget.
    Budget,
    /// The SFU or the token service refused us.
    Refused,
    /// Never established within the budget from the connect request.
    NeverConnected,
    /// Our homeserver lacks MSC4195's `get_token`, so no SFU can be
    /// connected at all (spec 038 R44).
    TokenEndpointUnsupported,
}

/// What the pool reports, keyed by `member_id`.
#[derive(Clone, Debug, PartialEq)]
pub enum PoolEvent {
    /// A member's stream is subscribed; its handle is in [`RemoteTracks`].
    StreamAdded {
        member_id: String,
        kind: MediaStreamKind,
    },
    /// A member's stream went away (unpublished, or its connection died).
    StreamRemoved {
        member_id: String,
        kind: MediaStreamKind,
    },
    /// The sender muted or unmuted one of their streams.
    StreamMuted {
        member_id: String,
        kind: MediaStreamKind,
        muted: bool,
    },
    /// Who is speaking now, as the transport reports it. Only members are
    /// listed: a level nothing maps to a membership is not actionable.
    ActiveSpeakers { speakers: Vec<ActiveSpeaker> },
    /// The frame cryptor's verdict on a member's media changed.
    EncryptionStateChanged {
        member_id: String,
        state: FrameEncryptionState,
    },
    /// A member published a track declared unencrypted, which the transport
    /// refused (see [`ConnectionEvent::TrackNotEncrypted`]). Reported once
    /// they map, for as long as they stay on the SFU.
    SentInClear { member_id: String },
    /// A media key for a member was imported (reported through
    /// [`MediaPool::key_imported`], released once the membership is known),
    /// with the transport identity it was installed under.
    KeyImported {
        member_id: String,
        identity: String,
        key_index: u8,
    },
    /// A transport participant joined that maps to no membership.
    UnknownParticipant { identity: String },
    /// A connection's state moved (034 R28): its members', or our own
    /// media's for the own focus. Read a member's through
    /// [`MediaPool::member_connection`].
    ConnectionState {
        connection_key: String,
        state: ConnectionState,
    },
    /// Whether any connection is impaired (reconnecting or failing to
    /// connect). Reported on transitions only.
    Degraded(bool),
    /// The own-focus connection is gone for good; nothing we publish reaches
    /// anyone. Only after the reconnect budget, or a refusal (034 R24).
    OwnConnectionLost {
        reason: OwnConnectionLoss,
        message: String,
    },
    /// Our media moved to a peer's focus while ours was down (034 R25): our
    /// membership must name `transport` from now on, under the same member
    /// id. Followed by that connection's [`PoolEvent::ConnectionState`].
    OwnFocusMoved {
        connection_key: String,
        transport: RtcTransport,
    },
}

/// One speaking member and how loud they are.
#[derive(Clone, Debug, PartialEq)]
pub struct ActiveSpeaker {
    pub member_id: String,
    /// `0.0` (silent) to `1.0` (loudest).
    pub level: f32,
}

/// A connect result, connection event or timer for the pool, from the inbox
/// [`MediaPool::new`] returns. Opaque: hand it to [`MediaPool::handle`].
pub struct PoolMessage(Message);

enum Message {
    /// An event from a pooled connection. `generation` guards against events
    /// of a replaced connection being applied to its successor.
    Connection {
        connection_key: String,
        generation: u64,
        event: ConnectionEvent,
    },
    /// A pooled connection's event stream ended.
    ConnectionEnded {
        connection_key: String,
        generation: u64,
    },
    /// A peer handle's token was obtained, or not: nothing is connected yet.
    Resolved {
        connection_key: String,
        attempt: u32,
        connection: Box<dyn TransportConnection>,
        result: Result<ResolvedConnection, TransportError>,
    },
    /// A peer handle's connect, made after the check, resolved.
    ConnectFinished {
        connection_key: String,
        attempt: u32,
        result: ConnectOutcome,
    },
    /// A backoff timer elapsed; try connecting again.
    RetryConnect {
        connection_key: String,
        attempt: u32,
    },
    /// An idle grace timer elapsed; close the connection if still unneeded.
    CloseIfIdle {
        connection_key: String,
        idle_generation: u64,
    },
    /// A constraints debounce timer elapsed; apply if still current.
    ApplyConstraints {
        member_id: String,
        kind: MediaStreamKind,
        generation: u64,
    },
    /// Our own handle's token for an attempt was obtained, or not.
    OwnResolved {
        attempt: u32,
        result: Result<ResolvedConnection, TransportError>,
    },
    /// The peer connection our own token displaced has closed (067 R14).
    DisplacedSettled { epoch: u64 },
    /// An own-focus (re)connect attempt resolved.
    OwnConnectFinished {
        attempt: u32,
        result: Result<mpsc::UnboundedReceiver<ConnectionEvent>, TransportError>,
    },
    /// An own-focus backoff timer elapsed.
    OwnRetry { attempt: u32 },
    /// The reconnect budget of the loss numbered `epoch` ran out.
    OwnBudget { epoch: u64 },
    /// The attempt made at the end of the loss numbered `epoch`'s budget did
    /// not answer in time.
    OwnFinalAttemptExpired { epoch: u64 },
    /// The loss numbered `epoch` has lasted [`FALLBACK_GRACE`].
    OwnFallback { epoch: u64 },
}

/// Our own focus while it is being recovered (034 R24): the handle every
/// connect goes through, and how long it has been down.
struct OwnRecovery {
    connection: Arc<dyn TransportConnection>,
    /// Since when our media has not been carried; `None` while it is.
    lost_since: Option<rt::Instant>,
    /// Bumped on every loss and recovery, so a budget timer of an earlier
    /// loss is stale.
    epoch: u64,
    /// A fresh token was asked for during this loss: a second rejection is
    /// a refusal.
    token_refetched: bool,
    /// Ask for a fresh token on the next attempt.
    refetch_next: bool,
    /// The connection has been up at least once.
    ever_up: bool,
    /// The budget ran out: the attempt in flight, or the one made then, is
    /// the last.
    budget_spent: bool,
}

/// Read access to the subscribed remote tracks, from outside the owner's
/// actor. Cheap to clone.
#[derive(Clone)]
pub struct RemoteTracks(TrackMap);

impl RemoteTracks {
    /// The handle for a member's subscribed stream; `None` while no such
    /// stream is up (see [`PoolEvent::StreamAdded`]).
    pub fn get(
        &self,
        member_id: &str,
        kind: MediaStreamKind,
    ) -> Option<Arc<dyn RemoteTrackHandle>> {
        self.0
            .lock()
            .expect("track map mutex poisoned")
            .get(&(member_id.to_owned(), kind))
            .map(|pooled| pooled.track.clone())
    }

    /// [`RemoteTracks::get`] for many streams under one lock, in order.
    pub fn get_many(
        &self,
        streams: &[(String, MediaStreamKind)],
    ) -> Vec<Option<Arc<dyn RemoteTrackHandle>>> {
        let map = self.0.lock().expect("track map mutex poisoned");
        streams
            .iter()
            .map(|key| map.get(key).map(|pooled| pooled.track.clone()))
            .collect()
    }
}

/// A pooled connection to one focus.
struct ManagedConnection {
    /// Backend that opened (and re-opens) this connection. `None` for the
    /// adopted own-focus connection, which the pool never re-opens.
    backend: Option<Arc<dyn MediaTransport>>,
    /// Members whose media lives on this focus, per the latest snapshot.
    members: HashSet<String>,
    /// Whether this is the focus we publish on.
    is_own: bool,
    state: ConnState,
    /// Bumped every time a live connection is installed; events carrying an
    /// older generation belong to a replaced connection and are dropped.
    generation: u64,
    /// Bumped whenever the member set changes; invalidates pending idle-close
    /// timers.
    idle_generation: u64,
    /// The connection this entry holds (067): what the token it last passed
    /// the check with is for. Held from that check, through connecting, up
    /// and the retries of a failed connect, until the connection is lost,
    /// displaced or evicted, or its token cannot be obtained. No two entries
    /// hold the same one (R1).
    resolved: Option<ResolvedConnection>,
}

enum ConnState {
    /// The token is being obtained; nothing is connected with it yet.
    Resolving {
        attempt: u32,
    },
    Connecting {
        attempt: u32,
    },
    Up {
        // Arc, not Box: publish/apply-constraints calls run in spawned tasks
        // that need shared ownership while the entry stays in the pool.
        connection: Arc<dyn TransportConnection>,
    },
    Backoff {
        attempt: u32,
    },
    /// Its token is for the connection the entry `on` holds: nothing is
    /// connected for this key, and its members are received there (067 R7).
    /// The holder is never itself shared.
    Shared {
        on: String,
    },
    /// The SFU closed the connection this key leads to because another one
    /// joined under its identity: not connected again (067 R13).
    Evicted,
}

/// Our own connect waiting for the peer connection it displaced to close
/// (067 R14).
struct Displacement {
    /// Stale [`Message::DisplacedSettled`]s carry an older one.
    epoch: u64,
    /// The own attempt that connects once the close is done.
    own_attempt: u32,
    /// The displaced entry's connect still in flight, by key and attempt: it
    /// is closed when it lands, and only then is the displacement settled.
    in_flight: Option<(String, u32)>,
}

/// One session's media connections and the identity mapping over them.
pub struct MediaPool {
    transports: Vec<Arc<dyn MediaTransport>>,
    ctx: ConnectionContext,
    own_connection_key: Option<String>,
    /// Handed to connection forwarders and timers so everything funnels into
    /// the owner's inbox.
    messages_tx: mpsc::UnboundedSender<PoolMessage>,
    tracks: TrackMap,
    /// The latest membership snapshot, kept for pool reconciliation.
    members_snapshot: Vec<JoinedMembership>,
    /// Every `member_id` of the latest snapshot, mapped or not.
    known_members: HashSet<String>,
    /// SFU URLs already reported as reached through both token flows.
    split_flow_sfus: HashSet<String>,
    /// Transport identity → `member_id`: one entry per candidate identity,
    /// so a member that may hold either of two maps from both (spec 049).
    identity_map: HashMap<String, String>,
    /// `member_id` → its identity (the reverse of `identity_map`), for
    /// pushing constraints at a member's connection.
    member_identities: HashMap<String, RtcIdentity>,
    /// Latest constraints per stream, with a generation counter that
    /// invalidates superseded debounce timers.
    constraints: HashMap<(String, MediaStreamKind), (MediaConstraints, u64)>,
    /// Whether remote video is received at all (055): `false` pauses every
    /// video stream over its own constraints, on every connection.
    receive_video: bool,
    /// Media that arrived before its membership, flushed when it lands.
    pending_tracks: PendingTracks,
    /// Transport identities that published a track declared unencrypted,
    /// until they leave the SFU; reported again whenever they map.
    sent_in_clear: HashSet<String>,
    /// Imported key indices awaiting their membership, in arrival order.
    ///
    /// A `Vec`, not a single index: at join a member can be handed more than one
    /// index before their sticky membership lands (their first key plus a
    /// rotation, say), and keeping only the latest silently dropped the others —
    /// so the host saw one key import where the core had imported several, and
    /// could not tell which index the transport actually held.
    pending_keys: HashMap<String, Vec<u8>>,
    pool: HashMap<String, ManagedConnection>,
    connection_generation: u64,
    /// Connections currently impaired (reconnecting or failing to connect);
    /// media is reported degraded while this is non-empty.
    degraded_keys: HashSet<String>,
    /// Transport identities present on a connection that map to no
    /// membership, with the connection they are on (034 R16).
    unmapped: HashMap<String, String>,
    /// The own-focus connection was given up.
    own_lost: bool,
    /// Our own focus's handle and recovery, once adopted or requested.
    own: Option<OwnRecovery>,
    /// [`Self::close`] was called.
    closed: bool,
    own_reconnect_budget: Duration,
    /// [`PoolConfig::sfu_fallback`]; turned off for good when the transport
    /// cannot move a handle.
    sfu_fallback: bool,
    /// What the owner last said about signalling: a fallback must be able
    /// to republish our membership (034 R25).
    signalling_reachable: bool,
    /// The peer focus our media moves to once its connection is up, while
    /// our own is still down past the grace.
    fallback_target: Option<String>,
    /// Connections the SFU closed for a duplicate identity: never connected
    /// again while the pool lives (067 R13).
    evicted: HashSet<ResolvedConnection>,
    /// The displacement our own connect is waiting on, if any.
    displacing: Option<Displacement>,
    displacement_epoch: u64,
    /// Events produced by the call in progress, handed back when it returns.
    out: Vec<PoolEvent>,
}

impl MediaPool {
    /// A pool with no members and no connections, and the inbox its owner
    /// must drain into [`MediaPool::handle`].
    pub fn new(config: PoolConfig) -> (MediaPool, mpsc::UnboundedReceiver<PoolMessage>) {
        let (messages_tx, messages_rx) = mpsc::unbounded_channel();
        // On wasm32 the map is `!Send` (track handles hold JS values), but it
        // is still shared — pool and readers — so `Arc` stays, uncontended.
        #[cfg_attr(target_arch = "wasm32", expect(clippy::arc_with_non_send_sync))]
        let tracks: TrackMap = Arc::new(Mutex::new(HashMap::new()));
        let pool = MediaPool {
            transports: config.transports,
            ctx: config.ctx,
            own_connection_key: config.own_connection_key,
            messages_tx,
            tracks,
            members_snapshot: Vec::new(),
            known_members: HashSet::new(),
            split_flow_sfus: HashSet::new(),
            identity_map: HashMap::new(),
            member_identities: HashMap::new(),
            constraints: HashMap::new(),
            receive_video: true,
            pending_tracks: HashMap::new(),
            sent_in_clear: HashSet::new(),
            pending_keys: HashMap::new(),
            pool: HashMap::new(),
            connection_generation: 0,
            degraded_keys: HashSet::new(),
            unmapped: HashMap::new(),
            own_lost: false,
            own: None,
            closed: false,
            own_reconnect_budget: config.own_reconnect_budget,
            sfu_fallback: config.sfu_fallback,
            signalling_reachable: true,
            fallback_target: None,
            evicted: HashSet::new(),
            displacing: None,
            displacement_epoch: 0,
            out: Vec::new(),
        };
        (pool, messages_rx)
    }

    /// Read access to the subscribed tracks, for use outside the owner.
    pub fn remote_tracks(&self) -> RemoteTracks {
        RemoteTracks(self.tracks.clone())
    }

    /// Whether any backend can serve one of the member's advertised
    /// transports — i.e. whether their media can reach us at all.
    pub fn is_reachable(&self, member: &JoinedMembership) -> bool {
        select_transport(&self.transports, member).is_some()
    }

    /// The state of the connection carrying `member_id`'s media, per the
    /// latest snapshot (034 R28); `None` for someone not in it.
    pub fn member_connection(&self, member_id: &str) -> Option<ConnectionState> {
        let member = self
            .members_snapshot
            .iter()
            .find(|member| member.member_id == member_id)?;
        let Some((_, key)) = select_transport(&self.transports, member) else {
            return Some(ConnectionState::Unreachable);
        };
        // The connection their key shares is the one that carries them (067
        // R8); one the SFU evicted is not coming back (R19).
        Some(match self.pool.get(&key).map(|entry| &entry.state) {
            Some(ConnState::Evicted) => ConnectionState::Unreachable,
            _ if self.degraded_keys.contains(self.carrier(&key)) => ConnectionState::Reconnecting,
            _ => ConnectionState::Connected,
        })
    }

    /// The key of the entry whose connection carries `key`'s members: the
    /// one it is shared onto, else itself (067 R7).
    fn carrier<'a>(&'a self, key: &'a str) -> &'a str {
        match self.pool.get(key).map(|entry| &entry.state) {
            Some(ConnState::Shared { on }) => on,
            _ => key,
        }
    }

    /// Everyone whose media the connection of `key` carries: its own members
    /// and those of every entry shared onto it (067 R7, R10).
    fn carried_members(&self, key: &str) -> HashSet<String> {
        let mut members = self
            .pool
            .get(key)
            .map(|entry| entry.members.clone())
            .unwrap_or_default();
        for entry in self.pool.values() {
            if matches!(&entry.state, ConnState::Shared { on } if on == key) {
                members.extend(entry.members.iter().cloned());
            }
        }
        members
    }

    /// The keys of the entries shared onto `key`, sorted.
    fn shared_onto(&self, key: &str) -> Vec<String> {
        let mut keys: Vec<String> = self
            .pool
            .iter()
            .filter(|(_, entry)| matches!(&entry.state, ConnState::Shared { on } if on == key))
            .map(|(shared, _)| shared.clone())
            .collect();
        keys.sort();
        keys
    }

    /// The key of the entry holding `resolved`, if one does (067 R3): connecting,
    /// up or between the retries of a failed connect.
    fn holder(&self, resolved: &ResolvedConnection) -> Option<String> {
        self.pool
            .iter()
            .find(|(_, entry)| entry.resolved.as_ref() == Some(resolved))
            .map(|(key, _)| key.clone())
    }

    /// The state of our own media's connection (034 R23): `Connected` with no
    /// own focus to publish on, `Connecting` until it is first up,
    /// `Reconnecting` while it recovers, `Unreachable` once it is lost.
    pub fn own_connection_state(&self) -> ConnectionState {
        let Some(key) = &self.own_connection_key else {
            return ConnectionState::Connected;
        };
        if self.own_lost {
            return ConnectionState::Unreachable;
        }
        if !self.own.as_ref().is_some_and(|own| own.ever_up) {
            return ConnectionState::Connecting;
        }
        let up = self
            .pool
            .get(key)
            .is_some_and(|entry| matches!(entry.state, ConnState::Up { .. }));
        if !up || self.degraded_keys.contains(key) {
            ConnectionState::Reconnecting
        } else {
            ConnectionState::Connected
        }
    }

    /// Transport identities present that map to no membership, sorted
    /// (034 R16): a participant whose membership we have not seen.
    pub fn unmappable(&self) -> Vec<String> {
        self.unmapped
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// The own-focus connection, while it is up.
    pub fn own_connection(&self) -> Option<Arc<dyn TransportConnection>> {
        self.pool
            .values()
            .find(|entry| entry.is_own)
            .and_then(|entry| match &entry.state {
                ConnState::Up { connection } => Some(connection.clone()),
                _ => None,
            })
    }

    /// Apply the latest membership snapshot: map the members that joined
    /// (releasing their buffered media and keys), forget the ones that left,
    /// and open or idle connections to match.
    pub fn apply_snapshot(&mut self, snapshot: &[JoinedMembership]) -> Vec<PoolEvent> {
        let current: HashSet<String> = snapshot
            .iter()
            .map(|member| member.member_id.clone())
            .collect();
        // Departures first, so a member_id rejoining in the same snapshot
        // (new membership, same key space) starts clean.
        let departed: Vec<String> = self.known_members.difference(&current).cloned().collect();
        for member_id in departed {
            self.forget_member(&member_id);
        }
        for member in snapshot {
            if self.known_members.insert(member.member_id.clone()) {
                self.map_member(member);
            }
        }
        self.members_snapshot = snapshot.to_vec();
        self.reconcile_pool();
        std::mem::take(&mut self.out)
    }

    /// Take ownership of the owner-established own-focus connection: its
    /// events are consumed here from now on. Closing it stays with the owner,
    /// so a clean leave can report the close result.
    ///
    /// `resolved` is what the token it was connected with is for (067 R2): the
    /// entry holds it, so no peer key leading to the same connection opens a
    /// second one (R1). A peer entry already holding it gives way to ours
    /// (R9); had it connected first, the SFU has closed it already.
    pub fn adopt_own_connection(
        &mut self,
        connection: Box<dyn TransportConnection>,
        events: mpsc::UnboundedReceiver<ConnectionEvent>,
        resolved: ResolvedConnection,
    ) -> Vec<PoolEvent> {
        let key = connection.connection_key().to_owned();
        let displaced = self.holder(&resolved).filter(|holder| *holder != key);
        self.connection_generation += 1;
        let generation = self.connection_generation;
        let members = self.members_on_key(&key);
        let connection: Arc<dyn TransportConnection> = Arc::from(connection);
        self.own = Some(OwnRecovery {
            connection: connection.clone(),
            lost_since: None,
            epoch: 0,
            token_refetched: false,
            refetch_next: false,
            ever_up: true,
            budget_spent: false,
        });
        self.pool.insert(
            key.clone(),
            ManagedConnection {
                backend: None,
                members,
                is_own: true,
                state: ConnState::Up { connection },
                generation,
                idle_generation: 0,
                resolved: Some(resolved),
            },
        );
        self.push_wanted(&key);
        if let Some(peer) = displaced {
            self.displace(&peer, &key, 0);
        }
        self.spawn_forwarder(key, generation, events);
        std::mem::take(&mut self.out)
    }

    /// Take the own-focus handle before it is connected, and connect it
    /// (034 R24): the first connect runs under the reconnect budget from now,
    /// as a connection lost at the moment of the request, so a join never
    /// waits for the SFU.
    pub fn connect_own(&mut self, connection: Box<dyn TransportConnection>) -> Vec<PoolEvent> {
        let key = connection.connection_key().to_owned();
        let members = self.members_on_key(&key);
        self.own = Some(OwnRecovery {
            connection: Arc::from(connection),
            lost_since: None,
            epoch: 0,
            token_refetched: false,
            refetch_next: false,
            ever_up: false,
            budget_spent: false,
        });
        self.pool.insert(
            key.clone(),
            ManagedConnection {
                backend: None,
                members,
                is_own: true,
                state: ConnState::Resolving { attempt: 0 },
                generation: 0,
                idle_generation: 0,
                resolved: None,
            },
        );
        self.push_wanted(&key);
        self.start_own_loss();
        self.spawn_own_attempt(0);
        std::mem::take(&mut self.out)
    }

    /// The own-focus handle, connected or being reconnected: what our
    /// publications go through. `None` before it is adopted and once given up.
    pub fn own_handle(&self) -> Option<Arc<dyn TransportConnection>> {
        self.own.as_ref().map(|own| own.connection.clone())
    }

    /// A media decryption key for a transport `identity` was imported.
    /// Reported against its member at once, or once their membership lands
    /// (to-device keys regularly beat sticky memberships).
    pub fn key_imported(&mut self, identity: String, key_index: u8) -> Vec<PoolEvent> {
        match self.identity_map.get(&identity) {
            Some(member_id) => vec![PoolEvent::KeyImported {
                member_id: member_id.clone(),
                identity,
                key_index,
            }],
            None => {
                let pending = self.pending_keys.entry(identity).or_default();
                if !pending.contains(&key_index) {
                    pending.push(key_index);
                }
                Vec::new()
            }
        }
    }

    /// Set the subscription constraints for one stream of one member.
    ///
    /// Applied after a short debounce (rapid changes coalesce, e.g. while
    /// scrolling a participant grid) and re-applied whenever the stream
    /// (re)appears or its connection resumes. They die with the membership.
    pub fn set_constraints(
        &mut self,
        member_id: String,
        kind: MediaStreamKind,
        constraints: MediaConstraints,
    ) {
        let entry = self
            .constraints
            .entry((member_id.clone(), kind))
            .or_insert((constraints, 0));
        entry.0 = constraints;
        entry.1 += 1;
        let generation = entry.1;
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            rt::sleep(CONSTRAINTS_DEBOUNCE).await;
            let _ = messages.send(PoolMessage(Message::ApplyConstraints {
                member_id,
                kind,
                generation,
            }));
        });
    }

    /// Whether remote video is received (055). `false` pauses every remote
    /// camera and screen share, current and future, on every connection,
    /// whatever their own constraints say, and keeps connections from
    /// subscribing video published from now on; audio is untouched. Applied
    /// at once, without the constraints debounce. `true` restores each
    /// stream's own constraints. Held for the life of the pool.
    pub fn set_receive_video(&mut self, receive: bool) {
        if self.receive_video == receive {
            return;
        }
        self.receive_video = receive;
        let keys: Vec<String> = self.pool.keys().cloned().collect();
        for key in &keys {
            if let Some(connection) = self.connection_to_tell(key) {
                connection.set_receive_video(receive);
            }
        }
        let video: Vec<(String, MediaStreamKind)> = self
            .constraints
            .keys()
            .filter(|(_, kind)| kind.is_video())
            .cloned()
            .collect();
        for (member_id, kind) in video {
            self.apply_constraints_now(&member_id, kind);
        }
    }

    /// Whether signalling reaches the homeserver: a fallback is only taken
    /// while it does, since it must republish our membership (034 R25).
    pub fn set_signalling_reachable(&mut self, reachable: bool) -> Vec<PoolEvent> {
        self.signalling_reachable = reachable;
        if reachable {
            self.try_fallback();
        }
        std::mem::take(&mut self.out)
    }

    /// Close every peer-focus connection and forget them all. The adopted
    /// own-focus connection is never closed here (its owner closes it; at
    /// this point it is usually already gone).
    pub fn close(&mut self) {
        // Our own focus's recovery stops: its budget no longer runs, and a
        // connect still in flight is closed when it lands.
        self.closed = true;
        if let Some(own) = self.own.as_mut() {
            own.epoch += 1;
            own.lost_since = None;
        }
        self.displacing = None;
        for (_, entry) in self.pool.drain() {
            if let ConnState::Up { connection } = entry.state
                && !entry.is_own
            {
                rt::spawn(async move {
                    if let Err(error) = connection.close().await {
                        log::debug!("closing connection on shutdown failed: {error}");
                    }
                });
            }
        }
    }

    /// Process one message from the inbox.
    pub fn handle(&mut self, PoolMessage(message): PoolMessage) -> Vec<PoolEvent> {
        match message {
            Message::Connection {
                connection_key,
                generation,
                event,
            } => {
                let current = self.pool.get(&connection_key).map(|entry| entry.generation);
                if current == Some(generation) {
                    self.handle_connection_event(&connection_key, event);
                } else {
                    log::trace!("dropping event of replaced connection {connection_key}");
                }
            }
            Message::ConnectionEnded {
                connection_key,
                generation,
            } => {
                self.connection_down(
                    &connection_key,
                    generation,
                    "connection event stream ended",
                    CloseReason::Other,
                );
            }
            Message::Resolved {
                connection_key,
                attempt,
                connection,
                result,
            } => self.peer_resolved(&connection_key, attempt, connection, result),
            Message::ConnectFinished {
                connection_key,
                attempt,
                result,
            } => self.connect_finished(&connection_key, attempt, result),
            Message::OwnResolved { attempt, result } => self.own_resolved(attempt, result),
            Message::DisplacedSettled { epoch } => self.displaced_settled(epoch),
            Message::RetryConnect {
                connection_key,
                attempt,
            } => self.retry_connect(&connection_key, attempt),
            Message::CloseIfIdle {
                connection_key,
                idle_generation,
            } => self.close_if_idle(&connection_key, idle_generation),
            Message::ApplyConstraints {
                member_id,
                kind,
                generation,
            } => {
                // Only the newest timer applies; older ones were superseded.
                if self
                    .constraints
                    .get(&(member_id.clone(), kind))
                    .is_some_and(|(_, current)| *current == generation)
                {
                    self.apply_constraints_now(&member_id, kind);
                }
            }
            Message::OwnConnectFinished { attempt, result } => {
                self.own_connect_finished(attempt, result);
            }
            Message::OwnRetry { attempt } => self.own_retry(attempt),
            Message::OwnBudget { epoch } => self.own_budget(epoch),
            Message::OwnFinalAttemptExpired { epoch } => {
                if self.own.as_ref().is_some_and(|own| {
                    own.epoch == epoch && own.budget_spent && own.lost_since.is_some()
                }) {
                    self.give_up_own_budget();
                }
            }
            Message::OwnFallback { epoch } => {
                if self.own.as_ref().is_some_and(|own| own.epoch == epoch) {
                    self.try_fallback();
                }
            }
        }
        std::mem::take(&mut self.out)
    }

    // ---- members ------------------------------------------------------

    fn map_member(&mut self, member: &JoinedMembership) {
        let identity = self
            .transports
            .iter()
            .find_map(|backend| backend.remote_identity(member));
        let Some(rtc_identity) = identity else {
            // Their media arrives under an identity nothing maps back, so it
            // will be buffered forever rather than surfacing as their stream.
            log::warn!(
                "member {} ({}) has no transport identity; their media cannot be attributed",
                member.member_id,
                member.sender,
            );
            return;
        };
        log::debug!(
            "member {} ({}, origin {:?}) maps to transport identity {rtc_identity:?}",
            member.member_id,
            member.sender,
            member.origin,
        );
        self.member_identities
            .insert(member.member_id.clone(), rtc_identity.clone());
        // Every candidate maps to the member, so whichever one appears on the
        // SFU, or both at once, is theirs (spec 049 R3, R4).
        for identity in rtc_identity.candidates() {
            self.map_identity(member, identity);
        }
    }

    /// Map one concrete transport `identity` to `member`, flushing what
    /// arrived under it before the membership.
    fn map_identity(&mut self, member: &JoinedMembership, identity: &str) {
        let identity = identity.to_owned();
        self.unmapped.remove(&identity);
        self.identity_map
            .insert(identity.clone(), member.member_id.clone());

        // Media and keys that arrived before this membership.
        if let Some(pending) = self.pending_tracks.remove(&identity) {
            log::debug!(
                "flushing {} buffered track(s) onto member {}",
                pending.len(),
                member.member_id,
            );
            for (kind, pooled) in pending {
                self.add_track(&member.member_id, kind, pooled);
            }
        }
        if self.sent_in_clear.contains(&identity) {
            self.out.push(PoolEvent::SentInClear {
                member_id: member.member_id.clone(),
            });
        }
        for key_index in self.pending_keys.remove(&identity).unwrap_or_default() {
            self.out.push(PoolEvent::KeyImported {
                member_id: member.member_id.clone(),
                identity: identity.clone(),
                key_index,
            });
        }
    }

    fn forget_member(&mut self, member_id: &str) {
        self.known_members.remove(member_id);
        let identity = self.member_identities.remove(member_id);
        // A stale key index could otherwise resurface against the identity.
        if let Some(identity) = &identity {
            for candidate in identity.candidates() {
                self.pending_keys.remove(candidate);
            }
        }
        self.identity_map.retain(|_, mapped| mapped != member_id);
        // A rejoining member gets a fresh member_id, so their constraints
        // die with the membership.
        self.constraints
            .retain(|(member, _), _| member != member_id);
        // Their tracks go back to the buffer, not away: the same participation
        // can return under the same member_id (a membership that lapsed and is
        // republished, 034 R17/R19), and the SFU, which kept carrying their
        // media, will not announce it again. A removal or the connection going
        // clears the buffer as for any media that beat its membership.
        let departed: Vec<(MediaStreamKind, PooledTrack)> = {
            let mut tracks = self.tracks.lock().expect("track map mutex poisoned");
            let kinds: Vec<MediaStreamKind> = tracks
                .keys()
                .filter(|(track_member, _)| track_member == member_id)
                .map(|(_, kind)| *kind)
                .collect();
            kinds
                .into_iter()
                .filter_map(|kind| {
                    tracks
                        .remove(&(member_id.to_owned(), kind))
                        .map(|pooled| (kind, pooled))
                })
                .collect()
        };
        for (kind, pooled) in departed {
            self.pending_tracks
                .entry(pooled.identity.clone())
                .or_default()
                .push((kind, pooled));
        }
    }

    /// Media buffered from `key` is gone with its connection.
    fn drop_pending_from(&mut self, key: &str) {
        self.pending_tracks.retain(|_, pending| {
            pending.retain(|(_, pooled)| pooled.connection_key != key);
            !pending.is_empty()
        });
    }

    // ---- streams ------------------------------------------------------

    fn add_track(&mut self, member_id: &str, kind: MediaStreamKind, mut pooled: PooledTrack) {
        let track = pooled.track.clone();
        let muted = pooled.muted;
        let key = (member_id.to_owned(), kind);
        let previous = {
            let mut tracks = self.tracks.lock().expect("track map mutex poisoned");
            if let Some(previous) = tracks.get(&key)
                && Arc::ptr_eq(&previous.track, &track)
            {
                pooled.muted = previous.muted;
            }
            tracks.insert(key, pooled)
        };
        match previous {
            // The same track announced again: nothing new to read.
            Some(previous) if Arc::ptr_eq(&previous.track, &track) => return,
            // A new track in its place, as when a member moves focus (034
            // R25) and the new connection adds them before the old removes
            // them: a reader on the old track never yields again, so the host
            // is told to open a new one.
            Some(_) => self.out.push(PoolEvent::StreamRemoved {
                member_id: member_id.to_owned(),
                kind,
            }),
            None => {}
        }
        self.out.push(PoolEvent::StreamAdded {
            member_id: member_id.to_owned(),
            kind,
        });
        if muted {
            self.out.push(PoolEvent::StreamMuted {
                member_id: member_id.to_owned(),
                kind,
                muted,
            });
        }
        // A fresh subscription starts with server-default settings; push the
        // stored constraints at it immediately (no debounce — nothing to
        // coalesce with).
        if self.constraints.contains_key(&(member_id.to_owned(), kind)) {
            self.apply_constraints_now(member_id, kind);
        }
    }

    /// Removes a member's stream, if it came over `connection_key`: a removal
    /// the old connection reports after the member moved is not theirs.
    /// With `identity`, only if that identity published it: a member present
    /// under two identities (spec 049 R4) keeps the other's stream.
    fn remove_track(
        &mut self,
        member_id: &str,
        kind: MediaStreamKind,
        connection_key: &str,
        identity: Option<&str>,
    ) {
        let removed = {
            let mut tracks = self.tracks.lock().expect("track map mutex poisoned");
            let key = (member_id.to_owned(), kind);
            let ours = tracks.get(&key).is_some_and(|pooled| {
                pooled.connection_key == connection_key
                    && identity.is_none_or(|identity| pooled.identity == identity)
            });
            ours && tracks.remove(&key).is_some()
        };
        if removed {
            self.out.push(PoolEvent::StreamRemoved {
                member_id: member_id.to_owned(),
                kind,
            });
        }
    }

    /// Push the resolved constraints for one stream to the connection its
    /// member lives on. No-op while the member, its identity, or its
    /// connection is missing — a new track and a reconnect re-apply.
    fn apply_constraints_now(&self, member_id: &str, kind: MediaStreamKind) {
        let Some((constraints, _)) = self.constraints.get(&(member_id.to_owned(), kind)) else {
            return;
        };
        let resolved = constraints
            .resolve(kind)
            .receiving(kind, self.receive_video);
        let Some(identity) = self.member_identities.get(member_id).cloned() else {
            return;
        };
        // The connection that carries them: their key's, or the one it is
        // shared onto (067 R7).
        let connection = self
            .pool
            .iter()
            .find(|(_, entry)| entry.members.contains(member_id))
            .and_then(|(key, _)| self.pool.get(self.carrier(key)))
            .and_then(|entry| match &entry.state {
                ConnState::Up { connection } => Some(connection.clone()),
                _ => None,
            });
        let Some(connection) = connection else {
            return;
        };
        // Every candidate: the member is on the SFU under one of them, or
        // both (spec 049).
        rt::spawn(async move {
            for identity in identity.candidates() {
                if let Err(error) = connection.apply_constraints(identity, kind, resolved).await {
                    log::warn!("applying constraints for {identity} ({kind:?}) failed: {error}");
                }
            }
        });
    }

    /// Re-apply every stored constraint for members living on `key` (used
    /// after a transport-level reconnect: subscription settings are
    /// server-side state of the connection).
    fn reapply_connection_constraints(&self, key: &str) {
        let members = self.carried_members(key);
        for (member_id, kind) in self.constraints.keys() {
            if members.contains(member_id) {
                self.apply_constraints_now(member_id, *kind);
            }
        }
    }

    // ---- connections --------------------------------------------------

    /// Sync the pool with the latest snapshot: update per-connection member
    /// sets, schedule idle closes, open connections for new focus groups.
    fn reconcile_pool(&mut self) {
        let mut desired: HashMap<String, (Arc<dyn MediaTransport>, HashSet<String>)> =
            HashMap::new();
        for member in &self.members_snapshot {
            // We never subscribe to ourselves; our own media's focus is the
            // own entry's, whatever our membership names meanwhile.
            if member.member_id == self.ctx.member.member_id {
                continue;
            }
            if let Some((backend, key)) = select_transport(&self.transports, member) {
                desired
                    .entry(key)
                    .or_insert_with(|| (backend, HashSet::new()))
                    .1
                    .insert(member.member_id.clone());
            }
        }

        for url in split_flow_sfus(&self.members_snapshot) {
            if self.split_flow_sfus.insert(url.clone()) {
                log::warn!(
                    "SFU {url} is advertised both with and without a livekit_service_url: \
                     members reach it through two token flows, so two connections"
                );
            }
        }

        log::debug!(
            "focus grouping: {}",
            desired
                .iter()
                .map(|(key, (_, members))| format!("{key} -> {} member(s)", members.len()))
                .collect::<Vec<_>>()
                .join(", "),
        );

        for (key, entry) in &mut self.pool {
            entry.members = desired.remove(key).map(|(_, m)| m).unwrap_or_default();
            // Any member-set change invalidates pending idle timers; an empty
            // set (re)arms one.
            entry.idle_generation += 1;
        }
        // An entry with no connection of its own goes with its last member:
        // one shared onto another's connection, or one the SFU evicted.
        self.pool.retain(|_, entry| {
            !entry.members.is_empty()
                || !matches!(entry.state, ConnState::Shared { .. } | ConnState::Evicted)
        });
        // A connection stays while anyone is carried on it, whoever's key it
        // was opened for (067 R10, R16).
        let keys: Vec<String> = self.pool.keys().cloned().collect();
        for key in keys {
            self.arm_idle_timer(&key);
        }

        for (key, (backend, members)) in desired {
            // The own focus is established by the owner and adopted; never
            // race it with a pool-initiated connect.
            if self.own_connection_key.as_deref() == Some(key.as_str()) {
                continue;
            }
            log::info!(
                "connecting to peer focus {key} for {} member(s)",
                members.len(),
            );
            self.pool.insert(
                key.clone(),
                ManagedConnection {
                    backend: Some(backend),
                    members,
                    is_own: false,
                    state: ConnState::Resolving { attempt: 0 },
                    generation: 0,
                    idle_generation: 0,
                    resolved: None,
                },
            );
            self.start_connect(&key, 0);
        }

        let keys: Vec<String> = self.pool.keys().cloned().collect();
        for key in keys {
            self.push_wanted(&key);
        }
    }

    /// Arms the idle timer of the peer entry `key` if its connection carries
    /// nobody: after a snapshot, or when the last key shared onto it left.
    fn arm_idle_timer(&self, key: &str) {
        let Some(entry) = self.pool.get(key) else {
            return;
        };
        if entry.is_own || !self.carried_members(key).is_empty() {
            return;
        }
        log::debug!("peer focus {key} has no members left; arming the idle timer");
        let idle_generation = entry.idle_generation;
        let key = key.to_owned();
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            rt::sleep(IDLE_GRACE).await;
            let _ = messages.send(PoolMessage(Message::CloseIfIdle {
                connection_key: key,
                idle_generation,
            }));
        });
    }

    /// Tells the connection on `key` whom to receive: the identities of the
    /// members it carries, its own and those of the keys shared onto it
    /// (067 R7), never ours. A member whose key has no token is on no
    /// connection's list, even one in whose room they sit (067 R11). A peer
    /// connection still connecting is told once it is up; our own handle
    /// takes it at any time and keeps it across reconnects.
    fn push_wanted(&self, key: &str) {
        let Some(connection) = self.connection_to_tell(key) else {
            return;
        };
        // Before the identities: a connection subscribes as soon as it is
        // told whom to receive, and video must not go out first.
        connection.set_receive_video(self.receive_video);
        let mut identities: Vec<String> = self
            .carried_members(key)
            .iter()
            .filter_map(|member_id| self.member_identities.get(member_id))
            .flat_map(|identity| identity.candidates().map(str::to_owned))
            .collect();
        identities.sort();
        connection.set_wanted(&identities);
    }

    /// The handle to tell about `key`'s subscriptions: the connection once
    /// it is up, and our own handle at any time (it keeps what it is told
    /// across reconnects).
    fn connection_to_tell(&self, key: &str) -> Option<Arc<dyn TransportConnection>> {
        let entry = self.pool.get(key)?;
        match &entry.state {
            ConnState::Up { connection } => Some(connection.clone()),
            _ if entry.is_own => self.own.as_ref().map(|own| own.connection.clone()),
            _ => None,
        }
    }

    /// Start an attempt for an existing peer entry: a new handle, whose token
    /// is asked for (067 R17: every key asks for its own, whatever it looks
    /// like). Nothing is connected until the token passed the check.
    fn start_connect(&mut self, key: &str, attempt: u32) {
        let Some(entry) = self.pool.get_mut(key) else {
            return;
        };
        let Some(backend) = entry.backend.clone() else {
            return;
        };
        let was_shared = match &entry.state {
            ConnState::Shared { on } => Some(on.clone()),
            _ => None,
        };
        entry.state = ConnState::Resolving { attempt };
        if let Some(carrier) = was_shared {
            // Its members are not received there until its token says so
            // again (067 R11). A carrier left with nobody closes after the
            // grace, unless the token leads back to it.
            self.push_wanted(&carrier);
            self.arm_idle_timer(&carrier);
        }

        let connection = backend.prepare(key, &self.ctx);
        let messages = self.messages_tx.clone();
        let key = key.to_owned();
        rt::spawn(async move {
            let result = connection.resolve(false).await;
            let _ = messages.send(PoolMessage(Message::Resolved {
                connection_key: key,
                attempt,
                connection,
                result,
            }));
        });
    }

    /// A peer handle's token arrived, or failed to.
    fn peer_resolved(
        &mut self,
        key: &str,
        attempt: u32,
        connection: Box<dyn TransportConnection>,
        result: Result<ResolvedConnection, TransportError>,
    ) {
        let current = self.pool.get(key).is_some_and(
            |entry| matches!(entry.state, ConnState::Resolving { attempt: a } if a == attempt),
        );
        if !current {
            // The handle was never connected: dropping it is all there is.
            return;
        }
        if self.carried_members(key).is_empty() {
            self.pool.remove(key);
            self.clear_degraded(key);
            return;
        }
        match result {
            Ok(resolved) => self.admit_peer(key, attempt, connection, resolved),
            Err(error) => {
                // No token, no connection: what this entry held is free for
                // whichever key gets one (067 R11, R22).
                self.release(key);
                self.connect_failed(key, attempt, error);
            }
        }
    }

    /// The one way a peer's handle is connected (067 R3, R12): with the token
    /// it is about to present, checked against what every entry holds. Run
    /// on every attempt; the verdict is never kept.
    fn admit_peer(
        &mut self,
        key: &str,
        attempt: u32,
        connection: Box<dyn TransportConnection>,
        resolved: ResolvedConnection,
    ) {
        log::debug!(
            "the token for {key} is for room {} on {}",
            resolved.room,
            resolved.sfu
        );
        let held = self.pool.get(key).and_then(|entry| entry.resolved.clone());
        if held.is_some_and(|held| held != resolved) {
            self.release(key);
        }
        if self.evicted.contains(&resolved) {
            log::warn!("{key} leads to a connection the SFU evicted: not connecting it again");
            self.set_evicted(key);
            return;
        }
        match self.holder(&resolved) {
            // Whoever holds it, our own focus or another member's, connecting
            // or up: no second connection (067 R1, R9, R15).
            Some(holder) if holder != key => {
                log::info!("{key} leads to the connection of {holder}: sharing it");
                let entry = self.pool.get_mut(key).expect("entry checked by the caller");
                entry.state = ConnState::Shared { on: holder.clone() };
                self.clear_degraded(key);
                self.push_wanted(&holder);
            }
            _ => {
                let entry = self.pool.get_mut(key).expect("entry checked by the caller");
                entry.resolved = Some(resolved);
                entry.state = ConnState::Connecting { attempt };
                let messages = self.messages_tx.clone();
                let key = key.to_owned();
                rt::spawn(async move {
                    let result = match connection.reconnect().await {
                        Ok(events) => Ok((connection, events)),
                        Err(error) => Err(error),
                    };
                    let _ = messages.send(PoolMessage(Message::ConnectFinished {
                        connection_key: key,
                        attempt,
                        result,
                    }));
                });
            }
        }
    }

    /// `key` no longer holds a connection: the entries shared onto it ask for
    /// their own tokens again, at once, and the first to get one holds it.
    fn release(&mut self, key: &str) {
        if let Some(entry) = self.pool.get_mut(key) {
            entry.resolved = None;
        }
        for shared in self.shared_onto(key) {
            self.mark_degraded(&shared);
            self.start_connect(&shared, 0);
        }
    }

    /// `key` leads to a connection the SFU closed for a duplicate identity:
    /// its members are unreachable, and nothing is retried (067 R13, R19).
    fn set_evicted(&mut self, key: &str) {
        let Some(entry) = self.pool.get_mut(key) else {
            return;
        };
        entry.resolved = None;
        entry.state = ConnState::Evicted;
        let unneeded = entry.members.is_empty();
        self.clear_degraded(key);
        if unneeded {
            self.pool.remove(key);
            return;
        }
        self.out.push(PoolEvent::ConnectionState {
            connection_key: key.to_owned(),
            state: ConnectionState::Unreachable,
        });
    }

    fn retry_connect(&mut self, key: &str, attempt: u32) {
        let Some(entry) = self.pool.get(key) else {
            return;
        };
        if !matches!(entry.state, ConnState::Backoff { attempt: a } if a == attempt) {
            return;
        }
        if !entry.is_own && self.carried_members(key).is_empty() {
            self.pool.remove(key);
            self.clear_degraded(key);
            return;
        }
        self.start_connect(key, attempt);
    }

    fn close_if_idle(&mut self, key: &str, idle_generation: u64) {
        let Some(entry) = self.pool.get(key) else {
            return;
        };
        if entry.idle_generation != idle_generation
            || entry.is_own
            || !self.carried_members(key).is_empty()
        {
            return;
        }
        log::debug!("closing idle connection {key}");
        self.unmapped.retain(|_, on| on != key);
        self.drop_pending_from(key);
        if let Some(entry) = self.pool.remove(key)
            && let ConnState::Up { connection } = entry.state
        {
            rt::spawn(async move {
                if let Err(error) = connection.close().await {
                    log::debug!("closing idle connection failed: {error}");
                }
            });
        }
        self.clear_degraded(key);
    }

    fn connect_finished(&mut self, key: &str, attempt: u32, result: ConnectOutcome) {
        let close_stray = |result: ConnectOutcome| {
            if let Ok((connection, _events)) = result {
                rt::spawn(async move {
                    let _ = connection.close().await;
                });
            }
        };

        // The connect of the entry our own token displaced: closed as it
        // lands, and ours waits for that close (067 R14).
        if let Some(displacing) = self.displacing.as_mut()
            && displacing
                .in_flight
                .as_ref()
                .is_some_and(|(k, a)| k == key && *a == attempt)
        {
            displacing.in_flight = None;
            let epoch = displacing.epoch;
            match result {
                Ok((connection, _events)) => self.close_displaced(Arc::from(connection), epoch),
                Err(_) => self.displaced_settled(epoch),
            }
            return;
        }

        let (still_needed, matches_attempt) = match self.pool.get(key) {
            // The group emptied and was removed while connecting.
            None => (false, false),
            Some(entry) => (
                entry.is_own || !self.carried_members(key).is_empty(),
                matches!(entry.state, ConnState::Connecting { attempt: a } if a == attempt),
            ),
        };
        if !matches_attempt {
            close_stray(result);
            return;
        }
        if !still_needed {
            self.pool.remove(key);
            self.clear_degraded(key);
            close_stray(result);
            return;
        }

        match result {
            Ok((connection, events)) => {
                self.connection_generation += 1;
                let generation = self.connection_generation;
                let entry = self.pool.get_mut(key).expect("entry checked above");
                entry.generation = generation;
                entry.state = ConnState::Up {
                    connection: Arc::from(connection),
                };
                log::info!("media connection up: {key}");
                self.push_wanted(key);
                self.spawn_forwarder(key.to_owned(), generation, events);
                self.clear_degraded(key);
                self.peer_up(key);
            }
            // The entry keeps what it holds across the retries of a failed
            // connect: the keys shared onto it wait for it.
            Err(error) => self.connect_failed(key, attempt, error),
        }
    }

    /// An attempt for the peer entry `key` failed, at its token or at the
    /// SFU: retried with capped backoff, for as long as it has members.
    fn connect_failed(&mut self, key: &str, attempt: u32, error: TransportError) {
        match error {
            // A subscription the backend can take another way (spec 049
            // R13): its members regroup onto the other connection, and this
            // one, left empty, is dropped at its retry.
            error if self.subscription_regroups(key) => {
                log::warn!("connecting to {key} failed: {error}; regrouping its members");
                let entry = self.pool.get_mut(key).expect("entry checked above");
                entry.state = ConnState::Backoff {
                    attempt: attempt + 1,
                };
                self.schedule_retry(key, attempt + 1, backoff_delay(attempt + 1));
                self.reconcile_pool();
            }
            // About our homeserver, not this SFU: no connection can be had,
            // so retrying this one is pointless and the call is over (R44).
            TransportError::TokenEndpointUnsupported(message) => {
                self.token_endpoint_unsupported(message);
            }
            error => {
                log::warn!("connecting to {key} failed (attempt {attempt}): {error}");
                self.mark_degraded(key);
                let next = attempt + 1;
                let entry = self.pool.get_mut(key).expect("entry checked above");
                entry.state = ConnState::Backoff { attempt: next };
                self.schedule_retry(key, next, backoff_delay(next));
            }
        }
    }

    /// Whether the backend of the subscription on `key` now keys its members
    /// elsewhere, after it failed to connect.
    fn subscription_regroups(&self, key: &str) -> bool {
        self.pool.get(key).is_some_and(|entry| {
            !entry.is_own
                && entry
                    .backend
                    .as_ref()
                    .is_some_and(|backend| backend.subscription_failed(key))
        })
    }

    fn schedule_retry(&self, key: &str, attempt: u32, delay: Duration) {
        let messages = self.messages_tx.clone();
        let key = key.to_owned();
        rt::spawn(async move {
            rt::sleep(delay).await;
            let _ = messages.send(PoolMessage(Message::RetryConnect {
                connection_key: key,
                attempt,
            }));
        });
    }

    /// A live connection is gone (transport `Closed` event or its event
    /// stream ending). Own focus ⇒ reported lost; peer focus ⇒ tear down its
    /// members' streams and reconnect while still needed.
    fn connection_down(&mut self, key: &str, generation: u64, message: &str, reason: CloseReason) {
        let Some(entry) = self.pool.get(key) else {
            return;
        };
        if entry.generation != generation || !matches!(entry.state, ConnState::Up { .. }) {
            return;
        }

        self.unmapped.retain(|_, on| on != key);
        let is_own = entry.is_own;
        self.drop_pending_from(key);
        if is_own && self.own.is_none() {
            self.give_up_own(OwnConnectionLoss::Budget, message.to_owned());
            return;
        }
        let evicted = reason == CloseReason::DuplicateIdentity;
        log::warn!(
            "{}-focus connection {key} is gone ({message}); {}",
            if is_own { "own" } else { "peer" },
            if evicted {
                "another connection joined under its identity, so it is not reconnected"
            } else {
                "reconnecting"
            },
        );
        self.drop_tracks_from(key);
        if evicted {
            self.connection_evicted(key, is_own, message);
            return;
        }
        self.mark_degraded(key);

        if is_own {
            // The transport gave up; we have not. At once, then on backoff,
            // within the budget that started at the loss (034 R24). It keeps
            // what it holds: the keys shared onto it wait for it (067 R9).
            self.start_own_loss();
            self.spawn_own_attempt(0);
            return;
        }
        if self.carried_members(key).is_empty() {
            self.pool.remove(key);
            self.clear_degraded(key);
            return;
        }
        // The connection belongs to no single key (067 R23): this entry lets
        // go of it, and every key that led to it asks for its own token
        // again. The first to get one passes the check and reopens it; the
        // others share it again as theirs arrive. One whose members all left
        // is dropped at its retry.
        let mut keys = self.shared_onto(key);
        keys.insert(0, key.to_owned());
        for retry in keys {
            let entry = self.pool.get_mut(&retry).expect("listed from the pool");
            entry.resolved = None;
            entry.state = ConnState::Backoff { attempt: 0 };
            self.mark_degraded(&retry);
            self.schedule_retry(&retry, 0, backoff_delay(0));
        }
    }

    /// The SFU closed the connection of `key` because another one joined
    /// under its identity (067 R13): reconnecting would evict that one in
    /// turn, so it is remembered and never connected again. Ours: the call
    /// ends at once (R18). A peer's: everyone it carried is unreachable, and
    /// the call goes on (R19, the exception to 034 R30).
    fn connection_evicted(&mut self, key: &str, is_own: bool, message: &str) {
        if let Some(resolved) = self.pool.get(key).and_then(|entry| entry.resolved.clone()) {
            self.evicted.insert(resolved);
        }
        for shared in self.shared_onto(key) {
            self.set_evicted(&shared);
        }
        if is_own {
            self.give_up_own(
                OwnConnectionLoss::Refused,
                format!("another connection joined the SFU under our identity ({message})"),
            );
        } else {
            self.set_evicted(key);
        }
    }

    /// The streams that came over `key` are gone with its connection.
    fn drop_tracks_from(&mut self, key: &str) {
        let mut lost: Vec<(String, MediaStreamKind)> = self
            .tracks
            .lock()
            .expect("track map mutex poisoned")
            .iter()
            .filter(|(_, pooled)| pooled.connection_key == key)
            .map(|(stream, _)| stream.clone())
            .collect();
        // The map is a `HashMap`; the events derived from it must come out
        // in a stable order.
        lost.sort();
        for (member_id, kind) in lost {
            self.remove_track(&member_id, kind, key, None);
        }
    }

    fn spawn_forwarder(
        &self,
        connection_key: String,
        generation: u64,
        mut events: mpsc::UnboundedReceiver<ConnectionEvent>,
    ) {
        let forward = self.messages_tx.clone();
        rt::spawn(async move {
            while let Some(event) = events.recv().await {
                if forward
                    .send(PoolMessage(Message::Connection {
                        connection_key: connection_key.clone(),
                        generation,
                        event,
                    }))
                    .is_err()
                {
                    return;
                }
            }
            let _ = forward.send(PoolMessage(Message::ConnectionEnded {
                connection_key,
                generation,
            }));
        });
    }

    /// The members whose media lives on `key`, per the latest snapshot.
    fn members_on_key(&self, key: &str) -> HashSet<String> {
        self.members_snapshot
            .iter()
            // Never ourselves, as in `reconcile_pool`.
            .filter(|member| member.member_id != self.ctx.member.member_id)
            .filter(|member| {
                select_transport(&self.transports, member)
                    .is_some_and(|(_, member_key)| member_key == key)
            })
            .map(|member| member.member_id.clone())
            .collect()
    }

    fn handle_connection_event(&mut self, connection_key: &str, event: ConnectionEvent) {
        match event {
            ConnectionEvent::RemoteJoined { identity } => {
                if !self.identity_map.contains_key(&identity) {
                    // Either their membership is still propagating (buffered
                    // media will flush when it lands) or the participant does
                    // not belong to this session. Diagnostics only.
                    log::debug!(
                        "remote participant {identity} on {connection_key} has no known membership"
                    );
                    self.unmapped
                        .insert(identity.clone(), connection_key.to_owned());
                    self.out.push(PoolEvent::UnknownParticipant { identity });
                }
            }
            ConnectionEvent::RemoteLeft { identity } => {
                // Membership is the truth; a transport-level leave on its own
                // changes nothing for a member (tracks get their own events),
                // only for a participant we could not map.
                self.unmapped.remove(&identity);
                self.sent_in_clear.remove(&identity);
            }
            ConnectionEvent::TrackNotEncrypted { identity, kind } => {
                log::warn!(
                    "refused a {kind:?} track declared unencrypted from {identity} on {connection_key}"
                );
                self.sent_in_clear.insert(identity.clone());
                if let Some(member_id) = self.identity_map.get(&identity).cloned() {
                    self.out.push(PoolEvent::SentInClear { member_id });
                }
            }
            ConnectionEvent::TrackAdded {
                identity,
                kind,
                track,
            } => {
                let pooled = PooledTrack {
                    connection_key: connection_key.to_owned(),
                    identity: identity.clone(),
                    track,
                    muted: false,
                };
                match self.identity_map.get(&identity).cloned() {
                    Some(member_id) => self.add_track(&member_id, kind, pooled),
                    None => {
                        log::debug!(
                            "buffering {kind:?} track of unknown identity {identity} on {connection_key}"
                        );
                        self.pending_tracks
                            .entry(identity)
                            .or_default()
                            .push((kind, pooled));
                    }
                }
            }
            ConnectionEvent::TrackRemoved { identity, kind } => {
                match self.identity_map.get(&identity).cloned() {
                    Some(member_id) => {
                        self.remove_track(&member_id, kind, connection_key, Some(&identity))
                    }
                    None => {
                        if let Some(pending) = self.pending_tracks.get_mut(&identity) {
                            pending.retain(|(pending_kind, pooled)| {
                                *pending_kind != kind || pooled.connection_key != connection_key
                            });
                        }
                    }
                }
            }
            ConnectionEvent::TrackMuted { identity, kind } => {
                self.muted(connection_key, &identity, kind, true)
            }
            ConnectionEvent::TrackUnmuted { identity, kind } => {
                self.muted(connection_key, &identity, kind, false)
            }
            ConnectionEvent::ActiveSpeakers { speakers } => {
                let speakers = speakers
                    .into_iter()
                    .filter_map(|speaker| {
                        self.identity_map
                            .get(&speaker.identity)
                            .map(|member_id| ActiveSpeaker {
                                member_id: member_id.clone(),
                                level: speaker.level,
                            })
                    })
                    .collect();
                self.out.push(PoolEvent::ActiveSpeakers { speakers });
            }
            ConnectionEvent::EncryptionStateChanged { identity, state } => {
                match self.identity_map.get(&identity).cloned() {
                    Some(member_id) => self
                        .out
                        .push(PoolEvent::EncryptionStateChanged { member_id, state }),
                    None => {
                        // No membership to attribute it to; `UnknownParticipant`
                        // already covers that case on its own.
                        log::debug!(
                            "encryption state {state:?} for unmapped identity {identity} on {connection_key}"
                        );
                    }
                }
            }
            ConnectionEvent::Reconnecting => {
                self.mark_degraded(connection_key);
                if self.own_connection_key.as_deref() == Some(connection_key) {
                    self.start_own_loss();
                }
            }
            ConnectionEvent::Reconnected => {
                if self.own_connection_key.as_deref() == Some(connection_key) {
                    self.end_own_loss();
                }
                self.clear_degraded(connection_key);
                self.peer_up(connection_key);
                // Subscription settings are server-side connection state; a
                // resumed connection may have lost them.
                self.reapply_connection_constraints(connection_key);
            }
            ConnectionEvent::Closed { message, reason } => {
                let generation = self
                    .pool
                    .get(connection_key)
                    .map(|entry| entry.generation)
                    .unwrap_or_default();
                self.connection_down(connection_key, generation, &message, reason);
            }
        }
    }

    // ---- our own focus (034 R24) ---------------------------------------

    /// Our media stopped being carried: the budget starts, unless a loss is
    /// already running.
    fn start_own_loss(&mut self) {
        let Some(key) = self.own_connection_key.clone() else {
            return;
        };
        let budget = self.own_reconnect_budget;
        let Some(own) = self.own.as_mut() else {
            return;
        };
        if own.lost_since.is_some() {
            return;
        }
        own.lost_since = Some(rt::Instant::now());
        own.epoch += 1;
        let epoch = own.epoch;
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            rt::sleep(budget).await;
            let _ = messages.send(PoolMessage(Message::OwnBudget { epoch }));
        });
        if self.sfu_fallback {
            let messages = self.messages_tx.clone();
            rt::spawn(async move {
                rt::sleep(FALLBACK_GRACE).await;
                let _ = messages.send(PoolMessage(Message::OwnFallback { epoch }));
            });
        }
        self.mark_degraded(&key);
    }

    /// Our media is carried again. Logged with how long it took: the figure
    /// a fallback grace is tuned from (034 R25).
    fn end_own_loss(&mut self) {
        let Some(own) = self.own.as_mut() else {
            return;
        };
        self.fallback_target = None;
        if let Some(since) = own.lost_since.take() {
            own.epoch += 1;
            own.token_refetched = false;
            own.refetch_next = false;
            own.budget_spent = false;
            log::info!(
                "own focus {} back after {} ms",
                if own.ever_up {
                    "connection"
                } else {
                    "first connect"
                },
                since.elapsed().as_millis(),
            );
        }
    }

    fn spawn_own_attempt(&mut self, attempt: u32) {
        let Some(key) = self.own_connection_key.clone() else {
            return;
        };
        let Some(own) = self.own.as_mut() else {
            return;
        };
        let fresh_token = std::mem::take(&mut own.refetch_next);
        let connection = own.connection.clone();
        if let Some(entry) = self.pool.get_mut(&key) {
            entry.state = ConnState::Resolving { attempt };
        }
        log::info!(
            "connecting our own focus {key} (attempt {attempt}{})",
            if fresh_token { ", fresh token" } else { "" },
        );
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            let result = connection.resolve(fresh_token).await;
            let _ = messages.send(PoolMessage(Message::OwnResolved { attempt, result }));
        });
    }

    /// Our own handle's token for `attempt` arrived, or failed to.
    fn own_resolved(&mut self, attempt: u32, result: Result<ResolvedConnection, TransportError>) {
        let Some(key) = self.own_connection_key.clone() else {
            return;
        };
        let current = self.pool.get(&key).is_some_and(
            |entry| matches!(entry.state, ConnState::Resolving { attempt: a } if a == attempt),
        );
        if !current || self.own.is_none() {
            return;
        }
        match result {
            Ok(resolved) => self.admit_own(&key, attempt, resolved),
            Err(error) => self.own_attempt_failed(attempt, error),
        }
    }

    /// The one way our own handle is connected (067 R3, R12), on every
    /// attempt: with the token it is about to present, which is the one for
    /// the transport our membership names, checked against what every entry
    /// holds. Ours wins over a peer's entry whichever token came first (R9).
    fn admit_own(&mut self, key: &str, attempt: u32, resolved: ResolvedConnection) {
        log::debug!(
            "the token for our own focus is for room {} on {}",
            resolved.room,
            resolved.sfu
        );
        let held = self.pool.get(key).and_then(|entry| entry.resolved.clone());
        if held.is_some_and(|held| held != resolved) {
            self.release(key);
        }
        if self.evicted.contains(&resolved) {
            // Not reconnected for the rest of the call (R13), and it is the
            // one we would publish on (R18).
            self.give_up_own(
                OwnConnectionLoss::Refused,
                "the SFU closed this connection because another one joined under its identity"
                    .to_owned(),
            );
            return;
        }
        let displaced = self.holder(&resolved).filter(|holder| holder != key);
        let entry = self.pool.get_mut(key).expect("entry checked by the caller");
        entry.resolved = Some(resolved);
        entry.state = ConnState::Connecting { attempt };
        match displaced {
            Some(peer) => self.displace(&peer, key, attempt),
            None => self.spawn_own_connect(attempt),
        }
    }

    /// Our own token is for the connection the peer entry `peer` holds
    /// (067 R9): that connection goes, its members are carried by ours from
    /// now on, and ours connects once it has closed (R14).
    ///
    /// The order is the point. Connecting ours while the peer's join is still
    /// in flight can let the peer's land second, and the SFU then evicts
    /// ours: the call would end (R18) over a duplicate we made ourselves.
    fn displace(&mut self, peer: &str, own_key: &str, attempt: u32) {
        log::info!(
            "our own focus {own_key} leads to the connection of {peer}: replacing that one with ours"
        );
        self.unmapped.retain(|_, on| on != peer);
        self.drop_pending_from(peer);
        // Its members' streams end; they come back from ours.
        self.drop_tracks_from(peer);
        let shared = self.shared_onto(peer);
        // Events still on their way from the old connection are stale.
        self.connection_generation += 1;
        let generation = self.connection_generation;
        let entry = self.pool.get_mut(peer).expect("the holder is in the pool");
        entry.generation = generation;
        entry.resolved = None;
        let previous = std::mem::replace(
            &mut entry.state,
            ConnState::Shared {
                on: own_key.to_owned(),
            },
        );
        for key in shared {
            if let Some(entry) = self.pool.get_mut(&key) {
                entry.state = ConnState::Shared {
                    on: own_key.to_owned(),
                };
            }
        }
        // From here its members read our own connection's state, which is
        // reconnecting until it is up.
        self.clear_degraded(peer);
        if self.fallback_target.as_deref() == Some(peer) {
            self.fallback_target = None;
        }
        self.push_wanted(own_key);

        self.displacement_epoch += 1;
        let epoch = self.displacement_epoch;
        let mut displacement = Displacement {
            epoch,
            own_attempt: attempt,
            in_flight: None,
        };
        match previous {
            ConnState::Up { connection } => {
                self.displacing = Some(displacement);
                self.close_displaced(connection, epoch);
            }
            // Its connect lands as a `ConnectFinished`, and is closed then.
            ConnState::Connecting { attempt } => {
                displacement.in_flight = Some((peer.to_owned(), attempt));
                self.displacing = Some(displacement);
            }
            // Nothing was connected: between retries, or still at its token.
            _ => {
                self.displacing = Some(displacement);
                self.displaced_settled(epoch);
            }
        }
    }

    /// Closes a displaced connection and reports once the close is done.
    fn close_displaced(&self, connection: Arc<dyn TransportConnection>, epoch: u64) {
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            if let Err(error) = connection.close().await {
                log::debug!("closing the displaced connection failed: {error}");
            }
            let _ = messages.send(PoolMessage(Message::DisplacedSettled { epoch }));
        });
    }

    /// The displaced connection has closed: ours connects now.
    fn displaced_settled(&mut self, epoch: u64) {
        let Some(displacing) = self
            .displacing
            .as_ref()
            .filter(|displacing| displacing.epoch == epoch && displacing.in_flight.is_none())
        else {
            return;
        };
        let attempt = displacing.own_attempt;
        self.displacing = None;
        let waiting = self.own.is_some()
            && self.own_connection_key.as_ref().is_some_and(|key| {
                self.pool.get(key).is_some_and(|entry| {
                    matches!(entry.state, ConnState::Connecting { attempt: a } if a == attempt)
                })
            });
        if waiting {
            self.spawn_own_connect(attempt);
        }
    }

    /// Connects our own handle with the token that just passed the check.
    fn spawn_own_connect(&mut self, attempt: u32) {
        let Some(own) = self.own.as_ref() else {
            return;
        };
        let connection = own.connection.clone();
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            let result = connection.reconnect().await;
            let _ = messages.send(PoolMessage(Message::OwnConnectFinished { attempt, result }));
        });
    }

    fn own_connect_finished(
        &mut self,
        attempt: u32,
        result: Result<mpsc::UnboundedReceiver<ConnectionEvent>, TransportError>,
    ) {
        let Some(key) = self.own_connection_key.clone() else {
            return;
        };
        let current = self.pool.get(&key).is_some_and(
            |entry| matches!(entry.state, ConnState::Connecting { attempt: a } if a == attempt),
        );
        let Some(own) = self.own.as_mut() else {
            return;
        };
        if !current {
            if self.closed && result.is_ok() {
                let connection = own.connection.clone();
                rt::spawn(async move {
                    let _ = connection.close().await;
                });
            }
            return;
        }
        match result {
            Ok(events) => {
                own.ever_up = true;
                let connection = own.connection.clone();
                self.connection_generation += 1;
                let generation = self.connection_generation;
                let entry = self.pool.get_mut(&key).expect("entry checked above");
                entry.generation = generation;
                entry.state = ConnState::Up { connection };
                self.spawn_forwarder(key.clone(), generation, events);
                self.end_own_loss();
                self.clear_degraded(&key);
                self.reapply_connection_constraints(&key);
            }
            Err(error) => self.own_attempt_failed(attempt, error),
        }
    }

    /// An attempt at our own focus failed, at its token or at the SFU
    /// (034 R24).
    fn own_attempt_failed(&mut self, attempt: u32, error: TransportError) {
        let Some(own) = self.own.as_mut() else {
            return;
        };
        match error {
            TransportError::TokenEndpointUnsupported(message) => {
                self.token_endpoint_unsupported(message);
            }
            error if own.budget_spent => {
                log::warn!("the last attempt at our own focus failed: {error}");
                if let TransportError::TokenRejected(message) | TransportError::Refused(message) =
                    error
                {
                    self.give_up_own(OwnConnectionLoss::Refused, message);
                } else {
                    self.give_up_own_budget();
                }
            }
            TransportError::TokenRejected(message) if !own.token_refetched => {
                log::warn!("our own focus rejected the token ({message}); fetching a fresh one");
                own.token_refetched = true;
                own.refetch_next = true;
                self.own_backoff(attempt + 1);
            }
            TransportError::TokenRejected(message) | TransportError::Refused(message) => {
                log::warn!("our own focus refused us: {message}");
                self.give_up_own(OwnConnectionLoss::Refused, message);
            }
            error => {
                log::warn!("connecting our own focus failed (attempt {attempt}): {error}");
                self.own_backoff(attempt + 1);
            }
        }
    }

    fn own_backoff(&mut self, attempt: u32) {
        let Some(key) = self.own_connection_key.clone() else {
            return;
        };
        if let Some(entry) = self.pool.get_mut(&key) {
            entry.state = ConnState::Backoff { attempt };
        }
        // Never past the budget's end, where the last attempt is made.
        let left = self
            .own
            .as_ref()
            .and_then(|own| own.lost_since)
            .map(|since| self.own_reconnect_budget.saturating_sub(since.elapsed()));
        let delay = backoff_delay(attempt).min(OWN_BACKOFF_MAX);
        let delay = left.map_or(delay, |left| delay.min(left));
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            rt::sleep(delay).await;
            let _ = messages.send(PoolMessage(Message::OwnRetry { attempt }));
        });
    }

    fn own_retry(&mut self, attempt: u32) {
        // Each step re-checks the fallback: a peer connection coming back
        // mid-outage enables it (034 R25).
        self.try_fallback();
        let due = self.own_connection_key.as_ref().is_some_and(|key| {
            self.pool.get(key).is_some_and(
                |entry| matches!(entry.state, ConnState::Backoff { attempt: a } if a == attempt),
            )
        });
        if due {
            self.spawn_own_attempt(attempt);
        }
    }

    /// The budget ran out: one last attempt, at once unless one is in flight,
    /// decides; it is given [`OWN_FINAL_ATTEMPT_GRACE`] to answer (034 R24).
    fn own_budget(&mut self, epoch: u64) {
        let Some(own) = self.own.as_mut() else {
            return;
        };
        if own.epoch != epoch || own.lost_since.is_none() {
            return;
        }
        own.budget_spent = true;
        let backoff = self.own_connection_key.as_ref().and_then(|key| {
            self.pool.get(key).and_then(|entry| match entry.state {
                ConnState::Backoff { attempt } => Some(attempt),
                _ => None,
            })
        });
        if let Some(attempt) = backoff {
            log::info!("our own focus's budget ran out; one last attempt");
            self.spawn_own_attempt(attempt);
        }
        let messages = self.messages_tx.clone();
        rt::spawn(async move {
            rt::sleep(OWN_FINAL_ATTEMPT_GRACE).await;
            let _ = messages.send(PoolMessage(Message::OwnFinalAttemptExpired { epoch }));
        });
    }

    /// Our own focus not back within the budget.
    fn give_up_own_budget(&mut self) {
        let Some(own) = &self.own else {
            return;
        };
        let reason = if own.ever_up {
            OwnConnectionLoss::Budget
        } else {
            OwnConnectionLoss::NeverConnected
        };
        let message = format!(
            "no connection to our own focus for {} s",
            self.own_reconnect_budget.as_secs()
        );
        self.give_up_own(reason, message);
    }

    /// Our own focus is given up: the call ends (034 R24, R26).
    /// Our homeserver cannot issue SFU tokens: our own focus is given up, and
    /// a call publishing nothing is told so too, since none of its
    /// subscriptions can connect either (spec 038 R44).
    fn token_endpoint_unsupported(&mut self, message: String) {
        log::warn!("the homeserver cannot issue SFU tokens: {message}");
        if self.own_connection_key.is_some() {
            self.give_up_own(OwnConnectionLoss::TokenEndpointUnsupported, message);
        } else if !self.own_lost {
            self.own_lost = true;
            self.out.push(PoolEvent::OwnConnectionLost {
                reason: OwnConnectionLoss::TokenEndpointUnsupported,
                message,
            });
        }
    }

    fn give_up_own(&mut self, reason: OwnConnectionLoss, message: String) {
        let Some(key) = self.own_connection_key.clone() else {
            return;
        };
        // Reported once: a peer key restarted below may fail the same way.
        if self.own_lost {
            return;
        }
        log::warn!("giving up our own focus {key} ({reason:?}): {message}");
        self.fallback_target = None;
        self.unmapped.retain(|_, on| *on != key);
        self.drop_pending_from(&key);
        let orphaned = self.shared_onto(&key);
        self.pool.remove(&key);
        self.own = None;
        self.own_lost = true;
        self.clear_degraded(&key);
        self.reconnect_orphans(orphaned);
        self.out.push(PoolEvent::ConnectionState {
            connection_key: key,
            state: ConnectionState::Unreachable,
        });
        self.out
            .push(PoolEvent::OwnConnectionLost { reason, message });
    }

    // ---- falling back to a peer's focus (034 R25) ------------------------

    /// Moves our media to the busiest peer focus if our own has been down for
    /// the grace, signalling works (the move republishes our membership) and
    /// a peer connection is up, the evidence that the network does. Its
    /// connection is taken over at once if up, else as soon as it is.
    fn try_fallback(&mut self) {
        if !self.sfu_fallback || !self.signalling_reachable || self.closed {
            return;
        }
        let Some(own_key) = self.own_connection_key.clone() else {
            return;
        };
        let Some(since) = self.own.as_ref().and_then(|own| own.lost_since) else {
            return;
        };
        if since.elapsed() < FALLBACK_GRACE {
            return;
        }
        let up = |key: &String, entry: &ManagedConnection| {
            matches!(entry.state, ConnState::Up { .. }) && !self.degraded_keys.contains(key)
        };
        if !self
            .pool
            .iter()
            .any(|(key, entry)| key != &own_key && up(key, entry))
        {
            log::debug!("own focus {own_key} down, and no peer connection is up: no fallback");
            return;
        }
        // Ties go to the smallest key, so the choice does not depend on the
        // map's order. Only an entry with a connection of its own: one shared
        // onto another's has none to take over, and counts for its carrier.
        let Some(target) = self
            .pool
            .iter()
            .filter(|(key, entry)| {
                **key != own_key
                    && !matches!(entry.state, ConnState::Shared { .. } | ConnState::Evicted)
                    // Our media must keep the identity peers map us by.
                    && entry
                        .backend
                        .as_ref()
                        .is_some_and(|backend| backend.shares_identity(&own_key, key))
            })
            .map(|(key, _)| (key, self.carried_members(key).len()))
            .filter(|(_, carried)| *carried > 0)
            .max_by(|(a_key, a), (b_key, b)| a.cmp(b).then_with(|| b_key.cmp(a_key)))
            .map(|(key, _)| key.clone())
        else {
            return;
        };
        let target_up = self
            .pool
            .get(&target)
            .is_some_and(|entry| up(&target, entry));
        if target_up {
            self.fall_back(&own_key, &target);
        } else if self.fallback_target.as_ref() != Some(&target) {
            log::info!("own focus {own_key} down: falling back to {target} once it is up");
            self.fallback_target = Some(target);
        }
    }

    /// A peer connection is up: the one a fallback waits for, or evidence
    /// that enables one.
    fn peer_up(&mut self, key: &str) {
        if self.own_connection_key.as_deref() != Some(key) {
            self.try_fallback();
        }
    }

    /// Our own handle takes over the up connection to `target`, which becomes
    /// our own focus; the attempt on `own_key` is dropped, and that focus is
    /// connected as a peer's if anyone else publishes there.
    fn fall_back(&mut self, own_key: &str, target: &str) {
        let Some(own) = &self.own else {
            return;
        };
        let Some(transport) = self.transport_for_key(target) else {
            return;
        };
        let handover = match self.pool.get(target).map(|entry| &entry.state) {
            Some(ConnState::Up { connection }) => connection.hand_over(),
            _ => return,
        };
        let taken = match handover {
            Some(handover) => own.connection.take_over(handover),
            None => Err(TransportError::Unsupported(
                "the peer connection cannot be handed over".into(),
            )),
        };
        if let Err(error) = taken {
            log::warn!("cannot fall back to {target}, keeping to our own focus: {error}");
            self.sfu_fallback = false;
            self.fallback_target = None;
            return;
        }
        let connection = own.connection.clone();
        log::info!("our media goes out through {target} now, our own focus {own_key} being down");
        if let Some(own) = self.own.as_mut() {
            own.ever_up = true;
        }

        let orphaned = self.shared_onto(own_key);
        self.pool.remove(own_key);
        self.reconnect_orphans(orphaned);
        self.unmapped.retain(|_, on| on != own_key);
        self.drop_pending_from(own_key);
        // The target keeps what it holds: our handle took its token over
        // with its session, and our membership names its transport from now
        // (067 R9).
        let entry = self.pool.get_mut(target).expect("checked up above");
        entry.is_own = true;
        entry.backend = None;
        entry.state = ConnState::Up { connection };
        self.own_connection_key = Some(target.to_owned());
        self.end_own_loss();
        self.out.push(PoolEvent::OwnFocusMoved {
            connection_key: target.to_owned(),
            transport,
        });
        self.out.push(PoolEvent::ConnectionState {
            connection_key: target.to_owned(),
            state: ConnectionState::Connected,
        });
        // Whoever else publishes on the old focus is subscribed to as a
        // peer's, still reconnecting until that connection is up.
        self.reconcile_pool();
        if !self.pool.contains_key(own_key) {
            self.clear_degraded(own_key);
        }
    }

    /// The keys that were shared onto our own focus have no carrier now that
    /// its entry is gone: each asks for its own token again. One whose
    /// displaced connect is still in flight starts past that attempt, so the
    /// two are told apart; the displacement itself still settles when that
    /// connect lands or its close is done.
    fn reconnect_orphans(&mut self, orphaned: Vec<String>) {
        for key in orphaned {
            let attempt = self
                .displacing
                .as_ref()
                .and_then(|displacing| displacing.in_flight.as_ref())
                .filter(|(in_flight, _)| *in_flight == key)
                .map_or(0, |(_, attempt)| attempt + 1);
            self.mark_degraded(&key);
            self.start_connect(&key, attempt);
        }
    }

    /// The transport a member publishes on that `key` serves.
    fn transport_for_key(&self, key: &str) -> Option<RtcTransport> {
        self.members_snapshot.iter().find_map(|member| {
            member
                .transports
                .iter()
                .find(|transport| {
                    self.transports.iter().any(|backend| {
                        backend.connection_key(transport, &member.sender).as_deref() == Some(key)
                    })
                })
                .map(|transport| transport.as_published_by(&member.sender))
        })
    }

    fn muted(&mut self, connection_key: &str, identity: &str, kind: MediaStreamKind, muted: bool) {
        if let Some(pending) = self.pending_tracks.get_mut(identity) {
            for (pending_kind, pooled) in pending {
                if *pending_kind == kind && pooled.connection_key == connection_key {
                    pooled.muted = muted;
                }
            }
        }
        if let Some(member_id) = self.identity_map.get(identity) {
            let key = (member_id.clone(), kind);
            let mut tracks = self.tracks.lock().expect("track map mutex poisoned");
            if let Some(pooled) = tracks.get_mut(&key)
                && pooled.connection_key == connection_key
                && pooled.identity == identity
            {
                pooled.muted = muted;
            }
            drop(tracks);
            self.out.push(PoolEvent::StreamMuted {
                member_id: member_id.clone(),
                kind,
                muted,
            });
        }
    }

    fn mark_degraded(&mut self, key: &str) {
        let was_clear = self.degraded_keys.is_empty();
        if self.degraded_keys.insert(key.to_owned()) {
            if was_clear {
                self.out.push(PoolEvent::Degraded(true));
            }
            self.out.push(PoolEvent::ConnectionState {
                connection_key: key.to_owned(),
                state: ConnectionState::Reconnecting,
            });
        }
    }

    fn clear_degraded(&mut self, key: &str) {
        if self.degraded_keys.remove(key) {
            if self.degraded_keys.is_empty() {
                self.out.push(PoolEvent::Degraded(false));
            }
            self.out.push(PoolEvent::ConnectionState {
                connection_key: key.to_owned(),
                state: ConnectionState::Connected,
            });
        }
    }
}

/// First backend (in preference order) that can serve any of the member's
/// published transports, with the resulting connection key.
fn select_transport(
    transports: &[Arc<dyn MediaTransport>],
    member: &JoinedMembership,
) -> Option<(Arc<dyn MediaTransport>, String)> {
    for backend in transports {
        for transport in &member.transports {
            if let Some(key) = backend.connection_key(transport, &member.sender) {
                return Some((backend.clone(), key));
            }
        }
    }
    None
}

/// SFU URLs that some members reach through `/sfu/get` (their transport also
/// names a `livekit_service_url`) and others through the homeserver (a bare
/// `url`). Not wrong, but each flow is its own connection to the same SFU.
fn split_flow_sfus(members: &[JoinedMembership]) -> Vec<String> {
    let mut flows: HashMap<&str, (bool, bool)> = HashMap::new();
    for member in members {
        let livekit = member
            .transports
            .iter()
            .find_map(|transport| match transport {
                RtcTransport::LiveKit(livekit) => Some(livekit),
                RtcTransport::Unsupported(_) => None,
            });
        let Some(livekit) = livekit else { continue };
        let Some(url) = livekit.url() else { continue };
        let seen = flows.entry(url).or_default();
        match livekit.auth_flow() {
            LiveKitAuthFlow::SfuGet { .. } => seen.0 = true,
            LiveKitAuthFlow::CsApi { .. } => seen.1 = true,
        }
    }
    flows
        .into_iter()
        .filter(|(_, (sfu_get, cs_api))| *sfu_get && *cs_api)
        .map(|(url, _)| url.to_owned())
        .collect()
}

#[cfg(test)]
mod tests;
