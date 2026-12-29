// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The call engine: one flat participant roster over N transport connections.
//!
//! The engine consumes the core's membership snapshots (the signalling truth
//! about who is in the call) and the call layer's raised hands and reactions,
//! and reconciles them with the media of a [`MediaPool`] — which owns the
//! MSC4195 connections and maps transport identities back to `member_id`s —
//! into the [`Participant`] roster, the tiles and the unified [`CallEvent`]
//! stream.
//!
//! The pool is driven from the engine's actor rather than running beside it,
//! so a member's join always lands on the roster before their media does, and
//! the roster and the event stream never disagree about it. Only the *own*
//! focus ending (adopted via [`CallEngine::adopt_own_connection`]) ends the
//! call; a peer focus is the pool's to reconnect.
//!
//! The roster is the whole call; joins, leaves, hands and reactions on the
//! event stream are only the changes made while we are in it, so the roster
//! we arrive to, and the hands already up in it, are never announced.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrix_rtc_call::{
    ConnectionLossReason, MediaStatusReporter, RaisedHand, ReceivedReaction, SignallingHealth,
};
use matrix_rtc_core::{DiscardedKey, JoinedMembership, LeaveReason};
use tokio::sync::{broadcast, mpsc, oneshot, watch};

use matrix_rtc_core::executor as rt;
use matrix_rtc_transport::pool::{
    MediaPool, OwnConnectionLoss, PoolConfig, PoolEvent, PoolMessage, RemoteTracks,
};
use matrix_rtc_transport::{
    ConnectionContext, ConnectionEvent, ConnectionState, FrameEncryptionState, LocalTrackHandle,
    MediaConstraints, MediaStreamKind, MediaTransport, PublishOptions, ReceiveStats,
    RemoteTrackHandle, ResolvedConnection, TransportConnection, TransportError,
};

use crate::event::{CallEvent, FrameEncryptionDiagnostic, SpeakingMember};
use crate::interruptions::Interruptions;
use crate::participant::{Participant, StreamState, UnableToDecrypt};
use crate::tile::{
    CallTile, DetailWindow, LocalState, TileId, TileRoster, Tiles, derive_tiles, window,
};

/// Capacity of the broadcast [`CallEvent`] channel. Subscribers that fall
/// further behind than this observe a `Lagged` error and miss events; they
/// should resynchronise from [`CallEngine::participants`].
const EVENT_CHANNEL_CAPACITY: usize = 256;

/// How long a member's frames must fail to decrypt, without a break, before
/// they are shown unable to decrypt, unless [`StabilityConfig::key_grace`]
/// says otherwise (034 C6). Senders switch to a new key 5 s
/// after sending it, and on matrix.org keys took up to 8 s to arrive, so a
/// rotation can drop frames for 3 s; that is not a fault to draw, and a grace
/// barely past it would flash the state for a split second.
pub const KEY_GRACE: Duration = Duration::from_secs(4);

/// How long a participant may be on an SFU without a membership we have
/// received, while our signalling is healthy, before it is listed as
/// unverified (spec 038 R25). Long enough for a membership that is only
/// propagating, of the same order as 034's fallback grace.
pub const UNVERIFIED_GRACE: Duration = Duration::from_secs(10);

/// What a member's video stream is asked for while we cannot decrypt it: kept
/// flowing at the lowest layer even when the host says it is not visible. A
/// host hides the video exactly when it shows the key error, and a paused
/// stream sends no frames, so a key that arrives later could never be seen to
/// work: the member would stay unable to decrypt until something else, such as
/// their unmuting, sent frames. A stream the host released (`enabled: false`)
/// is left as asked, and the receive switch (055) pauses it over the probe.
fn probe_undecryptable(
    kind: MediaStreamKind,
    constraints: MediaConstraints,
    undecryptable: bool,
) -> MediaConstraints {
    let video = matches!(kind, MediaStreamKind::Camera | MediaStreamKind::ScreenShare);
    if !undecryptable || !video || !constraints.enabled || constraints.visible {
        return constraints;
    }
    MediaConstraints {
        visible: true,
        detail: matrix_rtc_transport::VideoDetail::Quality(matrix_rtc_transport::QualityLimit::Low),
        ..constraints
    }
}

/// Why a remote member's media cannot be shown now: sent in clear at once, a
/// key failure only once it has lasted `grace`, and only while they publish
/// something. A member with no streams, such as a client that died without
/// leaving, has nothing to fail to decrypt, whatever key state it left behind.
fn unable_to_decrypt(
    member_id: &str,
    publishing: bool,
    grace: Duration,
    sent_in_clear: &HashSet<String>,
    undecryptable_since: &HashMap<String, rt::Instant>,
    encryption_states: &HashMap<String, FrameEncryptionState>,
) -> Option<UnableToDecrypt> {
    if sent_in_clear.contains(member_id) {
        return Some(UnableToDecrypt::NotEncrypted);
    }
    if !publishing {
        return None;
    }
    if undecryptable_since
        .get(member_id)
        .is_none_or(|since| since.elapsed() < grace)
    {
        return None;
    }
    match encryption_states.get(member_id) {
        Some(FrameEncryptionState::MissingKey) => Some(UnableToDecrypt::MissingKey),
        _ => Some(UnableToDecrypt::BadKey),
    }
}

/// How much the tile order (spec 002 R10, R11) and a tile's key failures
/// (034 C6) are damped. Configurable because the values are a product
/// decision, not a protocol one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StabilityConfig {
    /// Sustained voice before a member ranks as speaking; the tile flag is not delayed.
    pub promote: Duration,
    /// Silence before a speaking member stops ranking as one.
    pub demote: Duration,
    /// Reorders inside this window are delivered as one.
    pub coalesce: Duration,
    /// How long a member's frames must fail to decrypt, without a break,
    /// before they are shown unable to decrypt; [`KEY_GRACE`] by default.
    pub key_grace: Duration,
}

impl Default for StabilityConfig {
    fn default() -> Self {
        Self {
            // Symmetric: a longer demote than promote latches a tile at the
            // top of the order well after the speaker stopped, which reads as
            // a stuck UI rather than a damped one.
            promote: Duration::from_millis(1500),
            demote: Duration::from_millis(1500),
            coalesce: Duration::from_millis(300),
            key_grace: KEY_GRACE,
        }
    }
}

/// Raw speaking state of one member, with the generation of the hysteresis
/// timer that would make it effective (R10). A bump makes an older timer stale.
struct SpeakerState {
    raw: bool,
    generation: u64,
}

pub struct EngineConfig {
    /// Transport backends, in descending order of preference.
    pub transports: Vec<Arc<dyn MediaTransport>>,
    /// `member.id` of our own membership, used to flag the local participant.
    pub own_member_id: String,
    /// Call-scoped context passed to [`MediaTransport::prepare`].
    pub ctx: ConnectionContext,
    /// Connection key of the focus we publish on. The engine never opens this
    /// one itself — the caller establishes it (so join can fail fast) and
    /// hands it over via [`CallEngine::adopt_own_connection`].
    pub own_connection_key: Option<String>,
    /// The call layer's raised-hand snapshots
    /// (`RtcCall::subscribe_raised_hands`), merged onto the roster as
    /// [`Participant::hand_raised_at_ms`] and
    /// [`Participant::hand_raised_position`], and announced as
    /// [`CallEvent::HandRaised`] / [`CallEvent::HandLowered`] while we are in
    /// the call. `None` leaves every hand down.
    pub raised_hands: Option<watch::Receiver<Vec<RaisedHand>>>,
    /// The call layer's emoji reactions
    /// (`RtcCall::subscribe_reactions`),
    /// forwarded as [`CallEvent::Reaction`] for members on the roster while
    /// we are in the call. `None` reports no reactions.
    pub reactions: Option<broadcast::Receiver<ReceivedReaction>>,
    /// `RtcSession::subscribe_ended`: once `Some`, the engine ends the call
    /// and closes every connection, the own-focus one included.
    pub ended: Option<watch::Receiver<Option<LeaveReason>>>,
    /// The call's status (`RtcCall::media_status_reporter`), told when our
    /// media degrades, is lost or is shut down. `None` reports nothing.
    pub media_status: Option<MediaStatusReporter>,
    /// Damping of the tile order; see [`StabilityConfig`].
    pub stability: StabilityConfig,
    /// The client's signalling health (`RtcCall::subscribe_signalling_health`),
    /// copied into [`Interruptions::signalling`]. `None` reports it reachable.
    pub signalling: Option<watch::Receiver<SignallingHealth>>,
    /// Whether our membership has lapsed for the other members
    /// (`RtcCall::subscribe_own_membership_lapsed`, 034 R17): our
    /// publications are paused at the transport while it is. `None` relies
    /// on the snapshots alone.
    pub own_membership_lapsed: Option<watch::Receiver<bool>>,
    /// How long our own focus may stay unreachable before the call ends
    /// (034 R24); [`matrix_rtc_transport::pool::OWN_RECONNECT_BUDGET`] by
    /// default.
    pub own_reconnect_budget: Duration,
    /// Whether our media may move to a peer's focus while ours is down
    /// (034 R25): see [`PoolConfig::sfu_fallback`]. Our membership is
    /// republished naming it through [`Self::media_status`].
    pub sfu_fallback: bool,
}

/// Everything the engine can be told from outside its actor task.
enum ActorMessage {
    /// Take ownership of the caller-established own-focus connection.
    AdoptConnection {
        connection: Box<dyn TransportConnection>,
        events: mpsc::UnboundedReceiver<ConnectionEvent>,
        resolved: ResolvedConnection,
    },
    /// Take the own-focus handle unconnected and connect it.
    ConnectOwn {
        connection: Box<dyn TransportConnection>,
    },
    /// A media decryption key was imported for a transport identity.
    KeyImported {
        identity: String,
        key_index: u8,
    },
    KeyDiscarded(DiscardedKey),
    /// A local publication went up; the roster must show it and peers were
    /// already told by the transport. `muted` is the state it was published
    /// with, which the transport announced along with the track.
    LocalPublished {
        kind: MediaStreamKind,
        muted: bool,
        track: Arc<dyn LocalTrackHandle>,
    },
    /// A local retraction resolved at the transport; the roster must drop it.
    /// `track` identifies which publication was retracted, so a same-kind
    /// publish that landed while the retraction was in flight is not the one
    /// removed.
    LocalUnpublished {
        kind: MediaStreamKind,
        track: Arc<dyn LocalTrackHandle>,
    },
    SetLocalMuted {
        kind: MediaStreamKind,
        muted: bool,
        respond: oneshot::Sender<Result<(), TransportError>>,
    },
    /// Retract one of our own publications.
    Unpublish {
        kind: MediaStreamKind,
        respond: oneshot::Sender<Result<(), TransportError>>,
    },
    /// Publish a local track on the own-focus connection.
    Publish {
        options: PublishOptions,
        respond: oneshot::Sender<Result<Arc<dyn LocalTrackHandle>, TransportError>>,
    },
    /// Store new constraints for one stream; the pool debounces them.
    SetConstraints {
        member_id: String,
        kind: MediaStreamKind,
        constraints: MediaConstraints,
    },
    /// Whether remote video is received at all (055).
    SetReceiveVideo {
        receive: bool,
    },
    /// A hysteresis timer elapsed; apply if it is still the current one (R10).
    SpeakerTimer {
        member_id: String,
        generation: u64,
    },
    /// A member's key grace may have run out; the turn's sync reads it.
    KeyGrace,
    /// A participant's unverified grace may have run out; the turn's sync
    /// reads it (spec 038 R25).
    UnverifiedGrace,
    /// The coalesce window closed; publish the new order if it is still the
    /// current window (R11).
    FlushReorder {
        generation: u64,
    },
    /// Which tiles get full records; see [`CallEngine::set_detail_window`].
    SetDetailWindow(DetailWindow),
    /// Rank only above this many tiles; see [`CallEngine::set_ranking_threshold`].
    SetRankingThreshold(u32),
    /// Close every pooled connection and stop.
    Shutdown {
        ack: oneshot::Sender<()>,
    },
}

/// A cheap, cloneable handle for feeding the engine from other components
/// (e.g. a key bridge reporting imports), without owning the engine.
#[derive(Clone)]
pub struct EngineHandle {
    messages: mpsc::UnboundedSender<ActorMessage>,
}

impl EngineHandle {
    /// See [`CallEngine::notify_key_imported`]. No-op once the engine is gone.
    pub fn notify_key_imported(&self, identity: impl Into<String>, key_index: u8) {
        let _ = self.messages.send(ActorMessage::KeyImported {
            identity: identity.into(),
            key_index,
        });
    }

    /// See [`CallEngine::notify_key_discarded`]. No-op once the engine is gone.
    pub fn notify_key_discarded(&self, report: DiscardedKey) {
        let _ = self.messages.send(ActorMessage::KeyDiscarded(report));
    }
}

/// One MatrixRTC call as a flat set of participants with media streams.
///
/// Created per joined slot; dropping the engine stops its background task
/// (pooled connections then disconnect as they are dropped — call
/// [`CallEngine::shutdown`] first for an orderly close).
pub struct CallEngine {
    messages: mpsc::UnboundedSender<ActorMessage>,
    events_tx: broadcast::Sender<CallEvent>,
    /// The receiver created with the channel, handed to the first
    /// [`Self::subscribe_events`]; see there.
    first_events_rx: Mutex<Option<broadcast::Receiver<CallEvent>>>,
    participants_rx: watch::Receiver<Vec<Participant>>,
    tiles_rx: watch::Receiver<TileRoster>,
    local_rx: watch::Receiver<Option<LocalState>>,
    interruptions_rx: watch::Receiver<Interruptions>,
    unverified_rx: watch::Receiver<Vec<String>>,
    tracks: RemoteTracks,
    /// The last [`Self::set_receive_video`], for [`Self::receives_video`].
    receive_video: AtomicBool,
    task: rt::JoinHandle<()>,
}

impl Drop for CallEngine {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl CallEngine {
    /// Start the engine over the core's membership snapshot channel
    /// (`RtcSession::subscribe_membership_snapshots`). The current snapshot is
    /// applied immediately.
    ///
    /// Must be called within a tokio runtime off `wasm32` (spawns the actor
    /// task, which is `Send` there — no `LocalSet` needed). On `wasm32` the
    /// actor runs on the JS microtask queue via `spawn_local`.
    pub fn new(
        config: EngineConfig,
        memberships: watch::Receiver<Vec<JoinedMembership>>,
    ) -> CallEngine {
        let (messages_tx, messages_rx) = mpsc::unbounded_channel();
        let (events_tx, first_events_rx) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        let (participants_tx, participants_rx) = watch::channel(Vec::new());
        let (tiles_tx, tiles_rx) = watch::channel(TileRoster::default());
        let (local_tx, local_rx) = watch::channel(None);
        let own_connection_key = config.own_connection_key.clone();
        let (pool, pool_inbox) = MediaPool::new(PoolConfig {
            transports: config.transports,
            ctx: config.ctx,
            own_connection_key: config.own_connection_key,
            own_reconnect_budget: config.own_reconnect_budget,
            sfu_fallback: config.sfu_fallback,
        });
        let tracks = pool.remote_tracks();
        // Present from the first value: our own SFU before our tile exists.
        let (unverified_tx, unverified_rx) = watch::channel(Vec::new());
        let (interruptions_tx, interruptions_rx) = watch::channel(Interruptions {
            own_media: pool.own_connection_state(),
            ..Interruptions::default()
        });

        let actor = Actor {
            pool,
            own_connection_key,
            media_status: config.media_status,
            own_member_id: config.own_member_id,
            events_tx: events_tx.clone(),
            participants_tx,
            tiles_tx,
            local_tx,
            interruptions_tx,
            unverified_tx,
            signalling: SignallingHealth::Reachable,
            core_lapsed: false,
            observed_lapse: false,
            window: DetailWindow::default(),
            ranking_threshold: 0,
            speaking: HashSet::new(),
            speakers: HashMap::new(),
            last_spoke: HashMap::new(),
            speech_seq: 0,
            last_order: Vec::new(),
            pending_reorder: None,
            reorder_generation: 0,
            stability: config.stability,
            messages_tx: messages_tx.clone(),
            roster: Vec::new(),
            local_tracks: HashMap::new(),
            encryption_states: HashMap::new(),
            undecryptable_since: HashMap::new(),
            unmapped_since: HashMap::new(),
            host_constraints: HashMap::new(),
            sent_in_clear: HashSet::new(),
            installed_keys: HashMap::new(),
            raised_hands: Vec::new(),
            arrived: false,
            ended: false,
        };
        let task = rt::spawn(actor.run(
            memberships,
            messages_rx,
            pool_inbox,
            ActorInputs {
                raised_hands: config.raised_hands,
                reactions: config.reactions,
                ended: config.ended,
                signalling: config.signalling,
                lapsed: config.own_membership_lapsed,
            },
        ));

        CallEngine {
            messages: messages_tx,
            events_tx,
            first_events_rx: Mutex::new(Some(first_events_rx)),
            participants_rx,
            tiles_rx,
            local_rx,
            interruptions_rx,
            unverified_rx,
            tracks,
            receive_video: AtomicBool::new(true),
            task,
        }
    }

    /// A cloneable handle for feeding the engine from other components.
    pub fn handle(&self) -> EngineHandle {
        EngineHandle {
            messages: self.messages.clone(),
        }
    }

    /// Subscribe to the unified call event stream.
    ///
    /// The first subscriber sees every event since the engine was created
    /// (up to the channel capacity, past which it reads `Lagged`); later ones
    /// see events from their subscription on. Hosts emit events before they
    /// get to subscribe — the held-key replay surfaces `KeyImported`s while
    /// media is still connecting — so a plain broadcast subscription would
    /// make each host's correctness depend on its call order.
    pub fn subscribe_events(&self) -> broadcast::Receiver<CallEvent> {
        self.first_events_rx
            .lock()
            .expect("engine first-receiver mutex poisoned")
            .take()
            .unwrap_or_else(|| self.events_tx.subscribe())
    }

    /// The current participant roster.
    pub fn participants(&self) -> Vec<Participant> {
        self.participants_rx.borrow().clone()
    }

    /// Watch the participant roster; the receiver always holds the latest
    /// snapshot.
    pub fn subscribe_participants(&self) -> watch::Receiver<Vec<Participant>> {
        self.participants_rx.clone()
    }

    /// The tile roster: every remote tile in rank order, with full records for
    /// the declared detail window. See [`TileRoster`].
    pub fn tiles(&self) -> TileRoster {
        self.tiles_rx.borrow().clone()
    }

    /// Watch the tile roster; the receiver always holds the latest snapshot.
    pub fn subscribe_tiles(&self) -> watch::Receiver<TileRoster> {
        self.tiles_rx.clone()
    }

    /// Our own tile and screen-sharing state, beside the roster. `None` until
    /// our own membership is on the roster.
    pub fn local_state(&self) -> Option<LocalState> {
        self.local_rx.borrow().clone()
    }

    /// Watch our local state.
    pub fn subscribe_local_state(&self) -> watch::Receiver<Option<LocalState>> {
        self.local_rx.clone()
    }

    /// What is interrupting the call now, cause by cause (034 R38).
    pub fn interruptions(&self) -> Interruptions {
        self.interruptions_rx.borrow().clone()
    }

    /// Watch [`Self::interruptions`]. For any one change it moves after the
    /// participants, tiles and local state, so a reader woken by it reads
    /// those already agreeing with it.
    pub fn subscribe_interruptions(&self) -> watch::Receiver<Interruptions> {
        self.interruptions_rx.clone()
    }

    /// Participants on an SFU whose membership we have not received, by
    /// transport identity, sorted (spec 038 R25): each one unmapped for
    /// [`UNVERIFIED_GRACE`] while our signalling is healthy. Kept apart from
    /// [`Self::interruptions`], which a healthy call leaves empty; while
    /// signalling is not healthy, they are an interruption cause instead
    /// (034 R16) and this is empty.
    pub fn unverified_participants(&self) -> Vec<String> {
        self.unverified_rx.borrow().clone()
    }

    /// Watch [`Self::unverified_participants`].
    pub fn subscribe_unverified_participants(&self) -> watch::Receiver<Vec<String>> {
        self.unverified_rx.clone()
    }

    /// Declare which tiles get full records: ranks `[offset, offset + len)`
    /// plus `also`, wherever those rank. The default is everything. Declare
    /// what you compose, not what is visible.
    pub fn set_detail_window(&self, offset: u32, len: u32, also: impl IntoIterator<Item = TileId>) {
        let _ = self
            .messages
            .send(ActorMessage::SetDetailWindow(DetailWindow {
                offset,
                len,
                also: also.into_iter().collect(),
            }));
    }

    /// Rank tiles by what members are doing only when there are more than
    /// `tiles` remote tiles; at or below it they keep join order, heroes
    /// first, so a small call does not shuffle. A hint, not a layout
    /// contract: what fits on screen is a good value (1 in spotlight).
    /// Default 0: always rank.
    pub fn set_ranking_threshold(&self, tiles: u32) {
        let _ = self.messages.send(ActorMessage::SetRankingThreshold(tiles));
    }

    /// Hand the engine our own focus's handle before it is connected: the
    /// engine connects it, and reconnects it whenever it is lost, within the
    /// reconnect budget (034 R24). The call status stays connecting until it
    /// is first up; publications made meanwhile go out once it is.
    pub fn connect_own(&self, connection: Box<dyn TransportConnection>) {
        let _ = self.messages.send(ActorMessage::ConnectOwn { connection });
    }

    /// Hand the caller-established own-focus connection to the engine, which
    /// consumes its events and owns its lifetime from here (except closing —
    /// the caller keeps that, so a clean leave can report the close result).
    /// `resolved` is what the token it was connected with is for, so no peer
    /// leading to the same connection opens a second one (067 R1).
    pub fn adopt_own_connection(
        &self,
        connection: Box<dyn TransportConnection>,
        events: mpsc::UnboundedReceiver<ConnectionEvent>,
        resolved: ResolvedConnection,
    ) {
        let _ = self.messages.send(ActorMessage::AdoptConnection {
            connection,
            events,
            resolved,
        });
    }

    /// Report that a media decryption key for `identity` was imported, so the
    /// engine can surface [`CallEvent::KeyImported`] against the right member.
    pub fn notify_key_imported(&self, identity: impl Into<String>, key_index: u8) {
        let _ = self.messages.send(ActorMessage::KeyImported {
            identity: identity.into(),
            key_index,
        });
    }

    /// Report that a media key was refused, so the engine can surface
    /// [`CallEvent::KeyDiscarded`] with the reason.
    ///
    /// Keyed by `member_id` rather than a transport identity: the core refuses a
    /// key before any identity derivation applies to it, and a refused key may
    /// well name a member the transport has never seen.
    pub fn notify_key_discarded(&self, report: DiscardedKey) {
        let _ = self.messages.send(ActorMessage::KeyDiscarded(report));
    }

    /// Publish a local track on the own-focus connection (see
    /// [`PublishOptions`]); push captured frames into the returned handle.
    /// Fails while that connection is not up.
    pub async fn publish(
        &self,
        options: PublishOptions,
    ) -> Result<Arc<dyn LocalTrackHandle>, TransportError> {
        let (respond, response) = oneshot::channel();
        self.messages
            .send(ActorMessage::Publish { options, respond })
            .map_err(|_| TransportError::Closed("the engine is gone".into()))?;
        response
            .await
            .map_err(|_| TransportError::Closed("the engine is gone".into()))?
    }

    /// Mute or unmute one of our own publications.
    ///
    /// Peers are told, so their UI can show it — which is the difference
    /// between a muted sender and one that has simply stopped sending. The
    /// roster and the event stream are updated too, so a host can render its own
    /// state from the same source it renders everyone else's rather than
    /// shadowing it separately.
    ///
    /// Errors if nothing of that kind is published.
    pub async fn set_local_muted(
        &self,
        kind: MediaStreamKind,
        muted: bool,
    ) -> Result<(), TransportError> {
        let (respond, response) = oneshot::channel();
        self.messages
            .send(ActorMessage::SetLocalMuted {
                kind,
                muted,
                respond,
            })
            .map_err(|_| TransportError::Closed("the engine is gone".into()))?;
        response
            .await
            .map_err(|_| TransportError::Closed("the engine is gone".into()))?
    }

    /// Retract one of our own publications at the transport.
    ///
    /// Where a mute keeps the publication up so peers can tell a deliberate
    /// off from a wedged sender, unpublish removes it: peers drop the stream
    /// (their transport reports it removed) instead of rendering an empty
    /// tile — what a stopped screen share needs, since a screen has no "off"
    /// state worth showing. On success the own roster entry drops the stream
    /// and [`CallEvent::StreamStopped`] is emitted, and the handle obtained
    /// from [`CallEngine::publish`] is dead: `capture_*` calls on it error.
    ///
    /// On failure the publication stays on the roster and stays usable
    /// (mute, capture, retry this call): the retraction can fail while the
    /// room is live, and dropping local state then would leave a still-live
    /// publication nothing can retract. Errors if nothing of that kind is
    /// published.
    pub async fn unpublish(&self, kind: MediaStreamKind) -> Result<(), TransportError> {
        let (respond, response) = oneshot::channel();
        self.messages
            .send(ActorMessage::Unpublish { kind, respond })
            .map_err(|_| TransportError::Closed("the engine is gone".into()))?;
        response
            .await
            .map_err(|_| TransportError::Closed("the engine is gone".into()))?
    }

    /// Set the subscription constraints for one stream of one participant.
    ///
    /// Applied after a short debounce (rapid changes coalesce, e.g. while
    /// scrolling a participant grid) and re-applied automatically whenever
    /// the stream (re)appears. Constraints are keyed by membership: they die
    /// when the member leaves.
    pub fn set_constraints(
        &self,
        member_id: impl Into<String>,
        kind: MediaStreamKind,
        constraints: MediaConstraints,
    ) {
        let _ = self.messages.send(ActorMessage::SetConstraints {
            member_id: member_id.into(),
            kind,
            constraints,
        });
    }

    /// Whether other members' video is received (055). `false` pauses every
    /// remote camera and screen share, on every connection, current and
    /// future, whatever their own constraints say, and leaves video published
    /// from then on unsubscribed; audio is untouched. Applied at once, without
    /// the constraints debounce, and held for the life of the engine through
    /// reconnects and SFU fallback. `true` restores each stream's own
    /// constraints. Ordered with [`Self::set_constraints`] on the same queue.
    pub fn set_receive_video(&self, receive: bool) {
        self.receive_video.store(receive, Ordering::Release);
        let _ = self
            .messages
            .send(ActorMessage::SetReceiveVideo { receive });
    }

    /// Whether other members' video is received: the last
    /// [`Self::set_receive_video`], `true` until the first.
    pub fn receives_video(&self) -> bool {
        self.receive_video.load(Ordering::Acquire)
    }

    /// The handle for a participant's subscribed stream, to open frame
    /// streams from. `None` while no such stream is up (see
    /// [`CallEvent::StreamStarted`] / [`CallEvent::StreamStopped`]).
    pub fn remote_track(
        &self,
        member_id: &str,
        kind: MediaStreamKind,
    ) -> Option<Arc<dyn RemoteTrackHandle>> {
        self.tracks.get(member_id, kind)
    }

    /// Receive-side RTP counters for a participant's stream.
    ///
    /// `None` while no such stream is subscribed, or when the transport
    /// reports no counters. Because the receive path emits frames whether or
    /// not RTP arrives, this is how a caller distinguishes "nothing is
    /// arriving" from "arriving but not decoding" — sample twice and compare,
    /// the fields are cumulative totals. See [`ReceiveStats`].
    pub async fn receive_stats(
        &self,
        member_id: &str,
        kind: MediaStreamKind,
    ) -> Option<ReceiveStats> {
        // `remote_track` hands back an owned `Arc`, so the track-map lock is
        // released before the transport's (potentially slow) stats round trip.
        let track = self.remote_track(member_id, kind)?;
        track.receive_stats().await
    }

    /// [`CallEngine::receive_stats`] for many streams at once.
    ///
    /// One entry per element of `streams`, in the same order — `None` under
    /// the same conditions as the single call. The track map is locked once,
    /// for the lookups only; the transports' stats round trips then run
    /// concurrently, so a batch costs about one collection rather than one
    /// per stream. Bound the request to what is drawn (contract C12) and call
    /// this once per sample.
    pub async fn receive_stats_for(
        &self,
        streams: &[(String, MediaStreamKind)],
    ) -> Vec<Option<ReceiveStats>> {
        if streams.is_empty() {
            return Vec::new();
        }
        let tracks = self.tracks.get_many(streams);
        // Unbounded on purpose: libwebrtc serialises stats collection on its
        // own thread. `futures_util::stream::iter(..).buffered(n)` is the
        // drop-in if a call size ever makes that a problem.
        futures_util::future::join_all(tracks.into_iter().map(|track| async move {
            match track {
                Some(track) => track.receive_stats().await,
                None => None,
            }
        }))
        .await
    }

    /// Close every pooled peer-focus connection, and report media detached to
    /// the call's status. The adopted own-focus connection is not closed here — its owner (the
    /// caller of [`CallEngine::adopt_own_connection`]) closes it and gets the
    /// result. Resolves once the engine has processed the shutdown.
    pub async fn shutdown(&self) {
        let (ack, done) = oneshot::channel();
        if self.messages.send(ActorMessage::Shutdown { ack }).is_ok() {
            let _ = done.await;
        }
    }
}

struct Actor {
    /// The call's media connections, and the identity mapping over them.
    pool: MediaPool,
    /// The focus we publish on, if any.
    own_connection_key: Option<String>,
    media_status: Option<MediaStatusReporter>,
    own_member_id: String,
    events_tx: broadcast::Sender<CallEvent>,
    participants_tx: watch::Sender<Vec<Participant>>,
    tiles_tx: watch::Sender<TileRoster>,
    local_tx: watch::Sender<Option<LocalState>>,
    interruptions_tx: watch::Sender<Interruptions>,
    /// See [`CallEngine::unverified_participants`].
    unverified_tx: watch::Sender<Vec<String>>,
    /// Copied into the interruptions record.
    signalling: SignallingHealth,
    /// The core's prediction that our membership has lapsed (034 R17).
    core_lapsed: bool,
    /// A snapshot without us arrived after we had arrived, while the call is
    /// live: the lapse observed, which beats the prediction.
    observed_lapse: bool,
    /// Which tiles get full records. Defaults to everything.
    window: DetailWindow,
    /// At or below this many remote tiles, activity does not reorder them.
    /// 0 always ranks.
    ranking_threshold: u32,
    /// Members currently counted as speaking for the order — the damped set
    /// the ranking reads (R10). `speakers` holds the raw state driving it,
    /// which is what a tile's own `speaking` flag reports (R11).
    speaking: HashSet<String>,
    /// Raw speaking state per member and its in-flight timer's generation.
    speakers: HashMap<String, SpeakerState>,
    /// When each member last stopped counting as speaking, as a sequence
    /// number from `speech_seq`: higher is more recent. Ranks a former
    /// speaker ahead of quieter tiles in the same band (R8).
    last_spoke: HashMap<String, u64>,
    speech_seq: u64,
    /// The tile order consumers were last given (R11). Departed ids leave it
    /// at once; the new order replaces it when the coalesce window closes.
    last_order: Vec<TileId>,
    /// Generation of the open coalesce window, if one is open.
    pending_reorder: Option<u64>,
    reorder_generation: u64,
    stability: StabilityConfig,
    /// Handed to publishes and timers so everything funnels into the same
    /// mailbox.
    messages_tx: mpsc::UnboundedSender<ActorMessage>,
    roster: Vec<Participant>,
    /// Last frame-encryption state reported per member.
    ///
    /// Only so the log line can name the transition. A bare "is MissingKey"
    /// cannot be read: a momentary drop during a rotation and a permanent failure
    /// produce the same line, and only the previous state separates them.
    encryption_states: HashMap<String, FrameEncryptionState>,
    /// Since when each member's frames have failed without a break; shown
    /// unable to decrypt once that is `stability.key_grace` old.
    undecryptable_since: HashMap<String, rt::Instant>,
    /// When each transport identity mapping to no membership was first seen
    /// so (spec 038 R25).
    unmapped_since: HashMap<String, rt::Instant>,
    /// The constraints the host last set per stream, before
    /// [`probe_undecryptable`] adjusts them for a member we cannot decrypt.
    host_constraints: HashMap<(String, MediaStreamKind), MediaConstraints>,
    /// Members who published a track declared unencrypted, which the
    /// transport refused (034 C6); until they leave.
    sent_in_clear: HashSet<String>,
    /// Our own live publications, so a mute can reach the transport and the
    /// roster can be corrected in one place, and so a membership landing after
    /// them can be seeded from them.
    local_tracks: HashMap<MediaStreamKind, LocalPublication>,
    /// Key indices installed per member, in the order they were imported.
    ///
    /// Kept so a frame-encryption failure can say whether *any* key reached this
    /// participant. Without it a `MissingKey` is unattributable from outside: a
    /// key that never arrived and a rotation still in flight look identical.
    installed_keys: HashMap<String, Vec<u8>>,
    /// The raised hands as the core last reported them, oldest first: its
    /// order is the queue that [`Participant::hand_raised_position`] numbers.
    /// Kept for members not yet on the roster too: the core learns of a hand
    /// and of the membership it belongs to through different channels, and a
    /// hand that arrives first must not be lost.
    raised_hands: Vec<RaisedHand>,
    /// Whether a snapshot has held our own membership yet. The roster we
    /// find on arrival was there before us and is not news; every change
    /// after it is, through a lapse of our own membership too (034 R16): a
    /// member who joined while our homeserver was unreachable arrives in the
    /// catch-up set and is announced then. Our own entry is never announced.
    arrived: bool,
    ended: bool,
}

/// What the actor follows besides the memberships and its own mailboxes,
/// each optional (see [`EngineConfig`]).
struct ActorInputs {
    raised_hands: Option<watch::Receiver<Vec<RaisedHand>>>,
    reactions: Option<broadcast::Receiver<ReceivedReaction>>,
    ended: Option<watch::Receiver<Option<LeaveReason>>>,
    signalling: Option<watch::Receiver<SignallingHealth>>,
    lapsed: Option<watch::Receiver<bool>>,
}

/// One of our own live publications.
///
/// The mute state is kept here rather than read back from the handle:
/// [`LocalTrackHandle`] cannot be asked, and it is needed to seed our roster
/// entry when our membership lands after the publish.
struct LocalPublication {
    track: Arc<dyn LocalTrackHandle>,
    /// The user's mute: what the roster shows.
    muted: bool,
    /// What the transport was last told: the user's mute, or the lapse's
    /// pause on top of it (034 R17).
    applied_muted: bool,
}

/// Waits for the raised-hands watch to change; never resolves when there is
/// no such channel, so the `select!` branch simply never fires.
async fn hands_changed(
    hands: &mut Option<watch::Receiver<Vec<RaisedHand>>>,
) -> Result<(), watch::error::RecvError> {
    match hands {
        Some(hands) => hands.changed().await,
        None => std::future::pending().await,
    }
}

/// The next value of an optional watch; `None` once its sender is gone.
/// Never resolves without a receiver.
async fn watch_changed<T: Clone>(receiver: &mut Option<watch::Receiver<T>>) -> Option<T> {
    let Some(receiver) = receiver else {
        return std::future::pending().await;
    };
    receiver.changed().await.ok()?;
    Some(receiver.borrow_and_update().clone())
}

/// Resolves once the participation has ended; `None` once the channel closes.
/// Never resolves when there is no channel.
async fn participation_ended(
    ended: &mut Option<watch::Receiver<Option<LeaveReason>>>,
) -> Option<LeaveReason> {
    let Some(ended) = ended else {
        return std::future::pending().await;
    };
    let reason = ended.wait_for(Option::is_some).await.ok()?;
    reason.clone()
}

/// The next reaction, skipping over any the receiver lagged past; `None`
/// once the channel is closed. Never resolves when there is no channel.
async fn next_reaction(
    reactions: &mut Option<broadcast::Receiver<ReceivedReaction>>,
) -> Option<ReceivedReaction> {
    let Some(reactions) = reactions else {
        return std::future::pending().await;
    };
    loop {
        match reactions.recv().await {
            Ok(reaction) => return Some(reaction),
            // A reaction is a three-second visual; the ones we fell behind on
            // are not worth showing late.
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                log::debug!("skipped {skipped} reaction(s) the engine fell behind on");
            }
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

impl Actor {
    async fn run(
        mut self,
        mut memberships: watch::Receiver<Vec<JoinedMembership>>,
        mut messages: mpsc::UnboundedReceiver<ActorMessage>,
        mut pool_inbox: mpsc::UnboundedReceiver<PoolMessage>,
        inputs: ActorInputs,
    ) {
        let ActorInputs {
            mut raised_hands,
            mut reactions,
            mut ended,
            mut signalling,
            mut lapsed,
        } = inputs;
        // The watch channels always have a value; start from it.
        if let Some(signalling) = signalling.as_mut() {
            let health = *signalling.borrow_and_update();
            self.set_signalling(health);
        }
        if let Some(lapsed) = lapsed.as_mut() {
            self.core_lapsed = *lapsed.borrow_and_update();
        }
        let initial = memberships.borrow_and_update().clone();
        self.apply_snapshot(initial);
        if let Some(hands) = raised_hands.as_mut() {
            let initial = hands.borrow_and_update().clone();
            self.apply_raised_hands(initial, false);
        }

        self.sync_media_state();
        let mut memberships_open = true;
        loop {
            tokio::select! {
                changed = watch_changed(&mut signalling) => match changed {
                    Some(health) => self.set_signalling(health),
                    None => signalling = None,
                },
                changed = watch_changed(&mut lapsed) => match changed {
                    Some(core_lapsed) => self.core_lapsed = core_lapsed,
                    None => lapsed = None,
                },
                changed = memberships.changed(), if memberships_open => match changed {
                    Ok(()) => {
                        let snapshot = memberships.borrow_and_update().clone();
                        self.apply_snapshot(snapshot);
                    }
                    // The core session is gone; media may outlive it briefly,
                    // so keep serving connection events.
                    Err(_) => memberships_open = false,
                },
                changed = hands_changed(&mut raised_hands) => match changed {
                    Ok(()) => {
                        let snapshot = raised_hands
                            .as_mut()
                            .map(|hands| hands.borrow_and_update().clone())
                            .unwrap_or_default();
                        self.apply_raised_hands(snapshot, true);
                    }
                    Err(_) => raised_hands = None,
                },
                reaction = next_reaction(&mut reactions) => match reaction {
                    Some(reaction) => self.apply_reaction(reaction),
                    None => reactions = None,
                },
                left = participation_ended(&mut ended) => {
                    ended = None;
                    if let Some(reason) = left {
                        self.end_on_leave(reason).await;
                    }
                }
                // Never closes: the pool holds a sender for its own timers.
                Some(message) = pool_inbox.recv() => {
                    let events = self.pool.handle(message);
                    self.apply_pool_events(events);
                }
                message = messages.recv() => match message {
                    Some(ActorMessage::Shutdown { ack }) => {
                        if let Some(status) = &self.media_status {
                            status.detached();
                        }
                        self.end();
                        let _ = ack.send(());
                        break;
                    }
                    Some(message) => self.handle_message(message),
                    // All senders gone: the engine handle was dropped.
                    None => break,
                },
            }
            self.sync_media_state();
        }
    }

    // ---- interruptions -----------------------------------------------------

    /// Whether our membership has lapsed, predicted or observed (034 R17).
    fn lapsed(&self) -> bool {
        (self.core_lapsed || self.observed_lapse) && !self.ended
    }

    /// Brings what every change can move into line, once per actor turn: each
    /// roster entry's connection and decryptability, the pause of our
    /// publications, and last the interruptions record, so it never runs
    /// ahead of the roster and tiles it describes (034 R38).
    fn sync_media_state(&mut self) {
        let own_media = self.pool.own_connection_state();
        let mut changed = false;
        for participant in &mut self.roster {
            let (connection, unable_to_decrypt) = if participant.is_local {
                (own_media, None)
            } else {
                (
                    self.pool
                        .member_connection(&participant.member_id)
                        .unwrap_or_default(),
                    unable_to_decrypt(
                        &participant.member_id,
                        !participant.streams.is_empty(),
                        self.stability.key_grace,
                        &self.sent_in_clear,
                        &self.undecryptable_since,
                        &self.encryption_states,
                    ),
                )
            };
            if participant.connection != connection
                || participant.unable_to_decrypt != unable_to_decrypt
            {
                participant.connection = connection;
                participant.unable_to_decrypt = unable_to_decrypt;
                changed = true;
            }
        }
        if changed {
            self.publish_roster();
        }
        self.apply_pause();

        let remote = || self.roster.iter().filter(|p| !p.is_local);
        let mut record = Interruptions {
            signalling: self.signalling,
            own_membership_lapsed: self.lapsed(),
            own_media,
            members_reconnecting: remote()
                .filter(|p| p.connection == ConnectionState::Reconnecting)
                .map(|p| p.member_id.clone())
                .collect(),
            members_unreachable: remote()
                .filter(|p| p.connection == ConnectionState::Unreachable)
                .map(|p| p.member_id.clone())
                .collect(),
            unable_to_decrypt: remote()
                .filter(|p| p.unable_to_decrypt.is_some())
                .map(|p| p.member_id.clone())
                .collect(),
            unmappable: Vec::new(),
        };
        let unverified = self.split_unmapped(&mut record);
        record.members_reconnecting.sort();
        record.members_unreachable.sort();
        record.unable_to_decrypt.sort();
        self.interruptions_tx.send_if_modified(|current| {
            if *current == record {
                return false;
            }
            log::info!("interruptions: {record:?}");
            *current = record;
            true
        });
        self.unverified_tx.send_if_modified(|current| {
            if *current == unverified {
                return false;
            }
            log::info!("unverified participants: {unverified:?}");
            *current = unverified;
            true
        });
    }

    /// Splits the participants mapping to no membership (spec 038 R25):
    /// while signalling is healthy, those unmapped for [`UNVERIFIED_GRACE`]
    /// are returned as unverified and the interruption record holds none;
    /// otherwise every one is an interruption cause (034 R16) and none is
    /// unverified. Arms a wake-up for each newly unmapped participant.
    fn split_unmapped(&mut self, record: &mut Interruptions) -> Vec<String> {
        let unmapped = self.pool.unmappable();
        let now = rt::Instant::now();
        self.unmapped_since
            .retain(|identity, _| unmapped.contains(identity));
        for identity in &unmapped {
            if !self.unmapped_since.contains_key(identity) {
                self.unmapped_since.insert(identity.clone(), now);
                let messages = self.messages_tx.clone();
                rt::spawn(async move {
                    rt::sleep(UNVERIFIED_GRACE).await;
                    let _ = messages.send(ActorMessage::UnverifiedGrace);
                });
            }
        }
        if self.signalling != SignallingHealth::Reachable {
            record.unmappable = unmapped;
            return Vec::new();
        }
        unmapped
            .into_iter()
            .filter(|identity| {
                self.unmapped_since
                    .get(identity)
                    .is_some_and(|since| now.duration_since(*since) >= UNVERIFIED_GRACE)
            })
            .collect()
    }

    /// While our membership has lapsed, every publication is muted at the
    /// transport, peers having dropped us: the user's own mute is kept apart
    /// in `LocalPublication::muted`, so the roster never moves and a track
    /// comes back unmuted only if the user had not muted it (034 R17).
    fn apply_pause(&mut self) {
        let paused = self.lapsed();
        for (kind, publication) in &mut self.local_tracks {
            let effective = publication.muted || paused;
            if publication.applied_muted == effective {
                continue;
            }
            match publication.track.set_muted(effective) {
                Ok(()) => {
                    log::info!(
                        "{kind:?} {} at the transport ({})",
                        if effective { "paused" } else { "resumed" },
                        if paused {
                            "our membership lapsed"
                        } else {
                            "our membership is back"
                        },
                    );
                    publication.applied_muted = effective;
                }
                Err(error) => log::warn!("could not pause/resume {kind:?}: {error}"),
            }
        }
    }

    fn handle_message(&mut self, message: ActorMessage) {
        match message {
            ActorMessage::AdoptConnection {
                connection,
                events,
                resolved,
            } => {
                let events = self.pool.adopt_own_connection(connection, events, resolved);
                self.apply_pool_events(events);
            }
            ActorMessage::ConnectOwn { connection } => {
                let events = self.pool.connect_own(connection);
                self.apply_pool_events(events);
            }
            ActorMessage::KeyImported {
                identity,
                key_index,
            } => {
                let events = self.pool.key_imported(identity, key_index);
                self.apply_pool_events(events);
            }
            ActorMessage::KeyDiscarded(report) => {
                log::warn!(
                    "media key index {:?} for member {} refused: {} (from {}/{})",
                    report.key_index,
                    report.member_id,
                    report.reason,
                    report.sender_user_id.as_deref().unwrap_or("<unattributed>"),
                    report.sender_device_id.as_deref().unwrap_or("<unknown>"),
                );
                self.emit(CallEvent::KeyDiscarded {
                    member_id: report.member_id,
                    key_index: report.key_index,
                    sender_user_id: report.sender_user_id,
                    sender_device_id: report.sender_device_id,
                    reason: report.reason,
                });
            }
            ActorMessage::Publish { options, respond } => {
                // Local tracks always go to the focus we announced in our
                // membership — that is where peers subscribe to us. While it
                // is down the handle takes them, and they go out once it is up.
                match self.pool.own_handle() {
                    Some(connection) => {
                        // The publish itself is awaited off-actor so a slow SFU
                        // does not stall every other message; the actor learns
                        // the outcome through `LocalPublished`, which is what
                        // puts the stream on our own roster entry. Without that
                        // a host sees no event for its own microphone and has to
                        // shadow the state to render itself truthfully.
                        let kind = options.kind;
                        let muted = options.muted;
                        let messages = self.messages_tx.clone();
                        rt::spawn(async move {
                            let outcome = connection.publish(options).await;
                            if let Ok(track) = &outcome {
                                let _ = messages.send(ActorMessage::LocalPublished {
                                    kind,
                                    muted,
                                    track: Arc::clone(track),
                                });
                            }
                            let _ = respond.send(outcome);
                        });
                    }
                    None => {
                        let _ = respond.send(Err(TransportError::Closed(
                            "the own-focus connection is not up".into(),
                        )));
                    }
                }
            }
            ActorMessage::LocalPublished { kind, muted, track } => {
                self.local_tracks.insert(
                    kind,
                    LocalPublication {
                        track,
                        muted,
                        applied_muted: muted,
                    },
                );
                let own_member_id = self.own_member_id.clone();
                self.add_local_stream(&own_member_id, kind);
            }
            ActorMessage::SetLocalMuted {
                kind,
                muted,
                respond,
            } => {
                // A mute set while paused holds, and only reaches the
                // transport once the pause would not override it (034 R17).
                let paused = self.lapsed();
                let outcome = match self.local_tracks.get(&kind) {
                    Some(publication) => publication.track.set_muted(muted || paused),
                    None => Err(TransportError::Unsupported(format!(
                        "nothing of kind {kind:?} is published locally"
                    ))),
                };
                if outcome.is_ok() {
                    // Remembered, not just pushed at the roster: peers have
                    // been told, and our roster entry may not exist yet (or may
                    // be rebuilt later), in which case this is the only record
                    // `add_member` can seed it from.
                    if let Some(publication) = self.local_tracks.get_mut(&kind) {
                        publication.muted = muted;
                        publication.applied_muted = muted || paused;
                    }
                    let own_member_id = self.own_member_id.clone();
                    self.set_member_muted(&own_member_id, kind, muted);
                }
                let _ = respond.send(outcome);
            }
            ActorMessage::Unpublish { kind, respond } => {
                let Some(publication) = self.local_tracks.get(&kind) else {
                    let _ = respond.send(Err(TransportError::Unsupported(format!(
                        "nothing of kind {kind:?} is published locally"
                    ))));
                    return;
                };
                // Awaited off-actor like the publish itself, and the actor
                // learns the outcome through `LocalUnpublished`: a retraction
                // can fail while the room is live (the room-closed case comes
                // back as success from the transport), and clearing local
                // state on a failed attempt would leave a still-live
                // publication that nothing can mute or retract anymore.
                let track = Arc::clone(&publication.track);
                let messages = self.messages_tx.clone();
                rt::spawn(async move {
                    let outcome = track.unpublish().await;
                    if outcome.is_ok() {
                        let _ = messages.send(ActorMessage::LocalUnpublished { kind, track });
                    }
                    let _ = respond.send(outcome);
                });
            }
            ActorMessage::LocalUnpublished { kind, track } => {
                if self
                    .local_tracks
                    .get(&kind)
                    .is_some_and(|current| Arc::ptr_eq(&current.track, &track))
                {
                    self.local_tracks.remove(&kind);
                    let own_member_id = self.own_member_id.clone();
                    self.remove_stream(&own_member_id, kind);
                }
            }
            ActorMessage::SetConstraints {
                member_id,
                kind,
                constraints,
            } => {
                self.host_constraints
                    .insert((member_id.clone(), kind), constraints);
                let undecryptable = self.is_undecryptable(&member_id);
                self.pool.set_constraints(
                    member_id,
                    kind,
                    probe_undecryptable(kind, constraints, undecryptable),
                );
            }
            ActorMessage::SetReceiveVideo { receive } => {
                self.pool.set_receive_video(receive);
            }
            ActorMessage::SpeakerTimer {
                member_id,
                generation,
            } => {
                // Only the newest timer applies; an older one was superseded.
                let raw = match self.speakers.get(&member_id) {
                    Some(state) if state.generation == generation => state.raw,
                    _ => return,
                };
                let changed = if raw {
                    self.speaking.insert(member_id)
                } else if self.speaking.remove(&member_id) {
                    self.speech_seq += 1;
                    self.last_spoke.insert(member_id, self.speech_seq);
                    true
                } else {
                    false
                };
                if changed {
                    self.publish_tiles();
                }
            }
            // Nothing to do here: the sync after every message applies it.
            ActorMessage::KeyGrace | ActorMessage::UnverifiedGrace => {}
            ActorMessage::FlushReorder { generation } => {
                if self.pending_reorder != Some(generation) {
                    return;
                }
                self.pending_reorder = None;
                self.publish_tiles_reordered();
            }
            ActorMessage::SetDetailWindow(window) => {
                self.window = window;
                self.publish_tiles();
            }
            ActorMessage::SetRankingThreshold(threshold) => {
                self.ranking_threshold = threshold;
                self.publish_tiles();
            }
            // Handled in the run loop (it must break).
            ActorMessage::Shutdown { ack } => {
                let _ = ack.send(());
            }
        }
    }

    // ---- roster ----------------------------------------------------------

    fn apply_snapshot(&mut self, snapshot: Vec<JoinedMembership>) {
        // Announced once we have arrived, and never after the call ended for
        // us (see `arrived`).
        let announce = self.arrived && !self.ended;
        let with_us = snapshot
            .iter()
            .any(|member| member.member_id == self.own_member_id);
        self.arrived |= with_us;
        self.observed_lapse = self.arrived && !with_us;
        let own_member_id = self.own_member_id.clone();
        let announce_for =
            |member_id: &str, count: u32| (announce && member_id != own_member_id).then_some(count);

        // Departures first, so a member_id rejoining in the same snapshot
        // (new membership, same key space) starts clean.
        let current_ids: Vec<String> = snapshot
            .iter()
            .map(|member| member.member_id.clone())
            .collect();
        // The roster becomes exactly the snapshot's members, so this is the
        // count after the change, whichever event carries it.
        let participant_count = current_ids.iter().collect::<HashSet<_>>().len() as u32;
        let departed: Vec<Participant> = self
            .roster
            .iter()
            .filter(|participant| !current_ids.contains(&participant.member_id))
            .cloned()
            .collect();
        for participant in departed {
            self.remove_member(
                &participant.member_id,
                announce_for(&participant.member_id, participant_count),
            );
        }

        for member in &snapshot {
            if self.roster.iter().any(|p| p.member_id == member.member_id) {
                continue;
            }
            self.add_member(member, announce_for(&member.member_id, participant_count));
        }

        // After the roster, so media the pool releases for a member who just
        // joined (buffered tracks and keys) finds their entry.
        let events = self.pool.apply_snapshot(&snapshot);
        self.apply_pool_events(events);
        self.refresh_hand_positions();
        self.publish_roster();

        log::debug!("roster reconciled: {} participant(s)", self.roster.len());
    }

    /// Signalling health, kept for the interruptions record and told to the
    /// pool, whose fallback needs it (034 R25).
    fn set_signalling(&mut self, health: SignallingHealth) {
        self.signalling = health;
        let events = self
            .pool
            .set_signalling_reachable(health == SignallingHealth::Reachable);
        self.apply_pool_events(events);
    }

    /// Put what the pool reports onto the roster and the event stream.
    fn apply_pool_events(&mut self, events: Vec<PoolEvent>) {
        for event in events {
            match event {
                PoolEvent::StreamAdded { member_id, kind } => self.add_stream(&member_id, kind),
                PoolEvent::StreamRemoved { member_id, kind } => {
                    self.remove_stream(&member_id, kind);
                }
                PoolEvent::StreamMuted {
                    member_id,
                    kind,
                    muted,
                } => self.set_member_muted(&member_id, kind, muted),
                PoolEvent::ActiveSpeakers { speakers } => {
                    let speakers: Vec<SpeakingMember> = speakers
                        .into_iter()
                        .map(|speaker| SpeakingMember {
                            member_id: speaker.member_id,
                            level: speaker.level,
                        })
                        .collect();
                    // Not sampled here: the SFU decides who is speaking and
                    // sends one update for the whole call per
                    // `update_interval` (LiveKit default 500 ms), smoothed over
                    // two intervals. That bounds how often the raw set — and
                    // with it the tile flag and the roster — can change.
                    //
                    // Timers are armed before the event goes out, so a consumer
                    // woken by it finds the hysteresis already running.
                    let raw: HashSet<String> =
                        speakers.iter().map(|s| s.member_id.clone()).collect();
                    self.apply_raw_speakers(raw);
                    self.emit(CallEvent::ActiveSpeakers { speakers });
                }
                PoolEvent::EncryptionStateChanged { member_id, state } => {
                    self.encryption_state_changed(member_id, state);
                }
                PoolEvent::SentInClear { member_id } => {
                    log::warn!("{member_id} sent media in clear; it is not played");
                    self.sent_in_clear.insert(member_id);
                }
                PoolEvent::KeyImported {
                    member_id,
                    identity,
                    key_index,
                } => {
                    self.record_installed_key(&member_id, key_index);
                    self.emit(CallEvent::KeyImported {
                        member_id,
                        identity,
                        key_index,
                    });
                }
                PoolEvent::UnknownParticipant { identity } => {
                    self.emit(CallEvent::UnknownParticipant { identity });
                }
                // Read back per member by `sync_media_state` at the end of
                // the turn.
                PoolEvent::ConnectionState {
                    connection_key,
                    state,
                } => {
                    log::info!("media connection {connection_key} is {state:?}");
                    // Our own focus up: the call's media is (034 R24).
                    if state == ConnectionState::Connected
                        && self.own_connection_key.as_deref() == Some(connection_key.as_str())
                        && let Some(status) = &self.media_status
                    {
                        status.connected();
                    }
                }
                PoolEvent::Degraded(degraded) => {
                    if let Some(status) = &self.media_status {
                        status.degraded(degraded);
                    }
                }
                PoolEvent::OwnConnectionLost { reason, message } => {
                    if let Some(status) = &self.media_status {
                        status.lost(
                            match reason {
                                OwnConnectionLoss::Budget => ConnectionLossReason::Budget,
                                OwnConnectionLoss::Refused => ConnectionLossReason::Refused,
                                OwnConnectionLoss::NeverConnected => {
                                    ConnectionLossReason::NeverConnected
                                }
                                OwnConnectionLoss::TokenEndpointUnsupported => {
                                    ConnectionLossReason::TokenEndpointUnsupported
                                }
                            },
                            message,
                        );
                    }
                    self.end();
                }
                PoolEvent::OwnFocusMoved {
                    connection_key,
                    transport,
                } => {
                    log::info!("our media moved to {connection_key}");
                    self.own_connection_key = Some(connection_key);
                    if let Some(status) = &self.media_status {
                        status.moved(transport);
                    }
                }
            }
        }
    }

    fn is_undecryptable(&self, member_id: &str) -> bool {
        self.encryption_states
            .get(member_id)
            .is_some_and(FrameEncryptionState::is_failure)
    }

    fn encryption_state_changed(&mut self, member_id: String, state: FrameEncryptionState) {
        let diagnostic = self.encryption_diagnostic(&member_id, state);
        let previous = self.encryption_states.insert(member_id.clone(), state);
        // Crossing between decrypting and not changes what the member's video
        // streams are asked for (see `probe_undecryptable`).
        if previous.is_some_and(|p| p.is_failure()) != state.is_failure() {
            let streams: Vec<_> = self
                .host_constraints
                .iter()
                .filter(|((member, _), _)| *member == member_id)
                .map(|((_, kind), constraints)| (*kind, *constraints))
                .collect();
            for (kind, constraints) in streams {
                self.pool.set_constraints(
                    member_id.clone(),
                    kind,
                    probe_undecryptable(kind, constraints, state.is_failure()),
                );
            }
        }
        if !state.is_failure() {
            self.undecryptable_since.remove(&member_id);
        } else if !self.undecryptable_since.contains_key(&member_id) {
            self.undecryptable_since
                .insert(member_id.clone(), rt::Instant::now());
            let messages = self.messages_tx.clone();
            let grace = self.stability.key_grace;
            rt::spawn(async move {
                rt::sleep(grace).await;
                let _ = messages.send(ActorMessage::KeyGrace);
            });
        }
        if state.is_failure() {
            log::warn!(
                "frame encryption {state:?} for {member_id} (was {previous:?}), {diagnostic:?}"
            );
        } else {
            log::info!("frame encryption {state:?} for {member_id} (was {previous:?})");
        }
        self.emit(CallEvent::FrameEncryptionState {
            member_id,
            state,
            diagnostic,
        });
    }

    /// The streams `member_id` should start out with: for our own membership,
    /// our live publications and the mute state we last applied to them;
    /// nothing for anyone else, whose media attaches through `add_stream`.
    ///
    /// Sorted, because `local_tracks` is a `HashMap` and the events derived
    /// from this must come out in a stable order.
    fn own_published_streams(&self, member_id: &str) -> Vec<StreamState> {
        if member_id != self.own_member_id {
            return Vec::new();
        }
        let mut streams: Vec<StreamState> = self
            .local_tracks
            .iter()
            .map(|(kind, publication)| StreamState {
                kind: *kind,
                muted: publication.muted,
            })
            .collect();
        streams.sort_by_key(|stream| stream.kind);
        streams
    }

    /// `announce` carries the participant count when the join is news.
    fn add_member(&mut self, member: &JoinedMembership, announce: Option<u32>) {
        let reachable = self.pool.is_reachable(member);
        log::debug!(
            "member {} ({}) joined the roster, reachable={reachable}",
            member.member_id,
            member.sender,
        );

        // Seeded silently: a member arriving with their hand up did not just
        // raise it. The position is set once the roster is complete.
        let hand_raised_at_ms = self.hand_raised_at(&member.member_id);
        // Our own publications outlive any single membership: they can go up
        // before the first one lands (the SFU connection is adopted
        // independently of the snapshot) and they survive one being re-created.
        // This entry is built from scratch, so it has to be re-seeded from
        // them — nothing publishes again later to correct it, and a host would
        // render itself as camera-off while the track is live at the SFU.
        let own_streams = self.own_published_streams(&member.member_id);

        self.roster.push(Participant {
            member_id: member.member_id.clone(),
            user_id: member.sender.clone(),
            device_id: member.origin.sender_device_id().map(str::to_owned),
            is_local: member.member_id == self.own_member_id,
            // Settled by `sync_media_state` at the end of this turn, before
            // anything is read from the roster.
            connection: if reachable {
                ConnectionState::Connected
            } else {
                ConnectionState::Unreachable
            },
            unable_to_decrypt: None,
            streams: own_streams.clone(),
            hand_raised_at_ms,
            hand_raised_position: None,
            // Pinned here: a member is added once, so a sticky refresh's newer
            // `origin_server_ts` never moves them. `membership_ts` wins where
            // the dialect states one (the legacy `created_ts`).
            joined_at_ms: member.membership_ts.or(member.origin_server_ts),
        });
        if let Some(participant_count) = announce {
            self.emit(CallEvent::ParticipantJoined {
                member_id: member.member_id.clone(),
                user_id: member.sender.clone(),
                participant_count,
            });
        }
        // After `ParticipantJoined`, so a host sees the same order either way
        // round: the membership-first case emits the join, then the stream.
        for stream in own_streams {
            self.emit(CallEvent::StreamStarted {
                member_id: member.member_id.clone(),
                kind: stream.kind,
            });
            if stream.muted {
                self.emit(CallEvent::StreamMuted {
                    member_id: member.member_id.clone(),
                    kind: stream.kind,
                });
            }
        }
    }

    // ---- reactions --------------------------------------------------------

    /// Applies the core's raised-hand set: the roster entries and their queue
    /// positions change, and each hand that went up or down is announced when
    /// it is news (see [`CallEvent::HandRaised`]). Hands of members not on the
    /// roster yet are kept for `add_member`. `announce` is false for the set
    /// we attach to: those hands were up before us.
    fn apply_raised_hands(&mut self, hands: Vec<RaisedHand>, announce: bool) {
        self.raised_hands = hands;
        let announce = announce && self.arrived && !self.ended;

        let mut changed = false;
        let mut events = Vec::new();
        for participant in &mut self.roster {
            let hand = self
                .raised_hands
                .iter()
                .find(|hand| hand.member_id == participant.member_id);
            let now = hand.map(|hand| hand.raised_at_ms);
            if participant.hand_raised_at_ms == now {
                continue;
            }
            let was_up = participant.hand_raised_at_ms.is_some();
            participant.hand_raised_at_ms = now;
            changed = true;
            if !announce {
                continue;
            }
            match hand {
                // Only a hand seen going up: one found by the relations
                // backfill was already up when we looked. A hand already up
                // whose time merely moved is no news either.
                Some(hand) if !was_up && !hand.from_backfill => {
                    events.push(CallEvent::HandRaised {
                        member_id: participant.member_id.clone(),
                        raised_at_ms: hand.raised_at_ms,
                    });
                }
                Some(_) => {}
                None => events.push(CallEvent::HandLowered {
                    member_id: participant.member_id.clone(),
                }),
            }
        }
        if !changed {
            return;
        }
        self.refresh_hand_positions();
        // Roster first, events second. This actor runs on a worker thread while
        // a consumer may sit on another, and a consumer woken by `HandRaised`
        // reads `participants()` straight away — it must see the hand there.
        self.publish_roster();
        for event in events {
            self.emit(event);
        }
    }

    fn hand_raised_at(&self, member_id: &str) -> Option<u64> {
        self.raised_hands
            .iter()
            .find(|hand| hand.member_id == member_id)
            .map(|hand| hand.raised_at_ms)
    }

    /// Numbers the roster's raised hands 1, 2, … in the core's queue order,
    /// skipping hands of members not on the roster. O(roster + hands), on a
    /// membership snapshot or a hand change only.
    fn refresh_hand_positions(&mut self) {
        let index: HashMap<&str, usize> = self
            .roster
            .iter()
            .enumerate()
            .map(|(i, participant)| (participant.member_id.as_str(), i))
            .collect();
        let mut positions = vec![None; self.roster.len()];
        let mut next = 1;
        for hand in &self.raised_hands {
            if let Some(&i) = index.get(hand.member_id.as_str()) {
                positions[i] = Some(next);
                next += 1;
            }
        }
        for (participant, position) in self.roster.iter_mut().zip(positions) {
            participant.hand_raised_position = position;
        }
    }

    /// Reports a reaction from a member on the roster, while we are in the
    /// call. One from a member the roster does not hold is dropped: the core
    /// validated it against a membership, so this is a hand-off race, not a
    /// stranger.
    fn apply_reaction(&mut self, reaction: ReceivedReaction) {
        if !self.arrived || self.ended {
            log::debug!(
                "dropping reaction from {}: we are not in the call",
                reaction.member_id,
            );
            return;
        }
        if !self
            .roster
            .iter()
            .any(|participant| participant.member_id == reaction.member_id)
        {
            log::debug!(
                "dropping reaction from {} ({}): not on the roster yet",
                reaction.member_id,
                reaction.sender,
            );
            return;
        }
        self.emit(CallEvent::Reaction {
            member_id: reaction.member_id,
            emoji: reaction.emoji,
            name: reaction.name,
            sound: reaction.sound.asset_name().to_owned(),
        });
    }

    fn record_installed_key(&mut self, member_id: &str, key_index: u8) {
        let installed = self.installed_keys.entry(member_id.to_owned()).or_default();
        if !installed.contains(&key_index) {
            installed.push(key_index);
        }
    }

    /// What we can say about a frame-encryption state, from what we installed.
    fn encryption_diagnostic(
        &self,
        member_id: &str,
        state: FrameEncryptionState,
    ) -> FrameEncryptionDiagnostic {
        if !state.is_failure() {
            return FrameEncryptionDiagnostic::NotApplicable;
        }
        match self.installed_keys.get(member_id) {
            Some(indices) if !indices.is_empty() => FrameEncryptionDiagnostic::KeysInstalled {
                key_indices: indices.clone(),
            },
            _ => FrameEncryptionDiagnostic::NoKeyInstalled,
        }
    }

    /// `announce` carries the participant count when the departure is news.
    fn remove_member(&mut self, member_id: &str, announce: Option<u32>) {
        self.roster
            .retain(|participant| participant.member_id != member_id);
        // The pool forgets their identity, buffers, constraints and tracks
        // when it applies the same snapshot.
        self.installed_keys.remove(member_id);
        self.encryption_states.remove(member_id);
        self.undecryptable_since.remove(member_id);
        self.host_constraints
            .retain(|(member, _), _| member != member_id);
        self.sent_in_clear.remove(member_id);
        self.speaking.remove(member_id);
        self.speakers.remove(member_id);
        self.last_spoke.remove(member_id);
        if let Some(participant_count) = announce {
            self.emit(CallEvent::ParticipantLeft {
                member_id: member_id.to_owned(),
                participant_count,
            });
        }
    }

    // ---- streams ----------------------------------------------------------

    /// Put one of our own publications on our roster entry.
    ///
    /// Deliberately not `add_stream`: there is no `RemoteTrackHandle` for our
    /// own media (nothing subscribes us to ourselves) and no constraints to
    /// push, so the two share only the roster bookkeeping.
    fn add_local_stream(&mut self, member_id: &str, kind: MediaStreamKind) {
        // The state the publication actually went up with, not `false`: a track
        // can be published already muted, and saying otherwise here would
        // contradict what the SFU was told in the same request.
        let muted = self
            .local_tracks
            .get(&kind)
            .is_some_and(|publication| publication.muted);
        let Some(participant) = self.roster.iter_mut().find(|p| p.member_id == member_id) else {
            // Our own membership has not come back through the sticky map yet.
            // The publication is live at the transport regardless, and it is
            // already in `local_tracks`, which `add_member` seeds our roster
            // entry from once the membership lands.
            log::debug!("published {kind:?} before our own membership is known");
            return;
        };
        if participant.streams.iter().any(|stream| stream.kind == kind) {
            return;
        }
        participant.streams.push(StreamState { kind, muted });
        self.emit(CallEvent::StreamStarted {
            member_id: member_id.to_owned(),
            kind,
        });
        if muted {
            self.emit(CallEvent::StreamMuted {
                member_id: member_id.to_owned(),
                kind,
            });
        }
        self.publish_roster();
    }

    /// A remote stream the pool subscribed; its handle is in the pool's
    /// [`RemoteTracks`].
    fn add_stream(&mut self, member_id: &str, kind: MediaStreamKind) {
        let Some(participant) = self.roster.iter_mut().find(|p| p.member_id == member_id) else {
            return;
        };
        if participant.streams.iter().any(|stream| stream.kind == kind) {
            // Already on the roster; not a new stream.
            return;
        }
        participant.streams.push(StreamState { kind, muted: false });
        self.emit(CallEvent::StreamStarted {
            member_id: member_id.to_owned(),
            kind,
        });
        self.publish_roster();
    }

    fn remove_stream(&mut self, member_id: &str, kind: MediaStreamKind) {
        let Some(participant) = self.roster.iter_mut().find(|p| p.member_id == member_id) else {
            return;
        };
        let had_stream = participant.streams.iter().any(|stream| stream.kind == kind);
        participant.streams.retain(|stream| stream.kind != kind);
        if had_stream {
            self.emit(CallEvent::StreamStopped {
                member_id: member_id.to_owned(),
                kind,
            });
            self.publish_roster();
        }
    }

    /// Mute state keyed by member rather than transport identity, so it serves
    /// our own publications too — those never arrive as transport events, since
    /// nothing subscribes us to ourselves.
    fn set_member_muted(&mut self, member_id: &str, kind: MediaStreamKind, muted: bool) {
        let Some(stream) = self
            .roster
            .iter_mut()
            .find(|p| p.member_id == member_id)
            .and_then(|p| p.streams.iter_mut().find(|stream| stream.kind == kind))
        else {
            return;
        };
        if stream.muted == muted {
            return;
        }
        stream.muted = muted;
        let member_id = member_id.to_owned();
        let event = if muted {
            CallEvent::StreamMuted { member_id, kind }
        } else {
            CallEvent::StreamUnmuted { member_id, kind }
        };
        self.emit(event);
        self.publish_roster();
    }

    // ---- end ---------------------------------------------------------------

    /// Close all pooled peer-focus connections, once. The adopted own-focus
    /// connection is never closed by the engine (its owner closes it; at this
    /// point it is usually already gone). Why the call ended is the call's
    /// status to say.
    fn end(&mut self) {
        if self.ended {
            return;
        }
        self.ended = true;
        self.pool.close();
    }

    /// Unlike a media-only shutdown, also closes the own-focus connection.
    /// Awaited, so a shutdown queued behind it finds it closed.
    async fn end_on_leave(&mut self, reason: LeaveReason) {
        if self.ended {
            return;
        }
        log::info!("call: the session ended ({:?}); ending media", reason.code);
        let own = self.pool.own_connection();
        self.end();
        if let Some(own) = own
            && let Err(error) = own.close().await
        {
            log::warn!("call: own focus did not close cleanly after the leave: {error}");
        }
    }

    fn emit(&self, event: CallEvent) {
        // Err means no subscriber right now; the roster watch still updates.
        let _ = self.events_tx.send(event);
    }

    fn publish_roster(&mut self) {
        let _ = self.participants_tx.send(self.roster.clone());
        self.publish_tiles();
    }

    /// Members speaking now as the SFU reports them: what a tile's flag
    /// reports. Undamped here, but already smoothed and rate-limited by the
    /// server (see the `ActiveSpeakers` handler).
    fn raw_speaking(&self) -> HashSet<String> {
        self.speakers
            .iter()
            .filter(|(_, state)| state.raw)
            .map(|(member_id, _)| member_id.clone())
            .collect()
    }

    /// Feeds the transport's speaking snapshot into the hysteresis (R10).
    ///
    /// A member whose raw state moved away from their effective state gets a
    /// timer — `promote` to start counting as speaking, `demote` to stop — and
    /// a move back before it fires makes that timer stale. Two people trading
    /// half-second bursts therefore never trade places.
    ///
    /// The raw state itself is published at once: the flag on a tile is not
    /// damped (R11), only where the tile ranks.
    fn apply_raw_speakers(&mut self, raw: HashSet<String>) {
        let mut raw_changed = false;
        let ids: HashSet<String> = self
            .speakers
            .keys()
            .cloned()
            .chain(raw.iter().cloned())
            .collect();
        for member_id in ids {
            let is_raw = raw.contains(&member_id);
            let state = self
                .speakers
                .entry(member_id.clone())
                .or_insert(SpeakerState {
                    raw: false,
                    generation: 0,
                });
            if state.raw == is_raw {
                continue;
            }
            state.raw = is_raw;
            state.generation += 1;
            raw_changed = true;
            let generation = state.generation;
            if is_raw == self.speaking.contains(&member_id) {
                // Back to matching the effective state: the in-flight timer is
                // stale now, and there is nothing to arm.
                continue;
            }
            let delay = if is_raw {
                self.stability.promote
            } else {
                self.stability.demote
            };
            let messages = self.messages_tx.clone();
            rt::spawn(async move {
                rt::sleep(delay).await;
                let _ = messages.send(ActorMessage::SpeakerTimer {
                    member_id,
                    generation,
                });
            });
        }
        if raw_changed {
            self.publish_tiles();
        }
    }

    /// Derives and publishes the tile roster and our local state. Reached from
    /// every roster publish, and from the changes that do not touch the
    /// roster: the raw and the effective speaking sets, and the detail window.
    ///
    /// R11: a tile's own state is never delayed, and reordering is coalesced.
    /// When the order moved, consumers get the fresh state now — in the order
    /// they already hold, minus anyone who left — and the new order when the
    /// window closes, so a burst of rank changes lands as one reorder.
    fn publish_tiles(&mut self) {
        let Tiles { remote, own } = derive_tiles(
            &self.roster,
            &self.raw_speaking(),
            &self.speaking,
            &self.last_spoke,
            self.ranking_threshold,
        );
        self.publish_local(own);

        let order: Vec<TileId> = remote.iter().map(CallTile::id).collect();
        if order == self.last_order {
            self.send_tiles(window(&remote, &self.window));
            return;
        }
        if self.last_order.is_empty() {
            // Populating an empty order is not a reorder: nothing a consumer
            // holds can jump. Publish at once, or every call would open on a
            // blank window for the length of the coalesce delay.
            self.last_order = order;
            self.send_tiles(window(&remote, &self.window));
            return;
        }

        if self.pending_reorder.is_none() {
            self.reorder_generation += 1;
            let generation = self.reorder_generation;
            self.pending_reorder = Some(generation);
            let delay = self.stability.coalesce;
            let messages = self.messages_tx.clone();
            rt::spawn(async move {
                rt::sleep(delay).await;
                let _ = messages.send(ActorMessage::FlushReorder { generation });
            });
        }
        // Departed tiles leave the held order at once; joiners wait for it.
        let by_id: HashMap<TileId, &CallTile> =
            remote.iter().map(|tile| (tile.id(), tile)).collect();
        self.last_order.retain(|id| by_id.contains_key(id));
        let held: Vec<CallTile> = self.last_order.iter().map(|id| by_id[id].clone()).collect();
        self.send_tiles(window(&held, &self.window));
    }

    /// The coalesce window closed: publish the current order (R11).
    fn publish_tiles_reordered(&mut self) {
        let Tiles { remote, own } = derive_tiles(
            &self.roster,
            &self.raw_speaking(),
            &self.speaking,
            &self.last_spoke,
            self.ranking_threshold,
        );
        self.publish_local(own);
        self.last_order = remote.iter().map(CallTile::id).collect();
        self.send_tiles(window(&remote, &self.window));
    }

    fn publish_local(&self, own: Option<CallTile>) {
        let local = own.map(|tile| LocalState {
            // Publication state, not intent: up and unmuted, however it ends.
            is_screen_sharing: self
                .roster
                .iter()
                .find(|p| p.is_local)
                .and_then(|p| {
                    p.streams
                        .iter()
                        .find(|s| s.kind == MediaStreamKind::ScreenShare)
                })
                .is_some_and(|s| !s.muted),
            tile,
        });
        self.local_tx.send_if_modified(|current| {
            if *current == local {
                return false;
            }
            *current = local;
            true
        });
    }

    fn send_tiles(&self, roster: TileRoster) {
        self.tiles_tx.send_if_modified(|current| {
            if *current == roster {
                return false;
            }
            *current = roster;
            true
        });
    }
}

#[cfg(test)]
mod tests;
