// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The contract a media transport implements.
//!
//! The MSC4143 *transport* is the description a member advertises — the core's
//! [`RtcTransport`]; this module is how media connects to one. A transport (LiveKit SFU today; P2P or WebTransport pub/sub later) knows
//! how to reach the media a member advertises in the `transports.published`
//! field of their `m.rtc.member` event, and how to map between MatrixRTC
//! memberships and its own participant identities.
//!
//! Members whose [`MediaTransport::connection_key`] is equal share one token
//! request, and so one [`TransportConnection`]. Different keys can still lead
//! to one connection: only the token says which SFU room and identity it is
//! for ([`ResolvedConnection`], spec 067). So a connection is made in two
//! steps the pool looks between, [`TransportConnection::resolve`] and then
//! [`TransportConnection::reconnect`], and nothing does both.
//!
//! Everything here is `Send + Sync` off `wasm32`, where transports must never
//! require the engine's tasks to be pinned to a `LocalSet`. On `wasm32` the
//! bounds vanish ([`MaybeSend`]): a browser transport wraps livekit-js through
//! `JsValue`s, which are `!Send`, and the engine runs on the JS event loop.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use matrix_rtc_core::{JoinedMembership, MaybeSend, RtcIdentity, RtcTransport};
use tokio::sync::mpsc;

use crate::constraints::ResolvedConstraints;
use crate::frame::{AudioFrame, VideoFrame};
use crate::local::{LocalTrackHandle, PublishOptions};
use crate::stats::ReceiveStats;
use crate::stream::MediaStreamKind;

/// Whether the connection carrying someone's media is up (034 R23, R28).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ConnectionState {
    /// Up; a peer's connection also while it is opened for the first time.
    #[default]
    Connected,
    /// Our own media only: being opened for the first time, failing to or not,
    /// until it is first up (034 R23). Not an interruption: the call is still
    /// starting.
    Connecting,
    /// Being re-established after a loss, for as long as that takes: a
    /// connection is never given up while a member is on it.
    Reconnecting,
    /// No transport can serve what the member advertises, or the SFU closed
    /// the connection carrying them because another one joined under its
    /// identity, which is not retried (067 R19): so this can follow
    /// `Connected` for a member whose transport did not change.
    Unreachable,
}

/// The connection a token is for (067): the SFU address the token is
/// presented to, and the room and participant identity it contains. Two are
/// the same connection only when all three are equal as strings; nothing is
/// normalised (R4, R5, R6).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ResolvedConnection {
    pub sfu: String,
    pub room: String,
    pub identity: String,
}

/// Why a connection ended, as the transport states it: never read from the
/// message text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CloseReason {
    /// Anything a reconnect may cure.
    #[default]
    Other,
    /// The SFU closed it because another connection joined under its
    /// identity: reconnecting would evict that one in turn (067 R13).
    DuplicateIdentity,
}

/// Whether a participant's frames are encrypting and decrypting cleanly.
///
/// Reported per participant rather than per stream: the transport's frame
/// cryptor is keyed by participant identity, so a failure does not say which
/// of their tracks it came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameEncryptionState {
    /// Frames are being encrypted and decrypted normally.
    Ok,
    /// Frames are arriving with a key index we hold no key for — their media
    /// key has not reached us (or reached us under the wrong identity).
    MissingKey,
    /// We hold a key for the index the frames carry, but it does not decrypt
    /// them. The two sides disagree about the key material itself.
    DecryptionFailed,
    /// Our *outgoing* frames failed to encrypt, so peers receive nothing
    /// usable from us.
    EncryptionFailed,
    /// The transport's cryptor failed internally.
    InternalError,
}

impl FrameEncryptionState {
    /// Whether this state means media is not flowing usably.
    pub fn is_failure(&self) -> bool {
        !matches!(self, Self::Ok)
    }
}

/// A boxed frame stream: `Send` off `wasm32` (frames cross into the engine's
/// tasks), locally boxed on it (one thread, and JS-backed streams are `!Send`).
#[cfg(not(target_arch = "wasm32"))]
pub type FrameStream<'a, T> = futures_core::stream::BoxStream<'a, T>;
/// A boxed frame stream: `Send` off `wasm32` (frames cross into the engine's
/// tasks), locally boxed on it (one thread, and JS-backed streams are `!Send`).
#[cfg(target_arch = "wasm32")]
pub type FrameStream<'a, T> = futures_core::stream::LocalBoxStream<'a, T>;

/// Errors produced by media transports.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// The transport cannot serve the requested connection.
    #[error("unsupported transport: {0}")]
    Unsupported(String),
    /// Establishing the connection failed (auth, network, ...).
    #[error("transport connect failed: {0}")]
    Connect(String),
    /// The connection is gone.
    #[error("transport connection closed: {0}")]
    Closed(String),
    /// The SFU rejected the token a connect presented; a fresh one may
    /// succeed (034 R24).
    #[error("the SFU rejected the token: {0}")]
    TokenRejected(String),
    /// The SFU or the token service refused us for good (a 4xx): retrying
    /// cannot help (034 R24).
    #[error("refused: {0}")]
    Refused(String),
    /// Our homeserver lacks MSC4195's `get_token` (a 404 or `M_UNRECOGNIZED`):
    /// no token can be had for any SFU, ours or a peer's, so the call cannot
    /// go on (spec 038 R44).
    #[error("the homeserver does not support MSC4195 get_token: {0}")]
    TokenEndpointUnsupported(String),
}

/// Our own membership identity, as transports need it for authentication and
/// identity derivation.
#[derive(Clone, Debug)]
pub struct OwnMemberClaims {
    /// `member.id` of our join, unique per join.
    pub member_id: String,
    pub user_id: String,
    pub device_id: String,
}

/// Call-scoped context handed to [`MediaTransport::prepare`].
#[derive(Clone, Debug)]
pub struct ConnectionContext {
    pub room_id: String,
    pub slot_id: String,
    pub member: OwnMemberClaims,
    /// Whether media is frame-encrypted: off in a room whose encryption is
    /// off (spec 038 R11). When on, a track arriving unencrypted is refused
    /// (R12).
    pub e2ee: bool,
}

/// Handle to one subscribed remote track: opens frame streams on demand.
///
/// Handles are cheap `Arc`s; a stream borrows nothing — dropping it stops
/// frame delivery for that consumer only.
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait RemoteTrackHandle: MaybeSend {
    fn kind(&self) -> MediaStreamKind;

    /// A stream of decoded audio frames, for audio tracks.
    fn audio_frames(&self) -> Option<FrameStream<'static, AudioFrame>> {
        None
    }

    /// A stream of decoded video frames, for video tracks. Delivery is
    /// latest-frame-wins: slow consumers drop frames instead of buffering.
    fn video_frames(&self) -> Option<FrameStream<'static, VideoFrame>> {
        None
    }

    /// Cumulative receive-side RTP counters for this track.
    ///
    /// `None` from a transport whose RTP layer exposes no counters; the
    /// default. Because frames are produced whether or not RTP arrives, this
    /// is the only way a caller can tell a dead network path from a decrypt
    /// failure — see [`ReceiveStats`].
    async fn receive_stats(&self) -> Option<ReceiveStats> {
        None
    }
}

/// One speaking participant and how loud they are.
///
/// The level travels with the identity because the two come from the same
/// transport event: reporting only *who* is speaking forces a host to meter the
/// PCM itself to answer "how loud", which means decoding audio it may not
/// otherwise need and getting a different answer from the SFU's.
#[derive(Clone, Debug, PartialEq)]
pub struct SpeakingParticipant {
    /// Transport-level participant identity.
    pub identity: String,
    /// Most recent audio level, `0.0` (silent) to `1.0` (loudest). Transports
    /// that do not report one send `0.0`.
    pub level: f32,
}

/// State changes of one transport connection, translated into the
/// transport-neutral vocabulary.
///
/// `identity` is the transport-level participant identity (for LiveKit the
/// MSC4195 pseudonymous identity); the engine maps it back to a `member_id`
/// via [`MediaTransport::remote_identity`].
pub enum ConnectionEvent {
    RemoteJoined {
        identity: String,
    },
    RemoteLeft {
        identity: String,
    },
    TrackAdded {
        identity: String,
        kind: MediaStreamKind,
        track: Arc<dyn RemoteTrackHandle>,
    },
    TrackRemoved {
        identity: String,
        kind: MediaStreamKind,
    },
    TrackMuted {
        identity: String,
        kind: MediaStreamKind,
    },
    TrackUnmuted {
        identity: String,
        kind: MediaStreamKind,
    },
    ActiveSpeakers {
        /// Who is speaking, loudest first where the transport orders them, each
        /// with its most recent audio level.
        speakers: Vec<SpeakingParticipant>,
    },
    /// The frame cryptor's verdict on this participant's media changed.
    EncryptionStateChanged {
        identity: String,
        state: FrameEncryptionState,
    },
    /// The participant published a track declared unencrypted in our
    /// encrypted call. The transport refuses it, never as a `TrackAdded`: its
    /// frames would be played as they come, and the SFU, which relays that
    /// declaration, could inject its own under the participant's name.
    TrackNotEncrypted {
        identity: String,
        kind: MediaStreamKind,
    },
    /// The connection lost its transport link and is re-establishing it.
    Reconnecting,
    Reconnected,
    /// The connection ended and will not recover.
    Closed {
        message: String,
        reason: CloseReason,
    },
}

impl fmt::Debug for ConnectionEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RemoteJoined { identity } => f
                .debug_struct("RemoteJoined")
                .field("identity", identity)
                .finish(),
            Self::RemoteLeft { identity } => f
                .debug_struct("RemoteLeft")
                .field("identity", identity)
                .finish(),
            Self::TrackAdded { identity, kind, .. } => f
                .debug_struct("TrackAdded")
                .field("identity", identity)
                .field("kind", kind)
                .finish_non_exhaustive(),
            Self::TrackRemoved { identity, kind } => f
                .debug_struct("TrackRemoved")
                .field("identity", identity)
                .field("kind", kind)
                .finish(),
            Self::TrackMuted { identity, kind } => f
                .debug_struct("TrackMuted")
                .field("identity", identity)
                .field("kind", kind)
                .finish(),
            Self::TrackUnmuted { identity, kind } => f
                .debug_struct("TrackUnmuted")
                .field("identity", identity)
                .field("kind", kind)
                .finish(),
            Self::ActiveSpeakers { speakers } => f
                .debug_struct("ActiveSpeakers")
                .field("speakers", speakers)
                .finish(),
            Self::EncryptionStateChanged { identity, state } => f
                .debug_struct("EncryptionStateChanged")
                .field("identity", identity)
                .field("state", state)
                .finish(),
            Self::TrackNotEncrypted { identity, kind } => f
                .debug_struct("TrackNotEncrypted")
                .field("identity", identity)
                .field("kind", kind)
                .finish(),
            Self::Reconnecting => f.write_str("Reconnecting"),
            Self::Reconnected => f.write_str("Reconnected"),
            Self::Closed { message, reason } => f
                .debug_struct("Closed")
                .field("message", message)
                .field("reason", reason)
                .finish(),
        }
    }
}

/// A media transport backend (LiveKit today; P2P/WebTransport later).
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait MediaTransport: MaybeSend {
    /// Stable name of the backend, matching the MSC4143 transport `type`
    /// (e.g. `"livekit"`). Used for logging and `can_subscribe` matching.
    fn transport_type(&self) -> &'static str;

    /// The connection grouping key for a transport published by
    /// `publisher_user_id`, if this backend can serve it. Members with equal
    /// keys share one connection, so the key must capture everything the
    /// connection's authentication depends on.
    fn connection_key(&self, transport: &RtcTransport, publisher_user_id: &str) -> Option<String>;

    /// Whether connecting through `a` and through `b` gives us the same
    /// identity on the media plane: only then may our media move from one to
    /// the other (034 R25) without peers losing track of us.
    fn shares_identity(&self, a: &str, b: &str) -> bool {
        let _ = (a, b);
        true
    }

    /// The identity, or identities, this member may have on the media plane,
    /// used to reverse-map transport participants to memberships. `None` when
    /// the membership lacks what the derivation needs (e.g. no attributable
    /// sending device).
    fn remote_identity(&self, member: &JoinedMembership) -> Option<RtcIdentity>;

    /// A subscription on `connection_key` failed to connect. `true` when the
    /// backend now keys some of its members differently, so the caller
    /// regroups them; the default never does.
    fn subscription_failed(&self, connection_key: &str) -> bool {
        let _ = connection_key;
        false
    }

    /// A handle for `connection_key`, not connected: its owner
    /// [resolves](TransportConnection::resolve) it, checks which connection
    /// the token is for, and only then
    /// [connects](TransportConnection::reconnect) it (067 R3). No call does
    /// both, so no connect can skip the check (R12).
    fn prepare(
        &self,
        connection_key: &str,
        ctx: &ConnectionContext,
    ) -> Box<dyn TransportConnection>;
}

/// A live connection to one focus.
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait TransportConnection: MaybeSend {
    /// The grouping key this connection was opened for. A handle that took
    /// another over ([`Self::take_over`]) serves that one's from then on,
    /// which its owner keeps track of.
    fn connection_key(&self) -> &str;

    /// Publish a local track on this connection (only ever called on the own
    /// focus). The default rejects publishing, for receive-only transports.
    async fn publish(
        &self,
        _options: PublishOptions,
    ) -> Result<Arc<dyn LocalTrackHandle>, TransportError> {
        Err(TransportError::Unsupported(
            "this transport cannot publish".into(),
        ))
    }

    /// Apply resolved subscription constraints for one of this connection's
    /// remote participants. Transports interpret — LiveKit maps to
    /// enabled/dimensions/quality (`UpdateTrackSettings`); a transport with
    /// no subscription control may ignore them (the default).
    async fn apply_constraints(
        &self,
        _identity: &str,
        _kind: MediaStreamKind,
        _resolved: ResolvedConstraints,
    ) -> Result<(), TransportError> {
        Ok(())
    }

    /// Switch our own outgoing frames to `key_index` (only ever called on the
    /// own focus). Importing a key only fills the transport's ring; the index
    /// our frames carry changes here. The default ignores it, for transports
    /// without frame encryption.
    fn set_local_key_index(&self, _key_index: u8) {}

    /// The remote participants this connection receives: the pool's members
    /// for it, by identity, never ours. Everyone else in the media room is
    /// left unsubscribed, so a peer reached through two connections, or our
    /// own publication seen from a second one, does not arrive twice. Each
    /// call replaces the set, and it holds across reconnects. The default
    /// ignores it, for transports that receive whatever they are sent.
    fn set_wanted(&self, _identities: &[String]) {}

    /// Whether remote video is received on this connection. While `false`,
    /// a camera or screen share published from now on is not subscribed, so
    /// nothing of it is sent to us; turning it back on subscribes what was
    /// skipped. Streams already subscribed are paused through
    /// [`Self::apply_constraints`], not here. Told before [`Self::set_wanted`]
    /// and held across reconnects. The default ignores it.
    fn set_receive_video(&self, _receive: bool) {}

    /// Obtain the token the next [`reconnect`](Self::reconnect) presents (the
    /// one the last connect used or, with `fresh_token`, a new one) and say
    /// which connection it is for. Connects nothing (067 R3, R12).
    ///
    /// A token whose room or identity cannot be read is an error, like one
    /// that could not be obtained, and is not kept (067 R22). The default
    /// refuses, for connections that cannot be re-established.
    async fn resolve(&self, _fresh_token: bool) -> Result<ResolvedConnection, TransportError> {
        Err(TransportError::Unsupported(
            "this connection cannot be re-established".into(),
        ))
    }

    /// Establish this connection behind the same handle, for a first connect
    /// or after a loss (034 R24), with the token [`resolve`](Self::resolve)
    /// last obtained; it never fetches one. The handle, and every local
    /// publication made through it, stays valid and is carried onto the new
    /// connection. Resolves with the new connection's events, which end
    /// (after a final [`ConnectionEvent::Closed`], when the transport can
    /// tell) when the connection is gone.
    ///
    /// The default refuses, for connections that cannot be re-established.
    async fn reconnect(&self) -> Result<mpsc::UnboundedReceiver<ConnectionEvent>, TransportError> {
        Err(TransportError::Unsupported(
            "this connection cannot be re-established".into(),
        ))
    }

    /// This connection's established session, for another handle of the
    /// same transport to [`take_over`](Self::take_over) (034 R25): opaque,
    /// and only meaningful to that transport. Changes nothing by itself; once
    /// taken over, this handle is no longer used. `None` while not connected,
    /// and by default.
    fn hand_over(&self) -> Option<Box<dyn Any>> {
        None
    }

    /// Move this handle onto the session another connection
    /// [handed over](Self::hand_over) (034 R25): its focus becomes this
    /// handle's, every publication made through this handle goes out there,
    /// and a later [`reconnect`](Self::reconnect) goes there too. A reconnect
    /// still in flight is abandoned. Synchronous, so its owner decides
    /// between it and such a reconnect in one step. The default refuses.
    fn take_over(&self, _handover: Box<dyn Any>) -> Result<(), TransportError> {
        Err(TransportError::Unsupported(
            "this connection cannot take another over".into(),
        ))
    }

    /// Close the connection. Idempotent.
    async fn close(&self) -> Result<(), TransportError>;
}

/// A transport whose own-focus connection the caller keeps a typed handle to,
/// next to the engine's: to close it on leave, and for whatever the concrete
/// connection offers beyond [`TransportConnection`].
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait OwnFocusTransport: MediaTransport {
    /// A cheap clonable handle; one clone is handed to the engine.
    type Connection: TransportConnection + Clone + 'static;

    /// The connection key we publish `transport` on: by default the one a
    /// peer publishing it would be reached through.
    fn own_connection_key(&self, transport: &RtcTransport, own_user_id: &str) -> Option<String> {
        self.connection_key(transport, own_user_id)
    }

    /// Our identity on the connection `connection_key`, when the backend
    /// knows it from the key; `None` leaves it to the identity mapper.
    fn own_identity(&self, connection_key: &str, member: &OwnMemberClaims) -> Option<String> {
        let _ = (connection_key, member);
        None
    }

    /// The own-focus handle, not connected yet: [`MediaTransport::prepare`]
    /// with the concrete type. The pool establishes it through
    /// [`TransportConnection::resolve`] and
    /// [`TransportConnection::reconnect`], so a join does not wait
    /// for the SFU (034 R24, contract C10). Publications made through it
    /// before then go out once it connects.
    fn prepare_own(&self, connection_key: &str, ctx: &ConnectionContext) -> Self::Connection;
}
