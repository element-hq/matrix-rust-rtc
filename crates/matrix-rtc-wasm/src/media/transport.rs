// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The browser LiveKit transport: `matrix-rtc-media`'s transport traits over a
//! JS delegate driving livekit-js.
//!
//! The division of labour mirrors [`JsBackend`](crate::backend::JsBackend):
//! Rust owns the protocol — token request building and response decoding
//! (`matrix_rtc_transport::livekit`), identity derivation, connection keying, and
//! the engine's pool/backoff policy — while JS owns the IO: the OpenID token
//! (matrix-js-sdk has it natively), the token `fetch` (so app-level CORS,
//! proxy, and abort policy stay where the app configures them), and
//! `Room.connect` itself. Media never crosses into Rust: livekit-js keeps the
//! tracks, and the roster learns of them through the
//! [`WasmConnectionEventSink`] the delegate feeds.
//!
//! The delegate object must implement:
//!
//! - `fetchJson(url, body) -> Promise<{status, body}>` — POST `body` (a plain
//!   object) as JSON to `url`, resolving with the HTTP status and the raw
//!   response text
//! - `connect({connectionKey, sfuUrl, jwt, e2ee}, sink) -> Promise<handle>` —
//!   connect a livekit-js `Room` to `sfuUrl` with `jwt`, frame-encrypted
//!   exactly when `e2ee` is set (refusing unencrypted tracks then), register
//!   the RoomEvent translation onto `sink`, and resolve with a handle
//!   exposing `close() -> Promise`, and optionally `setWanted(identities)`,
//!   `applyConstraints(identity, kind, constraints)` and
//!   `setReceiveVideo(receive)` (`RtcRoomHandle` in `ts_types`)
//! - `setLocalKeyIndex(index)` — move the local sender onto a rotated key
//!   index (see `MediaKeyHandler::set_local_sender`)
//! - `setKey(identity, index, key: Uint8Array) -> Promise<boolean|void>` —
//!   install a media key in livekit-js's key provider (the
//!   [`FrameKeyRing`](matrix_rtc_transport::keys::FrameKeyRing) seam)

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use async_trait::async_trait;
use js_sys::{Array, Function, Promise, Reflect, Uint8Array};
use matrix_rtc_core::{
    BackendError, ExposeSecret, IdentitySubject, JoinedMembership, LiveKitFlows,
    LiveKitTokenRequest, MatrixBackend, RtcIdentity, RtcIdentityMapper, RtcTransport,
};
use matrix_rtc_transport::keys::FrameKeyRing;
use matrix_rtc_transport::livekit::token::{legacy_token_request, parse_sfu_token};
use matrix_rtc_transport::livekit::transition::FlowChoice;
use matrix_rtc_transport::livekit::{LiveKitTarget, SfuToken};
use matrix_rtc_transport::{
    CloseReason, ConnectionContext, ConnectionEvent, FrameEncryptionState, MediaStreamKind,
    MediaTransport, OwnFocusTransport, OwnMemberClaims, QualityLimit, RemoteTrackHandle,
    ResolvedConnection, ResolvedConstraints, SpeakingParticipant, StreamDemand,
    TransportConnection, TransportError, VideoDetail,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

/// Renders a thrown JS value into a message.
fn js_error_string(error: JsValue) -> String {
    if let Ok(error) = error.clone().dyn_into::<js_sys::Error>() {
        String::from(error.message())
    } else {
        error.as_string().unwrap_or_else(|| format!("{error:?}"))
    }
}

/// Calls `name` on `target` and awaits the returned Promise (a non-Promise
/// result resolves immediately). Errors carry the method name: the delegate is
/// app-provided, so "which method" is the actionable half of any failure.
async fn call_delegate(
    target: &JsValue,
    name: &str,
    args: &[&JsValue],
) -> Result<JsValue, TransportError> {
    let method = Reflect::get(target, &JsValue::from_str(name))
        .ok()
        .filter(|method| !method.is_undefined())
        .ok_or_else(|| TransportError::Unsupported(format!("delegate missing method: {name}")))?;
    let method: Function = method
        .dyn_into()
        .map_err(|_| TransportError::Unsupported(format!("delegate.{name} is not a function")))?;

    let js_args = Array::new();
    for arg in args {
        js_args.push(arg);
    }
    let result = Reflect::apply(&method, target, &js_args)
        .map_err(|error| TransportError::Connect(format!("{name}: {}", js_error_string(error))))?;

    let promise = if result.is_instance_of::<Promise>() {
        result.unchecked_into::<Promise>()
    } else {
        Promise::resolve(&result)
    };
    JsFuture::from(promise)
        .await
        .map_err(|error| TransportError::Connect(format!("{name}: {}", js_error_string(error))))
}

/// The stream-kind vocabulary shared with JS, matching livekit-js's
/// `Track.Source` strings.
pub(crate) fn stream_kind_str(kind: MediaStreamKind) -> &'static str {
    match kind {
        MediaStreamKind::Microphone => "microphone",
        MediaStreamKind::Camera => "camera",
        MediaStreamKind::ScreenShare => "screen_share",
        MediaStreamKind::ScreenShareAudio => "screen_share_audio",
        MediaStreamKind::Data => "data",
    }
}

pub(crate) fn parse_stream_kind(kind: &str) -> Option<MediaStreamKind> {
    Some(match kind {
        "microphone" => MediaStreamKind::Microphone,
        "camera" => MediaStreamKind::Camera,
        "screen_share" => MediaStreamKind::ScreenShare,
        "screen_share_audio" => MediaStreamKind::ScreenShareAudio,
        "data" => MediaStreamKind::Data,
        _ => return None,
    })
}

/// A remote track as the roster sees it: existence and kind, nothing more.
/// The actual `MediaStreamTrack` never crosses into Rust — livekit-js renders
/// it — so every frame accessor keeps its `None` default.
struct JsRemoteTrack {
    kind: MediaStreamKind,
}

#[async_trait(?Send)]
impl RemoteTrackHandle for JsRemoteTrack {
    fn kind(&self) -> MediaStreamKind {
        self.kind
    }
}

/// Feeds livekit-js room events into the engine, in the transport-neutral
/// vocabulary. One sink per connection; the delegate's `connect` receives it
/// and registers the RoomEvent translation onto it.
///
/// Call [`WasmConnectionEventSink::closed`] when the room disconnects for
/// good, then release the sink (`free()`): the engine treats a sink that goes
/// away as the connection ending.
#[wasm_bindgen]
pub struct WasmConnectionEventSink {
    tx: mpsc::UnboundedSender<ConnectionEvent>,
}

impl WasmConnectionEventSink {
    fn send(&self, event: ConnectionEvent) {
        // A closed channel means the engine is gone (shutdown/drop); events
        // after that are meaningless, not an error.
        let _ = self.tx.send(event);
    }
}

#[wasm_bindgen]
impl WasmConnectionEventSink {
    /// livekit-js `ParticipantConnected`.
    #[wasm_bindgen(js_name = remoteJoined)]
    pub fn remote_joined(&self, identity: String) {
        self.send(ConnectionEvent::RemoteJoined { identity });
    }

    /// livekit-js `ParticipantDisconnected`. Roster departures come from
    /// signalling, not from this — the engine uses it for diagnostics.
    #[wasm_bindgen(js_name = remoteLeft)]
    pub fn remote_left(&self, identity: String) {
        self.send(ConnectionEvent::RemoteLeft { identity });
    }

    /// livekit-js `TrackSubscribed` — and `LocalTrackPublished`, under our own
    /// identity, so our roster entry carries our streams too.
    ///
    /// `kind` is `microphone | camera | screen_share | screen_share_audio |
    /// data` (livekit-js `Track.Source`, snake_case). Unknown kinds are
    /// dropped with a log line.
    #[wasm_bindgen(js_name = trackAdded)]
    pub fn track_added(&self, identity: String, kind: String) {
        let Some(kind) = parse_stream_kind(&kind) else {
            log::warn!("sink: dropping track of unknown kind {kind:?} from {identity}");
            return;
        };
        self.send(ConnectionEvent::TrackAdded {
            identity,
            kind,
            track: Arc::new(JsRemoteTrack { kind }),
        });
    }

    /// livekit-js `TrackSubscribed` for a publication declared unencrypted
    /// (`!publication.isEncrypted`) in an encrypted room: refuse it rather
    /// than `trackAdded` (unsubscribe, never attach), and report it here. Its
    /// frames would play as they come, and the SFU relays that declaration.
    #[wasm_bindgen(js_name = trackNotEncrypted)]
    pub fn track_not_encrypted(&self, identity: String, kind: String) {
        let Some(kind) = parse_stream_kind(&kind) else {
            return;
        };
        self.send(ConnectionEvent::TrackNotEncrypted { identity, kind });
    }

    /// livekit-js `TrackUnsubscribed` / `LocalTrackUnpublished`.
    #[wasm_bindgen(js_name = trackRemoved)]
    pub fn track_removed(&self, identity: String, kind: String) {
        let Some(kind) = parse_stream_kind(&kind) else {
            return;
        };
        self.send(ConnectionEvent::TrackRemoved { identity, kind });
    }

    /// livekit-js `TrackMuted` / `TrackUnmuted`.
    #[wasm_bindgen(js_name = trackMuted)]
    pub fn track_muted(&self, identity: String, kind: String, muted: bool) {
        let Some(kind) = parse_stream_kind(&kind) else {
            return;
        };
        self.send(if muted {
            ConnectionEvent::TrackMuted { identity, kind }
        } else {
            ConnectionEvent::TrackUnmuted { identity, kind }
        });
    }

    /// livekit-js `ActiveSpeakersChanged`: an array of
    /// `{identity, level}` (level `0.0`–`1.0`; pass `0` when unknown).
    #[wasm_bindgen(js_name = activeSpeakers)]
    pub fn active_speakers(
        &self,
        #[wasm_bindgen(unchecked_param_type = "SpeakerIn[]")] speakers: JsValue,
    ) {
        #[derive(Deserialize)]
        struct Speaker {
            identity: String,
            #[serde(default)]
            level: f32,
        }
        let speakers: Vec<Speaker> = match serde_wasm_bindgen::from_value(speakers) {
            Ok(speakers) => speakers,
            Err(error) => {
                log::warn!("sink: unreadable active-speakers payload: {error}");
                return;
            }
        };
        self.send(ConnectionEvent::ActiveSpeakers {
            speakers: speakers
                .into_iter()
                .map(|speaker| SpeakingParticipant {
                    identity: speaker.identity,
                    level: speaker.level,
                })
                .collect(),
        });
    }

    /// The frame cryptor's verdict on a participant's media changed. `state`
    /// is `ok | missing_key | decryption_failed | encryption_failed |
    /// internal_error`.
    #[wasm_bindgen(js_name = encryptionState)]
    pub fn encryption_state(&self, identity: String, state: String) {
        let state = match state.as_str() {
            "ok" => FrameEncryptionState::Ok,
            "missing_key" => FrameEncryptionState::MissingKey,
            "decryption_failed" => FrameEncryptionState::DecryptionFailed,
            "encryption_failed" => FrameEncryptionState::EncryptionFailed,
            "internal_error" => FrameEncryptionState::InternalError,
            other => {
                log::warn!("sink: unknown encryption state {other:?} from {identity}");
                return;
            }
        };
        self.send(ConnectionEvent::EncryptionStateChanged { identity, state });
    }

    /// livekit-js `Reconnecting`.
    pub fn reconnecting(&self) {
        self.send(ConnectionEvent::Reconnecting);
    }

    /// livekit-js `Reconnected`.
    pub fn reconnected(&self) {
        self.send(ConnectionEvent::Reconnected);
    }

    /// livekit-js `Disconnected`: the room is gone and will not resume.
    /// `reason` is `"duplicate_identity"` when the SFU closed it because
    /// another connection joined under its identity (livekit-js
    /// `DisconnectReason.DUPLICATE_IDENTITY`): that one is never reconnected
    /// (067 R13). Anything else, or nothing, is reconnected as before.
    pub fn closed(&self, message: String, reason: Option<String>) {
        let reason = match reason.as_deref() {
            Some("duplicate_identity") => CloseReason::DuplicateIdentity,
            _ => CloseReason::Other,
        };
        self.send(ConnectionEvent::Closed { message, reason });
    }
}

/// What the delegate's `connect` receives.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConnectRequest<'a> {
    /// The engine's grouping key for this connection: an opaque string naming
    /// the token flow and its target (`LiveKitTarget::connection_key`), not a
    /// URL. The own-focus one is the session's `ownConnectionKey()`.
    connection_key: &'a str,
    /// WebSocket URL of the SFU, from the token response.
    sfu_url: &'a str,
    /// The LiveKit JWT to connect with.
    jwt: &'a str,
    /// Whether frames are encrypted, from the room's encryption (spec 038
    /// R11); when they are, an unencrypted track is refused (R12).
    e2ee: bool,
}

/// `matrix-rtc-media`'s transport over the JS delegate.
pub(crate) struct JsMediaTransport {
    connector: Rc<JsConnector>,
    identity_mapper: RtcIdentityMapper,
    /// TEMPORARY (spec 049): which flow each connection takes on a transport
    /// naming both.
    flows: FlowChoice,
}

/// What a connect needs: the delegate that fetches and connects, and the
/// backend that answers the OpenID and homeserver token requests.
struct JsConnector {
    delegate: JsValue,
    /// The page's Matrix backend, which answers the OpenID token requests and
    /// the homeserver's MSC4195 `get_token`.
    backend: Arc<dyn MatrixBackend>,
}

impl JsMediaTransport {
    pub(crate) fn new(
        delegate: JsValue,
        backend: Arc<dyn MatrixBackend>,
        identity_mapper: RtcIdentityMapper,
        flows: LiveKitFlows,
    ) -> Self {
        Self {
            connector: Rc::new(JsConnector { delegate, backend }),
            identity_mapper,
            flows: FlowChoice::new(flows),
        }
    }
}

impl JsConnector {
    /// Obtain an SFU token through the flow the connection key's target
    /// selects: the homeserver's MSC4195 `get_token` through the backend, or an
    /// OpenID token exchanged at the legacy JWT service's `/sfu/get`, where
    /// Rust builds the request and decodes the response
    /// (`matrix_rtc_transport::livekit`) and the delegate performs the fetch.
    /// No fallback here: each mints a different identity. A subscription that
    /// fails through `get_token` is regrouped by the pool (spec 049 R13).
    async fn acquire_token(
        &self,
        connection_key: &str,
        ctx: &ConnectionContext,
    ) -> Result<SfuToken, TransportError> {
        // A bare URL, as a page connecting outside a call may pass, names a
        // legacy JWT service.
        let target = LiveKitTarget::from_connection_key(connection_key).unwrap_or_else(|| {
            LiveKitTarget::SfuGet {
                service_url: connection_key.to_owned(),
            }
        });
        let backend_error = |what: &str, error: BackendError| {
            let message = format!("{what}: {error}");
            let refused = error.is_permanent()
                || error
                    .status
                    .is_some_and(|status| (400..500).contains(&status) && status != 429);
            if refused {
                TransportError::Refused(message)
            } else {
                TransportError::Connect(message)
            }
        };
        let service_url = match target {
            LiveKitTarget::CsApi { url, server_name } => {
                let jwt = self
                    .backend
                    .livekit_token(&LiveKitTokenRequest {
                        server_name: Some(server_name),
                        url: url.clone(),
                        room_id: ctx.room_id.clone(),
                        slot_id: ctx.slot_id.clone(),
                        member_id: ctx.member.member_id.clone(),
                    })
                    .await
                    .map_err(|error| {
                        if error.is_unrecognized_endpoint() {
                            TransportError::TokenEndpointUnsupported(error.to_string())
                        } else {
                            backend_error("homeserver livekit token", error)
                        }
                    })?;
                return Ok(SfuToken {
                    jwt: jwt.into(),
                    url,
                });
            }
            LiveKitTarget::SfuGet { service_url } => service_url,
        };

        let openid = self
            .backend
            .openid_token()
            .await
            .map_err(|error| backend_error("openid token", error))?;
        // `room` is the room id, because that is the `livekit_alias` the
        // legacy generation announces on a focus; the two must agree or the
        // clients land in different LiveKit rooms.
        let (url, body) =
            legacy_token_request(&service_url, &ctx.room_id, &ctx.member.device_id, &openid)
                .map_err(|error| TransportError::Refused(error.to_string()))?;

        // The JSON-compatible serializer, so the body reaches the delegate as
        // a plain object — the default turns serde maps into ES `Map`s, which
        // `JSON.stringify` renders as `{}`.
        let body = body
            .serialize(&serde_wasm_bindgen::Serializer::json_compatible())
            .map_err(|error| {
                TransportError::Connect(format!("token request did not serialize: {error}"))
            })?;
        let response = call_delegate(
            &self.delegate,
            "fetchJson",
            &[&JsValue::from_str(&url), &body],
        )
        .await?;

        #[derive(Deserialize)]
        struct FetchResponse {
            status: u16,
            body: String,
        }
        let response: FetchResponse =
            serde_wasm_bindgen::from_value(response).map_err(|error| {
                TransportError::Connect(format!("fetchJson resolved to a non-response: {error}"))
            })?;

        // A 4xx from the token service is a refusal (034 R24).
        parse_sfu_token(response.status, &response.body).map_err(|error| {
            if (400..500).contains(&response.status) {
                TransportError::Refused(error.to_string())
            } else {
                TransportError::Connect(error.to_string())
            }
        })
    }

    /// Connects a livekit-js room through the delegate's `connect`, and
    /// resolves with its handle and events.
    async fn connect(
        &self,
        connection_key: &str,
        sfu_token: &SfuToken,
        e2ee: bool,
    ) -> Result<(JsValue, mpsc::UnboundedReceiver<ConnectionEvent>), TransportError> {
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = WasmConnectionEventSink { tx };
        let request = serde_wasm_bindgen::to_value(&ConnectRequest {
            connection_key,
            sfu_url: &sfu_token.url,
            jwt: sfu_token.jwt.expose_secret(),
            e2ee,
        })
        .map_err(|error| {
            TransportError::Connect(format!("connect request did not serialize: {error}"))
        })?;
        let handle =
            call_delegate(&self.delegate, "connect", &[&request, &JsValue::from(sink)]).await?;
        log::info!(
            "transport: connected to focus {connection_key} at {}",
            sfu_token.url
        );
        Ok((handle, rx))
    }
}

/// The concrete half of [`MediaTransport::prepare`], returning the clonable
/// connection so the caller can keep a handle to the own-focus one.
#[async_trait(?Send)]
impl OwnFocusTransport for JsMediaTransport {
    type Connection = JsTransportConnection;

    fn own_connection_key(&self, transport: &RtcTransport, own_user_id: &str) -> Option<String> {
        matrix_rtc_transport::livekit::own_connection_key(&self.flows, transport, own_user_id)
    }

    fn own_identity(&self, connection_key: &str, member: &OwnMemberClaims) -> Option<String> {
        matrix_rtc_transport::livekit::own_identity(connection_key, member)
    }

    fn prepare_own(&self, connection_key: &str, ctx: &ConnectionContext) -> JsTransportConnection {
        JsTransportConnection {
            connection_key: connection_key.to_owned(),
            handle: Rc::new(RefCell::new(None)),
            token: Rc::new(RefCell::new(None)),
            wanted: Rc::new(RefCell::new(Vec::new())),
            receive_video: Rc::new(RefCell::new(true)),
            ctx: ctx.clone(),
            connector: self.connector.clone(),
        }
    }
}

#[async_trait(?Send)]
impl MediaTransport for JsMediaTransport {
    fn transport_type(&self) -> &'static str {
        "livekit"
    }

    fn connection_key(&self, transport: &RtcTransport, publisher_user_id: &str) -> Option<String> {
        matrix_rtc_transport::livekit::connection_key(&self.flows, transport, publisher_user_id)
    }

    fn subscription_failed(&self, connection_key: &str) -> bool {
        self.flows.subscription_failed(connection_key)
    }

    fn shares_identity(&self, a: &str, b: &str) -> bool {
        match (
            LiveKitTarget::from_connection_key(a),
            LiveKitTarget::from_connection_key(b),
        ) {
            (Some(a), Some(b)) => a.same_flow(&b),
            _ => false,
        }
    }

    fn remote_identity(&self, member: &JoinedMembership) -> Option<RtcIdentity> {
        // Same rule as the native transport, through the mapper so peers'
        // identities are derived exactly as the core addresses their keys.
        (self.identity_mapper)(&IdentitySubject {
            user_id: &member.sender,
            device_id: member.origin.sender_device_id(),
            member_id: &member.member_id,
            transports: &member.transports,
        })
    }

    fn prepare(
        &self,
        connection_key: &str,
        ctx: &ConnectionContext,
    ) -> Box<dyn TransportConnection> {
        Box::new(self.prepare_own(connection_key, ctx))
    }
}

/// A connection to one focus, behind a handle that outlives each connect
/// (034 R24): the livekit-js room the delegate's `connect` resolved with is
/// replaced on every reconnect. On the web the page publishes through
/// livekit-js, so it republishes on the room each `connect` hands it.
/// Clones share the same state.
#[derive(Clone)]
pub(crate) struct JsTransportConnection {
    connection_key: String,
    /// The room handle of the last connect; `None` before the first.
    handle: Rc<RefCell<Option<JsValue>>>,
    /// The token the last connect used, reused until it is refused.
    token: Rc<RefCell<Option<SfuToken>>>,
    /// Who this connection receives ([`TransportConnection::set_wanted`]),
    /// handed to every room it connects.
    wanted: Rc<RefCell<Vec<String>>>,
    /// Whether remote video is received
    /// ([`TransportConnection::set_receive_video`]), handed to every room it
    /// connects.
    receive_video: Rc<RefCell<bool>>,
    ctx: ConnectionContext,
    connector: Rc<JsConnector>,
}

#[async_trait(?Send)]
impl TransportConnection for JsTransportConnection {
    fn connection_key(&self) -> &str {
        &self.connection_key
    }

    // `publish` keeps its default: on the web the page publishes through
    // livekit-js directly.

    /// Through the room handle's optional `applyConstraints(identity, kind,
    /// constraints)`. The pool applies them again when the stream appears and
    /// after a reconnect, so the handle only needs to hold what it is given
    /// until the track is subscribed. A handle without it receives every
    /// stream as it comes.
    async fn apply_constraints(
        &self,
        identity: &str,
        kind: MediaStreamKind,
        resolved: ResolvedConstraints,
    ) -> Result<(), TransportError> {
        let Some(handle) = self.handle.borrow().clone() else {
            return Ok(());
        };
        let Some(method) = optional_method(&handle, "applyConstraints") else {
            return Ok(());
        };
        let constraints = crate::to_js(&WasmResolvedConstraints::from(resolved))
            .map_err(|error| TransportError::Unsupported(error.to_string()))?;
        method
            .call3(
                &handle,
                &JsValue::from_str(identity),
                &JsValue::from_str(stream_kind_str(kind)),
                &constraints,
            )
            .map(|_| ())
            .map_err(|error| TransportError::Unsupported(js_error_string(error)))
    }

    /// Through the room handle's optional `setReceiveVideo(receive)`, now and
    /// on every later room.
    fn set_receive_video(&self, receive: bool) {
        *self.receive_video.borrow_mut() = receive;
        if let Some(handle) = self.handle.borrow().as_ref() {
            hand_receive_video(handle, receive);
        }
    }

    /// Through the delegate's `setLocalKeyIndex(index)`.
    fn set_local_key_index(&self, index: u8) {
        let delegate = &self.connector.delegate;
        let method = Reflect::get(delegate, &JsValue::from_str("setLocalKeyIndex"))
            .ok()
            .filter(|method| !method.is_undefined());
        let Some(method) = method.and_then(|method| method.dyn_into::<Function>().ok()) else {
            log::warn!(
                "media: delegate has no setLocalKeyIndex — our key rotations will not change \
                 what we encrypt with"
            );
            return;
        };
        if let Err(error) = method.call1(delegate, &JsValue::from(index)) {
            log::warn!("media: setLocalKeyIndex({index}) threw: {error:?}");
        }
    }

    /// Through the room handle's `setWanted(identities)`, now and on every
    /// later room. A handle without it receives what its room subscribes to.
    fn set_wanted(&self, identities: &[String]) {
        *self.wanted.borrow_mut() = identities.to_vec();
        if let Some(handle) = self.handle.borrow().as_ref() {
            hand_wanted(handle, identities);
        }
    }

    /// The token of the last connect, or a fresh one, and the SFU room and
    /// identity it is for (067 R2). One that cannot be read is not kept and
    /// not used to connect (R22).
    async fn resolve(&self, fresh_token: bool) -> Result<ResolvedConnection, TransportError> {
        let cached = self.token.borrow().clone();
        let token = match cached {
            Some(token) if !fresh_token => token,
            _ => {
                self.connector
                    .acquire_token(&self.connection_key, &self.ctx)
                    .await?
            }
        };
        match token.resolve() {
            Some(resolved) => {
                *self.token.borrow_mut() = Some(token);
                Ok(resolved)
            }
            None => {
                *self.token.borrow_mut() = None;
                Err(TransportError::Connect(
                    "the SFU token does not name its room and identity; not connecting with it"
                        .into(),
                ))
            }
        }
    }

    /// A new livekit-js room through the delegate, with the token last
    /// resolved; the previous room is closed.
    async fn reconnect(&self) -> Result<mpsc::UnboundedReceiver<ConnectionEvent>, TransportError> {
        let token = self
            .token
            .borrow()
            .clone()
            .ok_or_else(|| TransportError::Connect("no SFU token was obtained".into()))?;
        let (handle, events) = self
            .connector
            .connect(&self.connection_key, &token, self.ctx.e2ee)
            .await?;
        // Before `setWanted`, which subscribes: video held back is not
        // subscribed at all. Every room starts receiving, so only `false` is
        // worth telling.
        if !*self.receive_video.borrow() {
            hand_receive_video(&handle, false);
        }
        hand_wanted(&handle, &self.wanted.borrow());
        let previous = self.handle.borrow_mut().replace(handle);
        if let Some(previous) = previous {
            wasm_bindgen_futures::spawn_local(async move {
                if let Err(error) = call_delegate(&previous, "close", &[]).await {
                    log::debug!("closing the previous room: {error}");
                }
            });
        }
        Ok(events)
    }

    async fn close(&self) -> Result<(), TransportError> {
        let handle = self.handle.borrow().clone();
        match handle {
            Some(handle) => call_delegate(&handle, "close", &[]).await.map(|_| ()),
            None => Ok(()),
        }
    }
}

/// A method of the room handle the page may leave out.
fn optional_method(handle: &JsValue, name: &str) -> Option<Function> {
    Reflect::get(handle, &JsValue::from_str(name))
        .ok()
        .and_then(|method| method.dyn_into::<Function>().ok())
}

/// Calls the room handle's optional `setReceiveVideo(receive)`.
fn hand_receive_video(handle: &JsValue, receive: bool) {
    let Some(method) = optional_method(handle, "setReceiveVideo") else {
        return;
    };
    if let Err(error) = method.call1(handle, &JsValue::from_bool(receive)) {
        log::warn!("media: setReceiveVideo threw: {error:?}");
    }
}

/// `RtcResolvedConstraints` in `ts_types`: what the room handle applies to
/// one stream, with the call-wide receive switch already folded in.
#[derive(Serialize)]
struct WasmResolvedConstraints {
    /// `active`, `paused` (subscribed, nothing sent: resumes at once) or
    /// `off` (released as fully as livekit-js allows).
    demand: &'static str,
    detail: WasmVideoDetail,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WasmVideoDetail {
    Auto,
    Dimensions { width: u32, height: u32 },
    Quality { limit: &'static str },
}

impl From<VideoDetail> for WasmVideoDetail {
    fn from(detail: VideoDetail) -> Self {
        match detail {
            VideoDetail::Auto => Self::Auto,
            VideoDetail::Dimensions(size) => Self::Dimensions {
                width: size.width,
                height: size.height,
            },
            VideoDetail::Quality(limit) => Self::Quality {
                limit: match limit {
                    QualityLimit::Low => "low",
                    QualityLimit::Medium => "medium",
                    QualityLimit::High => "high",
                },
            },
        }
    }
}

impl From<ResolvedConstraints> for WasmResolvedConstraints {
    fn from(resolved: ResolvedConstraints) -> Self {
        Self {
            demand: match resolved.demand {
                StreamDemand::Active => "active",
                StreamDemand::Paused => "paused",
                StreamDemand::Off => "off",
            },
            detail: resolved.detail.into(),
        }
    }
}

/// Calls the room handle's optional `setWanted(identities)`.
fn hand_wanted(handle: &JsValue, identities: &[String]) {
    let Some(method) = optional_method(handle, "setWanted") else {
        return;
    };
    let list: Array = identities.iter().map(|id| JsValue::from_str(id)).collect();
    if let Err(error) = method.call1(handle, &list) {
        log::warn!("media: setWanted threw: {error:?}");
    }
}

/// livekit-js's key ring, through the delegate's `setKey`.
pub(crate) struct JsFrameKeyRing {
    delegate: JsValue,
    ring_size: u16,
}

impl JsFrameKeyRing {
    pub(crate) fn new(delegate: JsValue, ring_size: u16) -> Self {
        Self {
            delegate,
            ring_size,
        }
    }
}

#[async_trait(?Send)]
impl FrameKeyRing for JsFrameKeyRing {
    fn ring_size(&self) -> u16 {
        self.ring_size
    }

    async fn set_key(&self, identity: &str, index: u8, key: Vec<u8>) -> bool {
        let bytes = Uint8Array::from(key.as_slice());
        let result = call_delegate(
            &self.delegate,
            "setKey",
            &[
                &JsValue::from_str(identity),
                &JsValue::from(index),
                &bytes.into(),
            ],
        )
        .await;
        match result {
            // A delegate with nothing to report resolves with undefined;
            // an explicit `false` is a refusal.
            Ok(value) => value.as_bool().unwrap_or(true),
            Err(error) => {
                log::warn!("setKey({identity}, {index}) failed: {error}");
                false
            }
        }
    }
}
