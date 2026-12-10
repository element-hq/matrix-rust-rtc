// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The web media session: the participant roster and connection lifecycle over
//! livekit-js, layered on a call the page has already joined
//! ([`WasmRtcCall`]).
//!
//! The wiring is `matrix_rtc_call_sdk::attach_media`'s, shared with the FFI;
//! frames and publishing stay in livekit-js. Constraints are the core's, as
//! on the FFI, and reach livekit-js through the room handle.
//! The shared `CallEngine` still owns roster reconciliation and the
//! multi-focus connection pool; its actor runs on the JS microtask queue.

use std::sync::Arc;
use std::time::Duration;

use js_sys::{Function, Reflect};
use matrix_rtc_call_sdk::{
    AttachOptions, CallEngine, CallEvent, CallTile, ConnectionState, FrameEncryptionDiagnostic,
    Interruptions, LocalState, MediaAttachment, Participant, StabilityConfig, TileId, TileKind,
    TileRoster, UnableToDecrypt, attach_media, livekit_flows,
};
use matrix_rtc_core::compat::MembershipFormat;
use matrix_rtc_core::{IdentitySubject, JoinedMembership, RtcIdentity, RtcIdentityMapper};
use matrix_rtc_transport::keys::MediaKeyHandler;
use matrix_rtc_transport::livekit::identity_mapper;
use matrix_rtc_transport::{
    Dimensions, FrameEncryptionState, MediaConstraints, QualityLimit, TransportConnection as _,
    VideoDetail,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, watch};
use wasm_bindgen::prelude::*;

use super::transport::{
    JsFrameKeyRing, JsMediaTransport, JsTransportConnection, parse_stream_kind, stream_kind_str,
};
use crate::WasmRtcCall;
use crate::status::{WasmCallStatus, WasmSignallingHealth};
use matrix_rtc_call::CallStatus;

/// The `keyringSize` the page's livekit-js key provider is built with
/// (`web/src/matrix-rtc-call.mjs`): every MSC4143 key index, 0 to 255
/// (spec 038 R38).
const KEY_RING_SIZE: u16 = 256;

/// Tuning for a media session. The call says the rest: its room, slot and
/// `member.id`, the focus its join publishes on, and — through the backend —
/// who we are.
#[derive(Debug, Default, Deserialize)]
struct WasmMediaSessionConfig {
    /// Element Call compatibility generation this room was joined for:
    /// `"msc"` (default) or `"room_state"`; must match the mode the room
    /// was opened in. The participant identity and the token endpoint follow
    /// the published transport, not this.
    #[serde(default)]
    format: Option<String>,
    /// How much the tile order is damped. Omitted takes the defaults; so does
    /// any field left out of the object.
    #[serde(default)]
    stability: Option<WasmStabilityConfig>,
    /// How long our own SFU may stay unreachable before the call ends
    /// (034 R24); omitted takes 60 000.
    #[serde(default)]
    own_reconnect_budget_ms: Option<u64>,
    /// TEMPORARY (spec 049): publish through the homeserver's `get_token`
    /// when our transport names both flows and the homeserver announces it
    /// stable. Omitted is off.
    #[serde(default)]
    allow_livekit_get_token: Option<bool>,
}

/// The tile-order damping a page can set (R10, R11). A product decision
/// rather than a protocol one; each field defaults to what
/// `matrix_rtc_call_sdk::StabilityConfig` uses.
#[derive(Debug, Deserialize)]
struct WasmStabilityConfig {
    /// Sustained voice before a member ranks as speaking; the tile flag is not delayed.
    #[serde(default = "default_promote_ms")]
    promote_ms: u64,
    /// Silence before a speaking member stops ranking as one. Raising this above
    /// `promote_ms` leaves a tile at the top of the order after the speaker
    /// stopped, which reads as a stuck UI.
    #[serde(default = "default_demote_ms")]
    demote_ms: u64,
    /// Reorders inside this window are delivered as one.
    #[serde(default = "default_coalesce_ms")]
    coalesce_ms: u64,
    /// How long frames must fail to decrypt before `unable_to_decrypt` shows.
    #[serde(default = "default_key_grace_ms")]
    key_grace_ms: u64,
}

fn default_promote_ms() -> u64 {
    StabilityConfig::default().promote.as_millis() as u64
}

fn default_demote_ms() -> u64 {
    StabilityConfig::default().demote.as_millis() as u64
}

fn default_coalesce_ms() -> u64 {
    StabilityConfig::default().coalesce.as_millis() as u64
}

fn default_key_grace_ms() -> u64 {
    StabilityConfig::default().key_grace.as_millis() as u64
}

impl From<&WasmStabilityConfig> for StabilityConfig {
    fn from(c: &WasmStabilityConfig) -> Self {
        Self {
            promote: Duration::from_millis(c.promote_ms),
            demote: Duration::from_millis(c.demote_ms),
            coalesce: Duration::from_millis(c.coalesce_ms),
            key_grace: Duration::from_millis(c.key_grace_ms),
        }
    }
}

#[wasm_bindgen]
impl WasmRtcCall {
    /// Attach media to this call: wire frame-key signalling into the core,
    /// start the engine (which connects to every peer's focus), and connect
    /// the own-focus livekit-js room. The `member.id` comes from the join —
    /// the page neither chooses nor passes it.
    ///
    /// `config` is `{ format?, stability?, own_reconnect_budget_ms?,
    /// allow_livekit_get_token? }`, and may be
    /// omitted; the focus is the one the join publishes on, none for a
    /// receive-only call;
    /// `delegate` is the object driving livekit-js (see the module docs of
    /// the transport for its required methods). The delegate may additionally
    /// implement `onParticipants(roster)`, `onRoster(roster)`,
    /// `onLocalState(state)`, `onEvent(event)`, `onStatus(status)` and
    /// `onInterruptions(record)` — the push half of the session, invoked from
    /// spawned pumps for the life of the call. `onRoster`, `onLocalState`,
    /// `onStatus` and `onInterruptions` are called with the value as it is
    /// first; `onStatus` last with the call's end.
    #[wasm_bindgen(js_name = connectMedia)]
    pub async fn connect_media(
        &self,
        #[wasm_bindgen(unchecked_param_type = "MediaSessionConfigIn")] config: JsValue,
        #[wasm_bindgen(unchecked_param_type = "MediaDelegate")] delegate: JsValue,
    ) -> Result<WasmMediaSession, JsValue> {
        let config: WasmMediaSessionConfig = if config.is_undefined() || config.is_null() {
            WasmMediaSessionConfig::default()
        } else {
            serde_wasm_bindgen::from_value(config)
                .map_err(|err| JsError::new(&format!("invalid media session config: {err}")))?
        };

        // Which MatrixRTC generation this room was joined for, read back from
        // the join rather than trusted from this config: it decides the
        // participant identity and the token endpoint, and those disagreeing
        // with the membership we already published is not an error but a
        // silence. The config field is accepted only as a cross-check.
        let compat = self.format();
        if let Some(requested) = config.format.as_deref() {
            let requested = crate::compat::parse_compat(Some(requested))?;
            if requested != compat {
                return Err(JsError::new(&format!(
                    "format {requested:?} disagrees with the mode this room was \
                     joined in ({compat:?}); set the mode on join and drop it here",
                ))
                .into());
            }
        }
        if compat != MembershipFormat::Msc {
            log::info!(
                "media: [{}/{}] connecting in Element Call compatibility mode {compat:?}",
                self.inner().room_id(),
                self.inner().slot_id(),
            );
        }
        // One mapper for the core, the transport, our own identity and the
        // ring: they must not skew.
        let mapper = identity_mapper();
        // Frame encryption: livekit-js owns the key provider; the shared
        // handler forwards every signalled key into it through the delegate.
        let ring = JsFrameKeyRing::new(delegate.clone(), KEY_RING_SIZE);
        // The ring and handler hold `JsValue`s, so they are `!Send` — shared
        // ownership on one thread. The `Arc`s are what the core's and the
        // engine's APIs take.
        #[expect(clippy::arc_with_non_send_sync)]
        let handler = Arc::new(MediaKeyHandler::with_ring(Arc::new(ring)));
        // `allow`, not `expect`: whether clippy fires this depends on the
        // toolchain (1.98 no longer does), and an unfulfilled expectation is
        // itself an error under `-D warnings`.
        let backend = self.backend();
        #[allow(clippy::arc_with_non_send_sync)]
        let transport = Arc::new(JsMediaTransport::new(
            delegate.clone(),
            backend.clone(),
            mapper.clone(),
            livekit_flows(
                self.inner(),
                backend.as_ref(),
                config.allow_livekit_get_token.unwrap_or(false),
            )
            .await,
        ));
        let memberships = self.inner().subscribe_memberships().await;
        let MediaAttachment {
            engine,
            own_connection,
            own_identity,
            events,
        } = attach_media(
            self.inner(),
            transport,
            handler.clone(),
            AttachOptions {
                own_user_id: backend.own_user_id(),
                own_device_id: backend.own_device_id(),
                identity_mapper: mapper.clone(),
                stability: config
                    .stability
                    .as_ref()
                    .map(Into::into)
                    .unwrap_or_default(),
                own_reconnect_budget: config.own_reconnect_budget_ms.map_or(
                    matrix_rtc_transport::pool::OWN_RECONNECT_BUDGET,
                    Duration::from_millis,
                ),
                // The page's livekit-js rooms cannot be handed between
                // connections (034 R25).
                sfu_fallback: false,
            },
        )
        .await
        .map_err(crate::error::attach_error)?;

        // Roster, event, and switch-complete delivery run as spawned pumps
        // owning their receivers, invoking the delegate's optional callbacks.
        // NOT as async session methods: a wasm-bindgen `&mut self` future
        // holds the object borrowed across its awaits, so a parked long-poll
        // would make every other session call throw ("recursive use of an
        // object"). The pumps borrow nothing from the session.
        let identities = RosterIdentities {
            mapper,
            memberships,
            own_identity: own_identity.clone(),
        };
        if let Some(on_participants) = delegate_callback(&delegate, "onParticipants") {
            let mut participants_rx = engine.subscribe_participants();
            let identities = identities.clone();
            wasm_bindgen_futures::spawn_local(async move {
                while participants_rx.changed().await.is_ok() {
                    let roster: Vec<Participant> = participants_rx.borrow_and_update().clone();
                    let roster: Vec<WasmParticipant> = roster
                        .iter()
                        .map(|participant| to_wasm_participant(&identities, participant))
                        .collect();
                    match crate::to_js(&roster) {
                        Ok(roster) => {
                            let _ = on_participants.call1(&JsValue::NULL, &roster);
                        }
                        Err(error) => log::warn!("media: roster did not serialize: {error}"),
                    }
                }
            });
        }
        if let Some(on_roster) = delegate_callback(&delegate, "onRoster") {
            let identities = identities.clone();
            pump_watch(
                engine.subscribe_tiles(),
                on_roster,
                "tile roster",
                move |roster| WasmTileRoster::new(&identities, roster),
            );
        }
        if let Some(on_local_state) = delegate_callback(&delegate, "onLocalState") {
            let identities = identities.clone();
            pump_watch(
                engine.subscribe_local_state(),
                on_local_state,
                "local state",
                move |state| {
                    state
                        .as_ref()
                        .map(|state| WasmLocalState::new(&identities, state))
                },
            );
        }
        if let Some(on_event) = delegate_callback(&delegate, "onEvent") {
            let mut events = events;
            wasm_bindgen_futures::spawn_local(async move {
                loop {
                    match events.recv().await {
                        Ok(event) => {
                            let event = WasmCallEvent::from(event);
                            match crate::to_js(&event) {
                                Ok(event) => {
                                    let _ = on_event.call1(&JsValue::NULL, &event);
                                }
                                Err(error) => {
                                    log::warn!("media: event did not serialize: {error}")
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(missed)) => {
                            log::warn!("media: event consumer lagged, {missed} event(s) dropped");
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            });
        }

        if let Some(on_interruptions) = delegate_callback(&delegate, "onInterruptions") {
            let mut interruptions = engine.subscribe_interruptions();
            interruptions.mark_changed();
            wasm_bindgen_futures::spawn_local(async move {
                while interruptions.changed().await.is_ok() {
                    let record = WasmInterruptions::from(interruptions.borrow_and_update().clone());
                    match crate::to_js(&record) {
                        Ok(record) => {
                            let _ = on_interruptions.call1(&JsValue::NULL, &record);
                        }
                        Err(error) => log::warn!("media: interruptions did not serialize: {error}"),
                    }
                }
            });
        }

        if let Some(on_status) = delegate_callback(&delegate, "onStatus") {
            let mut status = self.inner().subscribe_status();
            status.mark_changed();
            wasm_bindgen_futures::spawn_local(async move {
                while status.changed().await.is_ok() {
                    let current = status.borrow_and_update().clone();
                    let ended = matches!(current, CallStatus::Ended { .. });
                    match crate::to_js(&WasmCallStatus::from(current)) {
                        Ok(value) => {
                            let _ = on_status.call1(&JsValue::NULL, &value);
                        }
                        Err(error) => log::warn!("media: status did not serialize: {error}"),
                    }
                    if ended {
                        break;
                    }
                }
            });
        }

        Ok(WasmMediaSession {
            engine,
            own_connection,
            _handler: handler,
            identities,
            own_identity,
        })
    }
}

/// Calls `callback` with the watched value as it is now, then after each
/// change, for as long as the sender lives: a pump owning its receiver, so it
/// borrows nothing from the session.
fn pump_watch<T, W>(
    mut receiver: watch::Receiver<T>,
    callback: Function,
    what: &'static str,
    convert: impl Fn(&T) -> W + 'static,
) where
    T: 'static,
    W: Serialize,
{
    receiver.mark_changed();
    wasm_bindgen_futures::spawn_local(async move {
        while receiver.changed().await.is_ok() {
            let value = convert(&receiver.borrow_and_update());
            match crate::to_js(&value) {
                Ok(value) => {
                    let _ = callback.call1(&JsValue::NULL, &value);
                }
                Err(error) => log::warn!("media: {what} did not serialize: {error}"),
            }
        }
    });
}

/// An optional delegate callback, by name.
fn delegate_callback(delegate: &JsValue, name: &str) -> Option<Function> {
    Reflect::get(delegate, &JsValue::from_str(name))
        .ok()
        .filter(|method| !method.is_undefined())
        .and_then(|method| method.dyn_into::<Function>().ok())
}

/// A live media session on a joined slot: the participant roster (with the
/// livekit-js identity of each entry). Media itself — tracks, publishing,
/// rendering — stays in livekit-js; join roster entries to
/// `room.getParticipantByIdentity(rtc_identity)`.
///
/// Roster changes, call events and the call's status arrive through the
/// delegate's `onParticipants` / `onRoster` / `onLocalState` / `onEvent` /
/// `onStatus` / `onInterruptions` callbacks, registered at
/// [`WasmRtcCall::connect_media`] time.
///
/// Ends with the call; [`WasmMediaSession::disconnect`] ends it while staying
/// joined.
#[wasm_bindgen]
pub struct WasmMediaSession {
    engine: CallEngine,
    /// The own-focus connection; `None` for a receive-only call.
    own_connection: Option<JsTransportConnection>,
    /// Keeps the key handler alive alongside the session for clarity; the
    /// core's encryption manager also holds it.
    _handler: Arc<MediaKeyHandler>,
    identities: RosterIdentities,
    own_identity: String,
}

/// What a roster entry's livekit-js identity derives from: the transport the
/// member publishes on, which the roster does not carry, so it is looked up in
/// the call's memberships.
#[derive(Clone)]
struct RosterIdentities {
    mapper: RtcIdentityMapper,
    memberships: watch::Receiver<Vec<JoinedMembership>>,
    own_identity: String,
}

impl RosterIdentities {
    fn identity_of(&self, member_id: &str, is_local: bool) -> Option<RtcIdentity> {
        if is_local {
            return Some(RtcIdentity::Single(self.own_identity.clone()));
        }
        let memberships = self.memberships.borrow();
        let membership = memberships
            .iter()
            .find(|membership| membership.member_id == member_id)?;
        (self.mapper)(&IdentitySubject {
            user_id: &membership.sender,
            device_id: membership.origin.sender_device_id(),
            member_id: &membership.member_id,
            transports: &membership.transports,
        })
    }

    /// Every livekit-js identity the member may hold: see `rtc_identities` on
    /// [`WasmParticipant`].
    fn candidates(&self, member_id: &str, is_local: bool) -> Vec<String> {
        self.identity_of(member_id, is_local)
            .iter()
            .flat_map(|identity| identity.candidates().map(str::to_owned))
            .collect()
    }
}

#[wasm_bindgen]
impl WasmMediaSession {
    /// The tile roster: every remote tile in rank order, with full records
    /// for the declared detail window (all of them until one is declared).
    /// Our own tile is not in it: see [`Self::local_state`].
    #[wasm_bindgen(unchecked_return_type = "RtcTileRoster")]
    pub fn roster(&self) -> Result<JsValue, JsError> {
        crate::to_js(&WasmTileRoster::new(&self.identities, &self.engine.tiles()))
            .map_err(|err| JsError::new(&err.to_string()))
    }

    /// Our own tile and whether we share our screen; `null` until our own
    /// membership is on the roster.
    #[wasm_bindgen(js_name = localState, unchecked_return_type = "RtcLocalState | null")]
    pub fn local_state(&self) -> Result<JsValue, JsError> {
        let state = self
            .engine
            .local_state()
            .map(|state| WasmLocalState::new(&self.identities, &state));
        crate::to_js(&state).map_err(|err| JsError::new(&err.to_string()))
    }

    /// Declares which tiles get full records in the roster: ranks
    /// `[offset, offset + len)`, plus `also` wherever those rank (a tile
    /// shown full screen, say). Declare what you compose, not what is
    /// visible. The default is everything.
    #[wasm_bindgen(js_name = setDetailWindow)]
    pub fn set_detail_window(
        &self,
        offset: u32,
        len: u32,
        #[wasm_bindgen(unchecked_param_type = "RtcTileId[] | undefined")] also: JsValue,
    ) -> Result<(), JsError> {
        let also: Vec<WasmTileId> = if also.is_undefined() || also.is_null() {
            Vec::new()
        } else {
            serde_wasm_bindgen::from_value(also)
                .map_err(|err| JsError::new(&format!("invalid tile ids: {err}")))?
        };
        self.engine
            .set_detail_window(offset, len, also.into_iter().map(TileId::from));
        Ok(())
    }

    /// How one stream of one member is received: `{ enabled?, visible?,
    /// detail? }`, each defaulting to receiving it all. `visible: false`
    /// pauses it (subscribed, nothing sent, resumes at once); `enabled:
    /// false` releases it; `detail` asks for the size it is drawn at
    /// (`{ type: "dimensions", width, height }`, device pixels) or a quality
    /// (`{ type: "quality", limit }`). Debounced, kept for the member's life,
    /// and applied again whenever the stream appears, so it may be set before
    /// it exists. Through the room handle's `applyConstraints`: a page whose
    /// handle has none receives everything as before.
    #[wasm_bindgen(js_name = setConstraints)]
    pub fn set_constraints(
        &self,
        member_id: String,
        #[wasm_bindgen(unchecked_param_type = "RtcStreamKind")] kind: String,
        #[wasm_bindgen(unchecked_param_type = "MediaConstraintsIn")] constraints: JsValue,
    ) -> Result<(), JsError> {
        let kind = parse_stream_kind(&kind)
            .ok_or_else(|| JsError::new(&format!("unknown stream kind {kind:?}")))?;
        let constraints: WasmMediaConstraintsIn = serde_wasm_bindgen::from_value(constraints)
            .map_err(|err| JsError::new(&format!("invalid constraints: {err}")))?;
        self.engine
            .set_constraints(member_id, kind, constraints.into());
        Ok(())
    }

    /// Whether other members' video is received (055): `false` pauses every
    /// remote camera and screen share, now and as they come, whatever their
    /// own constraints say; audio is untouched. `true` returns each to its
    /// own constraints. Through the room handle's `setReceiveVideo`.
    #[wasm_bindgen(js_name = setReceiveVideo)]
    pub fn set_receive_video(&self, receive: bool) {
        self.engine.set_receive_video(receive);
    }

    /// The last [`Self::set_receive_video`]; `true` until the first.
    #[wasm_bindgen(getter, js_name = receivesVideo)]
    pub fn receives_video(&self) -> bool {
        self.engine.receives_video()
    }

    /// Ranks tiles by what members are doing only past `tiles` remote tiles;
    /// at or below it they keep join order, heroes first, so a small call
    /// does not shuffle. A hint: what fits on screen is a good value. The
    /// default, 0, always ranks.
    #[wasm_bindgen(js_name = setRankingThreshold)]
    pub fn set_ranking_threshold(&self, tiles: u32) {
        self.engine.set_ranking_threshold(tiles);
    }

    /// The current roster. `rtc_identity` is the livekit-js participant
    /// identity, when derivable.
    #[wasm_bindgen(unchecked_return_type = "RtcParticipant[]")]
    pub fn participants(&self) -> Result<JsValue, JsError> {
        let roster: Vec<WasmParticipant> = self
            .engine
            .participants()
            .iter()
            .map(|participant| to_wasm_participant(&self.identities, participant))
            .collect();
        crate::to_js(&roster).map_err(|err| JsError::new(&err.to_string()))
    }

    /// What is interrupting the call now, cause by cause (034 R38).
    #[wasm_bindgen(unchecked_return_type = "RtcInterruptions")]
    pub fn interruptions(&self) -> Result<JsValue, JsError> {
        crate::to_js(&WasmInterruptions::from(self.engine.interruptions()))
            .map_err(|err| JsError::new(&err.to_string()))
    }

    /// Participants on an SFU whose membership we have not received, by
    /// livekit-js identity (spec 038 R25): listed once unmapped for 10 s
    /// while signalling is healthy, apart from `interruptions()`.
    #[wasm_bindgen(js_name = unverifiedParticipants)]
    pub fn unverified_participants(&self) -> Vec<String> {
        self.engine.unverified_participants()
    }

    /// Our own livekit-js participant identity: the MSC4195 hash when we
    /// publish on a transport naming only an SFU `url`, else the legacy
    /// `{user}:{device}` the JWT service's `/sfu/get` mints.
    #[wasm_bindgen(js_name = ownRtcIdentity)]
    pub fn own_rtc_identity(&self) -> String {
        self.own_identity.clone()
    }

    /// The connection key of the own-focus room, under which the delegate's
    /// `connect` received it; `undefined` for a receive-only call. Opaque: it
    /// identifies the token flow and its target, not just a URL.
    #[wasm_bindgen(js_name = ownConnectionKey)]
    pub fn own_connection_key(&self) -> Option<String> {
        self.own_connection
            .as_ref()
            .map(|connection| connection.connection_key().to_owned())
    }

    /// End the media session while staying joined. After leaving it is not
    /// needed, and would call the delegate's `close` a second time.
    pub async fn disconnect(&mut self) -> Result<(), JsError> {
        self.engine.shutdown().await;
        let Some(connection) = &self.own_connection else {
            return Ok(());
        };
        connection
            .close()
            .await
            .map_err(|error| JsError::new(&error.to_string()))
    }
}

fn to_wasm_participant(
    identities: &RosterIdentities,
    participant: &Participant,
) -> WasmParticipant {
    // Derived as `remote_identity` derives it: none when the member cannot
    // be reached on the media plane either.
    let rtc_identities = identities.candidates(&participant.member_id, participant.is_local);
    WasmParticipant {
        member_id: participant.member_id.clone(),
        user_id: participant.user_id.clone(),
        device_id: participant.device_id.clone(),
        is_local: participant.is_local,
        connection: connection_str(participant.connection),
        unable_to_decrypt: participant.unable_to_decrypt.map(unable_to_decrypt_str),
        rtc_identity: rtc_identities.first().cloned(),
        rtc_identities,
        hand_raised_at_ms: participant.hand_raised_at_ms,
        hand_raised_position: participant.hand_raised_position,
        streams: participant
            .streams
            .iter()
            .map(|stream| WasmStreamState {
                kind: stream_kind_str(stream.kind),
                muted: stream.muted,
            })
            .collect(),
    }
}

/// `RtcConnectionState` in `ts_types`.
fn connection_str(state: ConnectionState) -> &'static str {
    match state {
        ConnectionState::Connected => "connected",
        ConnectionState::Connecting => "connecting",
        ConnectionState::Reconnecting => "reconnecting",
        ConnectionState::Unreachable => "unreachable",
    }
}

/// `RtcUnableToDecrypt` in `ts_types`.
fn unable_to_decrypt_str(reason: UnableToDecrypt) -> &'static str {
    match reason {
        UnableToDecrypt::MissingKey => "missing_key",
        UnableToDecrypt::BadKey => "bad_key",
        UnableToDecrypt::NotEncrypted => "not_encrypted",
    }
}

/// `RtcInterruptions` in `ts_types`.
#[derive(Serialize)]
struct WasmInterruptions {
    signalling: WasmSignallingHealth,
    own_membership_lapsed: bool,
    own_media: &'static str,
    members_reconnecting: Vec<String>,
    members_unreachable: Vec<String>,
    unable_to_decrypt: Vec<String>,
    unmappable: Vec<String>,
}

impl From<Interruptions> for WasmInterruptions {
    fn from(record: Interruptions) -> Self {
        Self {
            signalling: record.signalling.into(),
            own_membership_lapsed: record.own_membership_lapsed,
            own_media: connection_str(record.own_media),
            members_reconnecting: record.members_reconnecting,
            members_unreachable: record.members_unreachable,
            unable_to_decrypt: record.unable_to_decrypt,
            unmappable: record.unmappable,
        }
    }
}

/// `MediaConstraintsIn` in `ts_types`.
#[derive(Deserialize)]
struct WasmMediaConstraintsIn {
    #[serde(default = "yes")]
    enabled: bool,
    #[serde(default = "yes")]
    visible: bool,
    #[serde(default)]
    detail: WasmVideoDetailIn,
}

fn yes() -> bool {
    true
}

#[derive(Default, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WasmVideoDetailIn {
    #[default]
    Auto,
    Dimensions {
        width: u32,
        height: u32,
    },
    Quality {
        limit: WasmQualityLimit,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum WasmQualityLimit {
    Low,
    Medium,
    High,
}

impl From<WasmMediaConstraintsIn> for MediaConstraints {
    fn from(constraints: WasmMediaConstraintsIn) -> Self {
        Self {
            enabled: constraints.enabled,
            visible: constraints.visible,
            detail: match constraints.detail {
                WasmVideoDetailIn::Auto => VideoDetail::Auto,
                WasmVideoDetailIn::Dimensions { width, height } => {
                    VideoDetail::Dimensions(Dimensions { width, height })
                }
                WasmVideoDetailIn::Quality { limit } => VideoDetail::Quality(match limit {
                    WasmQualityLimit::Low => QualityLimit::Low,
                    WasmQualityLimit::Medium => QualityLimit::Medium,
                    WasmQualityLimit::High => QualityLimit::High,
                }),
            },
        }
    }
}

/// `RtcTileKind` in `ts_types`.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WasmTileKind {
    Person,
    ScreenShare,
}

impl From<TileKind> for WasmTileKind {
    fn from(kind: TileKind) -> Self {
        match kind {
            TileKind::Person => Self::Person,
            TileKind::ScreenShare => Self::ScreenShare,
        }
    }
}

impl From<WasmTileKind> for TileKind {
    fn from(kind: WasmTileKind) -> Self {
        match kind {
            WasmTileKind::Person => Self::Person,
            WasmTileKind::ScreenShare => Self::ScreenShare,
        }
    }
}

/// `RtcTileId` in `ts_types`.
#[derive(Serialize, Deserialize)]
struct WasmTileId {
    member_id: String,
    kind: WasmTileKind,
}

impl From<&TileId> for WasmTileId {
    fn from(id: &TileId) -> Self {
        Self {
            member_id: id.member_id.clone(),
            kind: id.kind.into(),
        }
    }
}

impl From<WasmTileId> for TileId {
    fn from(id: WasmTileId) -> Self {
        Self {
            member_id: id.member_id,
            kind: id.kind.into(),
        }
    }
}

/// `RtcTileRef` in `ts_types`.
#[derive(Serialize)]
struct WasmTileRef {
    id: WasmTileId,
    user_id: String,
    hero: bool,
}

/// `RtcCallTile` in `ts_types`.
#[derive(Serialize)]
struct WasmCallTile {
    member_id: String,
    kind: WasmTileKind,
    user_id: String,
    device_id: Option<String>,
    hero: bool,
    has_video: bool,
    microphone_muted: bool,
    speaking: bool,
    hand_raised_at_ms: Option<u64>,
    hand_raised_position: Option<u32>,
    joined_at_ms: Option<u64>,
    connection: &'static str,
    unable_to_decrypt: Option<&'static str>,
    /// As on [`WasmParticipant`]: the join keys for the tile's livekit-js
    /// tracks.
    rtc_identities: Vec<String>,
}

impl WasmCallTile {
    fn new(identities: &RosterIdentities, tile: &CallTile, is_local: bool) -> Self {
        Self {
            member_id: tile.member_id.clone(),
            kind: tile.kind.into(),
            user_id: tile.user_id.clone(),
            device_id: tile.device_id.clone(),
            hero: tile.hero,
            has_video: tile.has_video,
            microphone_muted: tile.microphone_muted,
            speaking: tile.speaking,
            hand_raised_at_ms: tile.hand_raised_at_ms,
            hand_raised_position: tile.hand_raised_position,
            joined_at_ms: tile.joined_at_ms,
            connection: connection_str(tile.connection),
            unable_to_decrypt: tile.unable_to_decrypt.map(unable_to_decrypt_str),
            rtc_identities: identities.candidates(&tile.member_id, is_local),
        }
    }
}

/// `RtcTileRoster` in `ts_types`.
#[derive(Serialize)]
struct WasmTileRoster {
    order: Vec<WasmTileRef>,
    detail: Vec<WasmCallTile>,
}

impl WasmTileRoster {
    fn new(identities: &RosterIdentities, roster: &TileRoster) -> Self {
        Self {
            order: roster
                .order
                .iter()
                .map(|tile| WasmTileRef {
                    id: (&tile.id).into(),
                    user_id: tile.user_id.clone(),
                    hero: tile.hero,
                })
                .collect(),
            // The roster holds remote tiles only.
            detail: roster
                .detail
                .iter()
                .map(|tile| WasmCallTile::new(identities, tile, false))
                .collect(),
        }
    }
}

/// `RtcLocalState` in `ts_types`.
#[derive(Serialize)]
struct WasmLocalState {
    tile: WasmCallTile,
    is_screen_sharing: bool,
}

impl WasmLocalState {
    fn new(identities: &RosterIdentities, state: &LocalState) -> Self {
        Self {
            tile: WasmCallTile::new(identities, &state.tile, true),
            is_screen_sharing: state.is_screen_sharing,
        }
    }
}

/// One published stream on a roster entry.
#[derive(Serialize)]
struct WasmStreamState {
    kind: &'static str,
    muted: bool,
}

/// A roster entry, as JS sees it.
#[derive(Serialize)]
struct WasmParticipant {
    member_id: String,
    user_id: String,
    device_id: Option<String>,
    is_local: bool,
    connection: &'static str,
    unable_to_decrypt: Option<&'static str>,
    /// The livekit-js participant identity, when derivable — the join key for
    /// `room.getParticipantByIdentity()`. The first of `rtc_identities`.
    rtc_identity: Option<String>,
    /// Every identity the participant may hold on the SFU: two while their
    /// transport names both token flows (spec 049, temporary), else at most
    /// one. Join on whichever the room has.
    rtc_identities: Vec<String>,
    streams: Vec<WasmStreamState>,
    /// When the participant raised their hand (ms since the epoch); `None`
    /// while it is down.
    hand_raised_at_ms: Option<u64>,
    /// Place in the raised-hand queue, 1 for the earliest; `None` while down.
    hand_raised_position: Option<u32>,
}

/// A call event, as JS sees it: `{ type, ...fields }`, snake_case throughout
/// like the rest of this binding.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WasmCallEvent {
    /// Someone joined while we were in the call; see the core's `CallEvent`.
    ParticipantJoined {
        member_id: String,
        user_id: String,
        /// Memberships in the call after this change, ourselves included.
        participant_count: u32,
    },
    /// Someone left while we were in the call; see the core's `CallEvent`.
    ParticipantLeft {
        member_id: String,
        /// Memberships in the call after this change, ourselves included.
        participant_count: u32,
    },
    StreamStarted {
        member_id: String,
        kind: &'static str,
    },
    StreamStopped {
        member_id: String,
        kind: &'static str,
    },
    StreamMuted {
        member_id: String,
        kind: &'static str,
    },
    StreamUnmuted {
        member_id: String,
        kind: &'static str,
    },
    ActiveSpeakers {
        speakers: Vec<WasmSpeaker>,
    },
    HandRaised {
        member_id: String,
        raised_at_ms: u64,
    },
    HandLowered {
        member_id: String,
    },
    /// Transient; `sound` is the asset base name to play (`generic` when it has none of its own).
    Reaction {
        member_id: String,
        emoji: String,
        name: String,
        sound: String,
    },
    /// `identity` is the transport identity the key installed under: keys
    /// held before media connects surface while `connectMedia` is still
    /// pending, before the page has a session to look a roster up on.
    KeyImported {
        member_id: String,
        identity: String,
        key_index: u8,
    },
    FrameEncryptionState {
        member_id: String,
        state: &'static str,
        /// Key indices installed for the member, when any are — the half of a
        /// failure diagnosis the media layer knows.
        installed_key_indices: Option<Vec<u8>>,
    },
    KeyDiscarded {
        member_id: String,
        key_index: Option<u8>,
        sender_user_id: Option<String>,
        sender_device_id: Option<String>,
        /// Machine-readable rejection: `cleartext | sender_not_confirmed |
        /// room_mismatch | sender_mismatch | unverifiable_device |
        /// device_mismatch`.
        reason_code: &'static str,
        /// Human-readable rejection, with the mismatch details.
        reason: String,
    },
    UnknownParticipant {
        identity: String,
    },
}

#[derive(Serialize)]
struct WasmSpeaker {
    member_id: String,
    level: f32,
}

fn encryption_state_str(state: FrameEncryptionState) -> &'static str {
    match state {
        FrameEncryptionState::Ok => "ok",
        FrameEncryptionState::MissingKey => "missing_key",
        FrameEncryptionState::DecryptionFailed => "decryption_failed",
        FrameEncryptionState::EncryptionFailed => "encryption_failed",
        FrameEncryptionState::InternalError => "internal_error",
    }
}

fn rejection_code(rejection: &matrix_rtc_core::KeyRejection) -> &'static str {
    use matrix_rtc_core::KeyRejection;
    match rejection {
        KeyRejection::Cleartext => "cleartext",
        KeyRejection::SenderNotConfirmed => "sender_not_confirmed",
        KeyRejection::RoomMismatch { .. } => "room_mismatch",
        KeyRejection::SenderMismatch { .. } => "sender_mismatch",
        KeyRejection::UnverifiableDevice => "unverifiable_device",
        KeyRejection::DeviceMismatch { .. } => "device_mismatch",
    }
}

impl From<CallEvent> for WasmCallEvent {
    fn from(event: CallEvent) -> Self {
        match event {
            CallEvent::ParticipantJoined {
                member_id,
                user_id,
                participant_count,
            } => Self::ParticipantJoined {
                member_id,
                user_id,
                participant_count,
            },
            CallEvent::ParticipantLeft {
                member_id,
                participant_count,
            } => Self::ParticipantLeft {
                member_id,
                participant_count,
            },
            CallEvent::StreamStarted { member_id, kind } => Self::StreamStarted {
                member_id,
                kind: stream_kind_str(kind),
            },
            CallEvent::StreamStopped { member_id, kind } => Self::StreamStopped {
                member_id,
                kind: stream_kind_str(kind),
            },
            CallEvent::StreamMuted { member_id, kind } => Self::StreamMuted {
                member_id,
                kind: stream_kind_str(kind),
            },
            CallEvent::StreamUnmuted { member_id, kind } => Self::StreamUnmuted {
                member_id,
                kind: stream_kind_str(kind),
            },
            CallEvent::ActiveSpeakers { speakers } => Self::ActiveSpeakers {
                speakers: speakers
                    .into_iter()
                    .map(|speaker| WasmSpeaker {
                        member_id: speaker.member_id,
                        level: speaker.level,
                    })
                    .collect(),
            },
            CallEvent::KeyImported {
                member_id,
                identity,
                key_index,
            } => Self::KeyImported {
                member_id,
                identity,
                key_index,
            },
            CallEvent::FrameEncryptionState {
                member_id,
                state,
                diagnostic,
            } => Self::FrameEncryptionState {
                member_id,
                state: encryption_state_str(state),
                installed_key_indices: match diagnostic {
                    FrameEncryptionDiagnostic::KeysInstalled { key_indices } => Some(key_indices),
                    FrameEncryptionDiagnostic::NoKeyInstalled => Some(Vec::new()),
                    FrameEncryptionDiagnostic::NotApplicable => None,
                },
            },
            CallEvent::KeyDiscarded {
                member_id,
                key_index,
                sender_user_id,
                sender_device_id,
                reason,
            } => Self::KeyDiscarded {
                member_id,
                key_index,
                sender_user_id,
                sender_device_id,
                reason_code: rejection_code(&reason),
                reason: reason.to_string(),
            },
            CallEvent::HandRaised {
                member_id,
                raised_at_ms,
            } => Self::HandRaised {
                member_id,
                raised_at_ms,
            },
            CallEvent::HandLowered { member_id } => Self::HandLowered { member_id },
            CallEvent::Reaction {
                member_id,
                emoji,
                name,
                sound,
            } => Self::Reaction {
                member_id,
                emoji,
                name,
                sound,
            },
            CallEvent::UnknownParticipant { identity } => Self::UnknownParticipant { identity },
        }
    }
}
