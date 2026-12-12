// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! WebAssembly bindings for the MatrixRTC core.
//!
//! The page implements one `MatrixBackendHost` object (sends and
//! subscriptions) over its Matrix client. A `WasmRtcClient` over it opens a
//! `WasmRtcRoom` per room, which the library feeds itself, and joining a slot
//! returns a `WasmRtcCall`. JS-shaped payloads are converted into core DTOs here
//! so the core stays independent from wasm/JS types.
//!
//! # Only built for `wasm32`
//!
//! The crate body is `cfg`-gated to `wasm32` because it cannot compile anywhere
//! else: its futures wrap JS promises and are therefore `!Send`, while
//! `matrix-rtc-core`'s backend trait is `Send` on every target *but* wasm32
//! (see [`matrix_rtc_core::MatrixBackend`]). On other targets this compiles
//! to an empty crate so a workspace-wide `cargo check`/`clippy` still passes.
//!
//! Check it explicitly:
//!
//! ```sh
//! cargo check -p matrix-rtc-wasm --target wasm32-unknown-unknown
//! ```
#![cfg(target_arch = "wasm32")]

use std::sync::Arc;

use matrix_rtc_call::{
    CallJoinOptions, CallKind, GroupNotify, JoinTransport, Mentions, RingConfig,
};
use matrix_rtc_core::RoomOptions;
use matrix_rtc_core::compat::{DialectBackend, MembershipFormat};
use matrix_rtc_core::{EncryptionConfig, LeaveSessionParams, MatrixBackend, SlotEncryption};

mod backend;
mod compat;
mod error;
mod logging;
mod media;
mod status;
mod ts_types;
pub use backend::{JsBackend, WasmRoomSink, WasmToDeviceSink};
pub use logging::{init_logging, log_event};
pub use media::{WasmConnectionEventSink, WasmMediaSession};
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, RwLockReadGuard};
use wasm_bindgen::prelude::*;

type Room = matrix_rtc_call::RtcRoom<JsBackend>;
type Call = matrix_rtc_call::RtcCall<JsBackend>;

fn js_error(error: impl std::fmt::Display) -> JsError {
    JsError::new(&error.to_string())
}

/// What is handed to the page, as `ts_types` declares it: `None` as `null`
/// (serde-wasm-bindgen's default leaves the field `undefined`, which a
/// `| null` check misses) and maps as plain objects.
pub(crate) fn to_js<T: Serialize + ?Sized>(
    value: &T,
) -> Result<JsValue, serde_wasm_bindgen::Error> {
    value.serialize(&serde_wasm_bindgen::Serializer::json_compatible())
}

#[wasm_bindgen]
/// One per Matrix session, over the page's `MatrixBackendHost`. Creating it
/// does no I/O; [`Self::room`] opens the rooms the page has calls in.
pub struct WasmRtcClient {
    client: matrix_rtc_call::RtcClient<JsBackend>,
}

#[wasm_bindgen]
impl WasmRtcClient {
    #[wasm_bindgen(constructor)]
    pub fn new(#[wasm_bindgen(unchecked_param_type = "MatrixBackendHost")] host: JsValue) -> Self {
        log::info!("client: created over the host backend");
        // `Rc` is not an option: the core takes `Arc<T>` on every target.
        #[allow(clippy::arc_with_non_send_sync)]
        let backend = Arc::new(JsBackend::new(host));
        Self {
            client: matrix_rtc_call::RtcClient::new(backend),
        }
    }

    /// Whether the homeserver is answering the library's sends (034 R9), as
    /// `RtcSignallingHealth`.
    #[wasm_bindgen(getter, js_name = signallingHealth, unchecked_return_type = "RtcSignallingHealth")]
    pub fn signalling_health(&self) -> Result<JsValue, JsError> {
        signalling_health_value(self.client.signalling_health())
    }

    /// Calls `callback` with the signalling health now, then on each change,
    /// for as long as the client lives. Live before any call or media exists.
    #[wasm_bindgen(js_name = onSignallingHealth)]
    pub fn on_signalling_health(
        &self,
        #[wasm_bindgen(unchecked_param_type = "(health: RtcSignallingHealth) => void")]
        callback: js_sys::Function,
    ) {
        let mut health = self.client.subscribe_signalling_health();
        health.mark_changed();
        matrix_rtc_core::executor::spawn(async move {
            while health.changed().await.is_ok() {
                let value = *health.borrow_and_update();
                match signalling_health_value(value) {
                    Ok(value) => {
                        if let Err(error) = callback.call1(&JsValue::NULL, &value) {
                            log::warn!("client: onSignallingHealth callback threw: {error:?}");
                        }
                    }
                    Err(error) => {
                        log::warn!("client: signalling health not serialisable: {error:?}")
                    }
                }
            }
        });
    }

    /// Reports the page's Matrix client offline, or online once a request to
    /// the homeserver has succeeded since it was offline — never on sync
    /// merely starting (034 R11). Online retries every pending send at once.
    /// Optional: without it the library goes by its own sends.
    #[wasm_bindgen(js_name = reportConnectivity)]
    pub fn report_connectivity(&self, online: bool) {
        self.client.report_connectivity(online);
    }

    /// Whether our homeserver offers what the MSC format needs (spec 038
    /// R45), as `{ missing, warnings }`, each a list of `"matrix_rtc"`,
    /// `"sticky_events"`, `"delayed_events"` or `"livekit_transport"`.
    /// `serverFeatures` are the `unstable_features` of `/versions` that are
    /// on (the host's `serverFeatures()`); the transports are asked of the
    /// host. Never picks the format.
    #[wasm_bindgen(js_name = mscSupport, unchecked_return_type = "MscSupport")]
    pub async fn msc_support(&self, server_features: Vec<String>) -> Result<JsValue, JsError> {
        let support = self
            .client
            .msc_support(&server_features)
            .await
            .map_err(|error| JsError::new(&error.to_string()))?;
        let name = |requirement: &matrix_rtc_core::MscRequirement| match requirement {
            matrix_rtc_core::MscRequirement::MatrixRtc => "matrix_rtc",
            matrix_rtc_core::MscRequirement::StickyEvents => "sticky_events",
            matrix_rtc_core::MscRequirement::DelayedEvents => "delayed_events",
            matrix_rtc_core::MscRequirement::LiveKitTransport => "livekit_transport",
        };
        let names =
            |list: &[matrix_rtc_core::MscRequirement]| list.iter().map(name).collect::<Vec<_>>();
        serde_json::json!({
            "missing": names(&support.missing),
            "warnings": names(&support.warnings),
        })
        .serialize(&serde_wasm_bindgen::Serializer::json_compatible())
        .map_err(|error| JsError::new(&error.to_string()))
    }

    /// Opens a room: the library subscribes to what the room needs in the
    /// given mode and applies its current state. Resolves once that state is
    /// applied, so a `joinCall` issued afterwards sees it.
    ///
    /// Opening a room that already has a live room object rejects. Freeing the
    /// returned room ends its subscriptions without leaving; `close` leaves
    /// first.
    ///
    /// `options` is `{ format?: "msc" | "room_state" }`.
    pub async fn room(
        &self,
        room_id: String,
        #[wasm_bindgen(unchecked_param_type = "RoomOptionsIn | null | undefined")] options: JsValue,
    ) -> Result<WasmRtcRoom, JsValue> {
        let options: Option<WasmRoomOptions> = serde_wasm_bindgen::from_value(options)
            .map_err(|err| JsError::new(&format!("invalid room options: {err}")))?;
        let compat = compat::parse_compat(
            options
                .as_ref()
                .and_then(|options| options.format.as_deref()),
        )?;
        log::info!("client: [{room_id}] opening in {compat:?} mode");
        let room = self
            .client
            .room(room_id.clone(), RoomOptions { format: compat })
            .await
            .map_err(error::rtc_error)?;
        room.seeded().await;
        log::info!("client: [{room_id}] open and seeded");
        Ok(WasmRtcRoom {
            room_id,
            room: RwLock::new(Some(room)),
        })
    }
}

fn signalling_health_value(health: matrix_rtc_call::SignallingHealth) -> Result<JsValue, JsError> {
    to_js(&status::WasmSignallingHealth::from(health)).map_err(js_error)
}

#[wasm_bindgen]
/// One open room. Everything room-scoped is here; our own participation is on
/// the [`WasmRtcCall`] that `joinCall` returns.
pub struct WasmRtcRoom {
    room_id: String,
    /// `None` once closed.
    room: RwLock<Option<Room>>,
}

impl WasmRtcRoom {
    async fn open(&self) -> Result<RwLockReadGuard<'_, Room>, JsError> {
        RwLockReadGuard::try_map(self.room.read().await, Option::as_ref)
            .map_err(|_| JsError::new(&format!("{} has been closed", self.room_id)))
    }
}

#[wasm_bindgen]
impl WasmRtcRoom {
    #[wasm_bindgen(getter, js_name = roomId)]
    pub fn room_id(&self) -> String {
        self.room_id.clone()
    }

    /// Everything the room believes — its state, and every candidate member
    /// of each slot with why it is or is not joined — as a JSON string.
    #[wasm_bindgen(js_name = debugSnapshot)]
    pub async fn debug_snapshot(&self) -> Result<String, JsError> {
        Ok(self.open().await?.debug_snapshot().await.to_string())
    }

    /// `"audio"` or `"video"`: the intent a join into `slotId` would settle
    /// on, without joining — `requested`, else the one its members agree on,
    /// else video. For a lobby that previews the camera.
    #[wasm_bindgen(js_name = callIntent)]
    pub async fn call_intent(
        &self,
        slot_id: String,
        requested: Option<String>,
    ) -> Result<String, JsError> {
        let requested = requested.as_deref().map(parse_intent).transpose()?;
        let consensus = self.open().await?.call_intent_consensus(&slot_id).await;
        Ok(consensus.resolve(requested).as_str().to_owned())
    }

    /// How many members are joined to a slot, without joining it.
    #[wasm_bindgen(js_name = memberCount)]
    pub async fn member_count(&self, slot_id: String) -> Result<u32, JsError> {
        Ok(self.open().await?.member_count(&slot_id).await as u32)
    }

    /// Observe a slot's joined roster, without joining it, as the FFI's
    /// `subscribe_membership_snapshots`: for a lobby whose count follows the
    /// call (spec 045 R42). The subscription's first `next()` gives the roster
    /// as it is now, and each later one the next roster that differs.
    #[wasm_bindgen(js_name = subscribeMembershipSnapshots)]
    pub async fn subscribe_membership_snapshots(
        &self,
        slot_id: String,
    ) -> Result<WasmMembershipSnapshotSubscription, JsError> {
        let receiver = self.open().await?.observe(&slot_id).await;
        Ok(WasmMembershipSnapshotSubscription::new(receiver))
    }

    /// Joins a call slot, returning our participation in it.
    ///
    /// `params`:
    ///   - `application_slot_id`: the call slot to join, `m.call#{application_slot_id}`;
    ///     omitted is the room-wide call, `room`
    ///   - `transport`: `{ kind: "advertised" }` (the default when omitted)
    ///     publishes on the first LiveKit transport the homeserver advertises
    ///     (the host's `rtcTransports`); `{ kind: "publish", url?,
    ///     livekit_service_url? }` publishes on that transport; `{ kind:
    ///     "receive_only" }` publishes nothing
    ///   - `keep_alive_timeout_ms` (default 30000), `sticky_duration_ms`
    ///     (default 3600000), `degraded_lifetime_ms` (default 300000; not below)
    ///   - `kind`: `{ type: "group", notify? }` (the default when omitted, a
    ///     quiet group join) or `{ type: "direct", ring? }`, a DM call, which
    ///     rings with `ring` and reports its ringing and pickup in `status`
    ///   - `encryption_config`, `reactions`
    ///   - `intent`: `"audio"` or `"video"`, the user's explicit choice, which
    ///     wins over a call in progress; omitted follows the call
    ///
    /// The call keeps itself alive, and performs its key rotations when they
    /// fall due, until it leaves or is freed. The SDK generates the
    /// `member.id` (MSC4143 requires a fresh one per join).
    /// Rejects when the slot is already joined, or the room's state holds no
    /// open slot of this id.
    #[wasm_bindgen(js_name = joinCall)]
    pub async fn join_call(
        &self,
        #[wasm_bindgen(unchecked_param_type = "JoinParamsIn")] params: JsValue,
    ) -> Result<WasmRtcCall, JsValue> {
        let params: WasmJoinSessionParams =
            serde_wasm_bindgen::from_value(params).map_err(|err| {
                log::warn!("room: invalid join params: {err}");
                JsError::new(&format!("invalid join params: {err}"))
            })?;
        log::info!(
            "room: [{}] join requested slot={}",
            self.room_id,
            params
                .application_slot_id
                .as_deref()
                .unwrap_or(matrix_rtc_core::ROOM_APPLICATION_SLOT_ID),
        );
        let options = params.into_call()?;
        let room = self.open().await?;
        let call = room.join_call(options).await.map_err(|err| {
            log::warn!("room: [{}] join failed: {err}", self.room_id);
            error::rtc_error(err)
        })?;
        log::info!(
            "room: [{}/{}] joined as {}",
            self.room_id,
            call.slot_id(),
            call.member_id()
        );
        Ok(WasmRtcCall {
            compat: room.format(),
            backend: room.backend().clone(),
            call,
        })
    }

    /// Opens a slot by publishing its `m.rtc.slot` state event.
    ///
    /// A room has no slot until somebody with the power level opens one — an
    /// administrator, or the room's creator as initial state — and a join into
    /// a room whose state holds no open slot fails. The library never opens one
    /// on its own; this is the helper for a page that does.
    ///
    /// `slot_id` must start with `{application_type}#` (MSC4143 makes the slot
    /// id the state key and requires that shape). `encryption` is the raw
    /// MSC4143 `content.encryption` object — `{ type: "m.per_member" }` in an
    /// encrypted room, `null`/`undefined` elsewhere; the mismatch resolves the
    /// slot closed for everyone.
    #[wasm_bindgen(js_name = openSlot)]
    pub async fn open_slot(
        &self,
        slot_id: String,
        application_type: String,
        #[wasm_bindgen(unchecked_param_type = "SlotEncryptionIn | null | undefined")]
        encryption: JsValue,
    ) -> Result<(), JsError> {
        let encryption: Option<SlotEncryption> = serde_wasm_bindgen::from_value(encryption)
            .map_err(|err| JsError::new(&format!("invalid slot encryption payload: {err}")))?;
        log::info!(
            "room: [{}/{slot_id}] opening slot: application={application_type} \
             encryption={encryption:?}",
            self.room_id,
        );
        self.open()
            .await?
            .open_slot(slot_id, application_type, encryption)
            .await
            .map_err(|err| {
                log::warn!("room: could not open the slot: {err}");
                js_error(err)
            })
    }

    /// Closes a slot, by setting its `m.rtc.slot` status to `closed`.
    ///
    /// Every member of it becomes left as soon as clients apply the new state —
    /// this ends the call for everyone, not just for us. Leaving is
    /// [`WasmRtcCall::leave`].
    #[wasm_bindgen(js_name = closeSlot)]
    pub async fn close_slot(&self, slot_id: String) -> Result<(), JsError> {
        log::info!("room: [{}/{slot_id}] closing slot", self.room_id);
        self.open().await?.close_slot(slot_id).await.map_err(|err| {
            log::warn!("room: could not close the slot: {err}");
            js_error(err)
        })
    }

    /// Leaves every call joined through this room, then ends its
    /// subscriptions. Every call of the room is over afterwards, and the room
    /// can be opened again. Closing a closed room is a no-op.
    pub async fn close(&self) {
        let room = self.room.write().await.take();
        match room {
            Some(room) => {
                room.close().await;
                log::info!("room: [{}] closed", self.room_id);
            }
            None => log::debug!("room: [{}] already closed", self.room_id),
        }
    }
}

#[wasm_bindgen]
/// Our participation in one call slot. Over after `leave`, or once its room is
/// closed: calls then reject or report nothing to do, and joining again yields
/// a new call. Freeing it sends no leave; the membership expires through its
/// delayed leave unless the slot is joined again, which leaves it first.
pub struct WasmRtcCall {
    call: Call,
    /// The mode the room was opened in, for the media layer's identity and
    /// token endpoint.
    compat: MembershipFormat,
    backend: Arc<DialectBackend<JsBackend>>,
}

impl WasmRtcCall {
    pub(crate) fn inner(&self) -> &Call {
        &self.call
    }

    pub(crate) fn format(&self) -> MembershipFormat {
        self.compat
    }

    /// The page's backend, for the media layer's token exchange.
    pub(crate) fn backend(&self) -> Arc<dyn MatrixBackend> {
        self.backend.clone()
    }
}

#[wasm_bindgen]
impl WasmRtcCall {
    #[wasm_bindgen(getter, js_name = roomId)]
    pub fn room_id(&self) -> String {
        self.call.room_id().to_owned()
    }

    #[wasm_bindgen(getter, js_name = slotId)]
    pub fn slot_id(&self) -> String {
        self.call.slot_id().to_owned()
    }

    /// Our `member.id` in this participation.
    #[wasm_bindgen(getter, js_name = memberId)]
    pub fn member_id(&self) -> String {
        self.call.member_id().to_owned()
    }

    /// `"audio"` or `"video"`, as the join settled it. Start the camera for
    /// `"video"` only.
    #[wasm_bindgen(getter, js_name = callIntent)]
    pub fn call_intent(&self) -> String {
        self.call.intent().as_str().to_owned()
    }

    /// `false` once left, or once the room is closed.
    #[wasm_bindgen(getter, js_name = isLive)]
    pub fn is_live(&self) -> bool {
        self.call.is_live()
    }

    /// The event id of our current membership event, or `undefined` once the
    /// call is over. Moves on every sticky refresh, so read it at the moment
    /// of use.
    #[wasm_bindgen(js_name = membershipEventId)]
    pub async fn membership_event_id(&self) -> Option<String> {
        self.call.membership_event_id().await
    }

    /// How many members are joined to this call's slot.
    #[wasm_bindgen(js_name = memberCount)]
    pub async fn member_count(&self) -> u32 {
        self.call.member_count().await as u32
    }

    // ---- Reactions and raised hands ----
    //
    // Element Call's reactions are ordinary room events relating to the
    // reacting member's membership event. The library reads them from the
    // open room (timeline events, redactions and the relations of each
    // membership event); the page plays any sound. Results surface on the
    // media session as `hand_raised` / `hand_lowered` / `reaction` events, on
    // `rtc_participant.hand_raised_at_ms`, and here as `raisedHands`.

    /// Sends an Element Call emoji reaction. `name` is what peers pick a sound
    /// by (see [`reaction_catalog`]); only the first grapheme of `emoji` is
    /// sent. Resolves to the event id; rejects inside the send cooldown, and
    /// with "not sent" when it has not landed within 5 s (034 R4).
    #[wasm_bindgen(js_name = sendReaction)]
    pub async fn send_reaction(&self, emoji: String, name: String) -> Result<String, JsError> {
        self.call
            .send_reaction(&emoji, &name)
            .await
            .map_err(js_error)
    }

    /// Raises our hand: shown at once, resolving once it has landed, a lower
    /// superseded it or the call ended; rejects only on a permanent refusal,
    /// the hand back where it was (034 R5). Idempotent while it is up.
    #[wasm_bindgen(js_name = raiseHand)]
    pub async fn raise_hand(&self) -> Result<(), JsError> {
        self.call.raise_hand().await.map_err(js_error)
    }

    /// Lowers our hand, as `raiseHand` raises it. A no-op when it is down.
    #[wasm_bindgen(js_name = lowerHand)]
    pub async fn lower_hand(&self) -> Result<(), JsError> {
        self.call.lower_hand().await.map_err(js_error)
    }

    /// Where the call is, as `RtcCallStatus`. Changes arrive through the media
    /// delegate's `onStatus`.
    #[wasm_bindgen(getter, unchecked_return_type = "RtcCallStatus")]
    pub fn status(&self) -> Result<JsValue, JsError> {
        to_js(&status::WasmCallStatus::from(self.call.status())).map_err(js_error)
    }

    /// The raised hands, oldest first, as `RaisedHand[]`.
    #[wasm_bindgen(js_name = raisedHands, unchecked_return_type = "RaisedHand[]")]
    pub async fn raised_hands(&self) -> Result<JsValue, JsError> {
        to_js(&self.call.raised_hands().await).map_err(js_error)
    }

    /// Leaves the slot; the call is over and its media stopped at once, and
    /// this resolves without waiting for the leave to be sent (034 R8). The
    /// send is one attempt; if it fails, the delayed leave removes the
    /// membership. Rejects only when the call was already over.
    ///
    /// `params` is `{ leave_reason?: { code, reason? } }` — e.g.
    /// `{ code: "leave" }` for an intentional hang-up. Defaults to that.
    pub async fn leave(
        &self,
        #[wasm_bindgen(unchecked_param_type = "LeaveParamsIn | null | undefined")] params: JsValue,
    ) -> Result<(), JsValue> {
        let params: Option<WasmLeaveSessionParams> = serde_wasm_bindgen::from_value(params)
            .map_err(|err| JsError::new(&format!("invalid leave params: {err}")))?;
        let params = params.unwrap_or_default();
        log::info!(
            "call: [{}/{}] leave requested reason={:?}",
            self.call.room_id(),
            self.call.slot_id(),
            params.leave_reason,
        );
        self.call
            .leave(params.into_core())
            .await
            .inspect(|()| log::info!("call: leave succeeded"))
            .map_err(|err| {
                log::warn!("call: leave failed: {err}");
                error::rtc_error(err)
            })
    }
}

#[wasm_bindgen]
/// A slot's joined roster, pulled with an async [`Self::next`], as the FFI's
/// `MembershipSnapshotSubscription`. `close` ends it: a pending `next`, and
/// every later one, resolves `null`, as they do once the room is closed.
pub struct WasmMembershipSnapshotSubscription {
    receiver:
        tokio::sync::Mutex<tokio::sync::watch::Receiver<Vec<matrix_rtc_core::JoinedMembership>>>,
    closed: tokio::sync::watch::Sender<bool>,
}

impl WasmMembershipSnapshotSubscription {
    fn new(
        mut receiver: tokio::sync::watch::Receiver<Vec<matrix_rtc_core::JoinedMembership>>,
    ) -> Self {
        // The first `next` yields the roster as it is now.
        receiver.mark_changed();
        Self {
            receiver: tokio::sync::Mutex::new(receiver),
            closed: tokio::sync::watch::channel(false).0,
        }
    }
}

#[wasm_bindgen]
impl WasmMembershipSnapshotSubscription {
    /// The current roster on the first call, then the next one that differs,
    /// as `RtcJoinedMembership[]`; `null` once closed, or once the room is.
    #[wasm_bindgen(unchecked_return_type = "RtcJoinedMembership[] | null")]
    pub async fn next(&self) -> Result<JsValue, JsError> {
        let mut closed = self.closed.subscribe();
        if *closed.borrow_and_update() {
            return Ok(JsValue::NULL);
        }
        let mut receiver = self.receiver.lock().await;
        let changed = {
            let changed = std::pin::pin!(receiver.changed());
            let closing = std::pin::pin!(closed.changed());
            match futures::future::select(changed, closing).await {
                futures::future::Either::Left((changed, _)) => changed.is_ok(),
                futures::future::Either::Right(_) => false,
            }
        };
        if !changed || *self.closed.borrow() {
            return Ok(JsValue::NULL);
        }
        let members: Vec<WasmJoinedMembership> = receiver
            .borrow_and_update()
            .iter()
            .map(WasmJoinedMembership::from)
            .collect();
        to_js(&members).map_err(js_error)
    }

    /// Ends the subscription: a pending `next` resolves `null` at once.
    pub fn close(&self) {
        self.closed.send_replace(true);
    }
}

/// One joined membership, as `RtcJoinedMembership`: the FFI's
/// `JoinedMembership` without its transports.
#[derive(Serialize)]
struct WasmJoinedMembership {
    room_id: String,
    slot_id: String,
    sender: String,
    sender_device_id: Option<String>,
    sticky_key: String,
    member_id: String,
    membership_event_id: Option<String>,
    application: Option<String>,
    can_subscribe: Vec<String>,
}

impl From<&matrix_rtc_core::JoinedMembership> for WasmJoinedMembership {
    fn from(member: &matrix_rtc_core::JoinedMembership) -> Self {
        Self {
            room_id: member.room_id.clone(),
            slot_id: member.slot_id.clone(),
            sender: member.sender.clone(),
            sender_device_id: member.origin.sender_device_id().map(str::to_owned),
            sticky_key: member.sticky_key.clone(),
            member_id: member.member_id.clone(),
            membership_event_id: member.membership_event_id.clone(),
            application: member.application.application_type.clone(),
            can_subscribe: member.can_subscribe.clone(),
        }
    }
}

/// How a room is opened.
#[derive(Debug, Default, Deserialize)]
pub struct WasmRoomOptions {
    /// `"msc"` (the default) or `"room_state"`. One decision for the room:
    /// what the library subscribes to, how it renders our sends, the
    /// `member.id` we join with and how an inbound media key is bound. The SFU
    /// identity and the token endpoint follow the transport instead.
    #[serde(default)]
    pub format: Option<String>,
}

/// The SDK release version (e.g. `0.5.0-rc.1`), to show or attach to log
/// reports.
#[wasm_bindgen(js_name = sdkVersion)]
pub fn sdk_version() -> String {
    matrix_rtc_core::SDK_VERSION.to_owned()
}

/// Element Call's reaction catalogue, as `ReactionKind[]` in the order its
/// picker shows them. The `sound` of each entry is the base name of the asset
/// to bundle and play; `reactionSoundFor` resolves a received `name`.
#[wasm_bindgen(js_name = reactionCatalog, unchecked_return_type = "ReactionKind[]")]
pub fn reaction_catalog() -> Result<JsValue, JsError> {
    #[derive(Serialize)]
    struct Kind {
        name: &'static str,
        emoji: &'static str,
        sound: String,
    }
    let catalogue: Vec<Kind> = matrix_rtc_call::KNOWN_REACTIONS
        .iter()
        .map(|kind| Kind {
            name: kind.name,
            emoji: kind.emoji,
            sound: matrix_rtc_call::sound_for(kind.name)
                .asset_name()
                .to_owned(),
        })
        .collect();
    to_js(&catalogue).map_err(|err| JsError::new(&err.to_string()))
}

/// The sound asset to play for a reaction `name`: a catalogue entry's sound,
/// or `"generic"` for any other name.
#[wasm_bindgen(js_name = reactionSoundFor)]
pub fn reaction_sound_for(name: String) -> String {
    matrix_rtc_call::sound_for(&name).asset_name().to_owned()
}

/// WASM-friendly join session parameters.
#[derive(Debug, Deserialize)]
pub struct WasmJoinSessionParams {
    /// The call slot to join, `m.call#{application_slot_id}`. Omitted is the
    /// room-wide call, `room`.
    #[serde(default)]
    pub application_slot_id: Option<String>,
    /// What the join publishes on, if anything. Omitted or `undefined` is
    /// advertised. An `Option` because `serde(default)` covers only a missing
    /// key: an explicit `undefined` reaches serde as unit, which only an
    /// `Option` reads as absent.
    #[serde(default)]
    pub transport: Option<WasmJoinTransport>,
    #[serde(default)]
    pub keep_alive_timeout_ms: Option<u64>,
    #[serde(default)]
    pub sticky_duration_ms: Option<u64>,
    #[serde(default)]
    pub degraded_lifetime_ms: Option<u64>,
    #[serde(default)]
    pub encryption_config: Option<WasmEncryptionConfig>,
    /// A group call or a DM call, as the FFI's `FfiCallKind`. Omitted is a
    /// group call that notifies nobody.
    #[serde(default)]
    pub kind: Option<WasmCallKind>,
    /// How this session handles Element Call reactions and the raised hand.
    /// Omitted is enabled with Element Call's three-second window.
    #[serde(default)]
    pub reactions: Option<WasmReactionsConfig>,
    /// `"audio"` or `"video"`: the user's explicit choice, which wins over a
    /// call in progress; omitted follows the call, and with no call to follow
    /// is video. Read the outcome from `callIntent` on the call.
    #[serde(default)]
    pub intent: Option<String>,
}

/// `"audio"` or `"video"`, or an error naming what was passed.
fn parse_intent(intent: &str) -> Result<matrix_rtc_call::CallIntent, JsError> {
    matrix_rtc_call::CallIntent::parse(intent)
        .ok_or_else(|| JsError::new(&format!("unknown call intent {intent:?}")))
}

/// WASM-friendly reactions configuration (mirrors the core's
/// `ReactionsConfig`; every field defaults).
#[derive(Debug, Deserialize)]
pub struct WasmReactionsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_reaction_window_ms")]
    pub active_window_ms: u64,
    #[serde(default = "default_reaction_window_ms")]
    pub send_cooldown_ms: u64,
    #[serde(default = "default_reaction_max_age_ms")]
    pub max_age_ms: u64,
}

fn default_true() -> bool {
    true
}

fn default_reaction_window_ms() -> u64 {
    matrix_rtc_call::DEFAULT_REACTION_ACTIVE_MS
}

fn default_reaction_max_age_ms() -> u64 {
    matrix_rtc_call::DEFAULT_REACTION_MAX_AGE_MS
}

impl From<WasmReactionsConfig> for matrix_rtc_call::ReactionsConfig {
    fn from(value: WasmReactionsConfig) -> Self {
        matrix_rtc_call::ReactionsConfig {
            enabled: value.enabled,
            active_window_ms: value.active_window_ms,
            send_cooldown_ms: value.send_cooldown_ms,
            max_age_ms: value.max_age_ms,
        }
    }
}

/// What kind of call a join is, tagged by `type`; mirrors the FFI's
/// `FfiCallKind`. Only a DM call can ring, so a group call cannot express a
/// ring and a DM call cannot take a group's notification.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WasmCallKind {
    /// Not a DM. Never rings; `notify` tells the room with a plain
    /// notification, for a join that starts the call.
    Group {
        #[serde(default)]
        notify: Option<WasmGroupNotify>,
    },
    /// A DM call: the library rings, follows the call and ends it (`status`).
    /// With `ring`, the user chose to call; without it, they are answering a
    /// ring or joining a call in progress.
    Direct {
        #[serde(default)]
        ring: Option<WasmRingConfig>,
    },
}

impl From<WasmCallKind> for CallKind {
    fn from(value: WasmCallKind) -> Self {
        match value {
            WasmCallKind::Group { notify } => CallKind::Group {
                notify: notify.map(Into::into),
            },
            WasmCallKind::Direct { ring } => CallKind::Direct {
                ring: ring.map(|ring| RingConfig {
                    lifetime_ms: ring.lifetime_ms,
                    intent: ring.intent,
                }),
            },
        }
    }
}

/// A group call's MSC4075 notification: a visual indication, never a ring.
#[derive(Debug, Deserialize)]
pub struct WasmGroupNotify {
    /// MSC4196 `m.call.intent`, e.g. `"audio"` or `"video"`.
    #[serde(default)]
    pub intent: Option<String>,
    /// How long the notification stays valid, in milliseconds (default:
    /// 90000, capped at 120000 because that is what receivers honour).
    #[serde(default)]
    pub lifetime_ms: Option<u64>,
    /// Users named individually in `m.mentions`. Usually empty. An `Option`
    /// so an explicit `undefined` reads as empty, like a missing key.
    #[serde(default)]
    pub mention_user_ids: Option<Vec<String>>,
    /// Whether the whole room is targeted (default: true).
    #[serde(default = "default_true")]
    pub mention_room: bool,
}

impl From<WasmGroupNotify> for GroupNotify {
    fn from(value: WasmGroupNotify) -> Self {
        GroupNotify {
            intent: value.intent,
            lifetime_ms: value.lifetime_ms,
            mentions: Mentions {
                user_ids: value.mention_user_ids.unwrap_or_default(),
                room: value.mention_room,
            },
        }
    }
}

/// The ring a DM call sends when the user chose to call. It always addresses
/// the whole room.
#[derive(Debug, Deserialize)]
pub struct WasmRingConfig {
    /// How long the callee's phone rings, and how long the call waits for an
    /// answer, in milliseconds (default: 90000, capped at 120000).
    #[serde(default)]
    pub lifetime_ms: Option<u64>,
    /// MSC4196 `m.call.intent`, e.g. `"audio"` or `"video"`.
    #[serde(default)]
    pub intent: Option<String>,
}

/// WASM-friendly encryption configuration.
#[derive(Debug, Deserialize)]
pub struct WasmEncryptionConfig {
    #[serde(default)]
    pub delay_before_use_ms: Option<u64>,
    #[serde(default)]
    pub key_rotation_grace_period_ms: Option<u64>,
    /// Longest a key may be used before it is replaced regardless of
    /// membership (default 1h30).
    #[serde(default)]
    pub max_key_lifetime_ms: Option<u64>,
    #[serde(default)]
    pub manage_media_keys: Option<bool>,
    /// Whether to discard keys from senders the client does not confirm
    /// (default: true, per MSC4153). Turn it off only where the client cannot
    /// report cross-signing at all.
    #[serde(default)]
    pub require_confirmed_sender: Option<bool>,
}

impl From<WasmEncryptionConfig> for EncryptionConfig {
    fn from(value: WasmEncryptionConfig) -> Self {
        EncryptionConfig {
            delay_before_use_ms: value.delay_before_use_ms.unwrap_or(5000),
            key_rotation_grace_period_ms: value.key_rotation_grace_period_ms.unwrap_or(10000),
            max_key_lifetime_ms: value.max_key_lifetime_ms.unwrap_or(90 * 60 * 1000),
            manage_media_keys: value.manage_media_keys.unwrap_or(true),
            require_confirmed_sender: value.require_confirmed_sender.unwrap_or(true),
        }
    }
}

impl WasmJoinSessionParams {
    /// The SDK generates the `member.id`: MSC4143 requires a fresh one per
    /// join.
    fn into_call(self) -> Result<CallJoinOptions, JsError> {
        let mut options = CallJoinOptions::new();
        if let Some(name) = self.application_slot_id {
            options = options.slot(name);
        }
        let join = &mut options.join;
        join.transport = self.transport.unwrap_or_default().into();
        join.encryption_config = self.encryption_config.map(Into::into);
        join.keep_alive_timeout_ms = self.keep_alive_timeout_ms;
        join.sticky_duration_ms = self.sticky_duration_ms;
        join.degraded_lifetime_ms = self.degraded_lifetime_ms;
        options.kind = self.kind.map(Into::into).unwrap_or_default();
        options.reactions = self.reactions.map(Into::into);
        options.intent = self.intent.as_deref().map(parse_intent).transpose()?;
        Ok(options)
    }
}

/// What a join does with transports, tagged by `kind`. Only LiveKit is
/// supported, so every member says it can subscribe to `livekit`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WasmJoinTransport {
    /// Publish on the first LiveKit transport the homeserver advertises.
    #[default]
    Advertised,
    /// Publish on this LiveKit transport, whatever the homeserver advertises:
    /// `{ url?, livekit_service_url? }`, at least one. An SFU `url` alone gets
    /// its tokens from the homeserver; a `livekit_service_url` from that JWT
    /// service.
    Publish(matrix_rtc_core::LiveKitTransport),
    /// Publish nothing and only receive, as a recorder or other observer does.
    ReceiveOnly,
}

impl From<WasmJoinTransport> for JoinTransport {
    fn from(value: WasmJoinTransport) -> Self {
        match value {
            WasmJoinTransport::Advertised => Self::Advertised,
            WasmJoinTransport::Publish(transport) => Self::Publish(transport),
            WasmJoinTransport::ReceiveOnly => Self::ReceiveOnly,
        }
    }
}

/// WASM-friendly leave session parameters.
#[derive(Debug, Deserialize, Default)]
pub struct WasmLeaveSessionParams {
    #[serde(default)]
    pub leave_reason: Option<WasmLeaveReason>,
}

/// MSC4143 `leave_reason`: a machine-readable `code` plus an optional
/// human-readable `reason`.
#[derive(Debug, Deserialize)]
pub struct WasmLeaveReason {
    pub code: String,
    #[serde(default)]
    pub reason: Option<String>,
}

impl From<WasmLeaveReason> for matrix_rtc_core::LeaveReason {
    fn from(value: WasmLeaveReason) -> Self {
        matrix_rtc_core::LeaveReason {
            code: matrix_rtc_core::LeaveCode::from_code(&value.code),
            reason: value.reason,
        }
    }
}

impl WasmLeaveSessionParams {
    pub fn into_core(self) -> LeaveSessionParams {
        LeaveSessionParams {
            leave_reason: self.leave_reason.map(Into::into),
        }
    }
}

#[cfg(all(test, target_arch = "wasm32"))]
mod tests {
    use super::*;
    use serde::Serialize;
    use wasm_bindgen_test::*;

    const ROOM: &str = "!room:example.org";

    /// A JS stand-in for the page's backend: every send resolves, the room
    /// subscription delivers one open slot, an unencrypted room, ourselves as
    /// the only joined member and an empty sticky set, so opening the room seeds.
    fn mock_host(sticky_check: &str) -> JsValue {
        let host = js_sys::Object::new();
        let set = |name: &str, args: &str, body: &str| {
            let function = js_sys::Function::new_with_args(args, body);
            js_sys::Reflect::set(&host, &JsValue::from_str(name), &function).unwrap();
        };
        set("ownUserId", "", "return '@alice:example.org';");
        set("ownDeviceId", "", "return 'ALICEDEVICE';");
        // Contents must arrive as plain objects: a real Matrix client
        // `JSON.stringify`s them, and an ES `Map` stringifies to `{}`.
        set(
            "sendStickyEvent",
            "roomId,eventType,content,durationMs",
            &format!(
                "if (JSON.stringify(content) === '{{}}') \
                     return Promise.reject(new Error('content is not a plain object')); \
                 {sticky_check} \
                 return Promise.resolve({{ event_id: '$sticky' }});"
            ),
        );
        set(
            "sendDelayedStateEvent",
            "roomId,eventType,stateKey,content,delayMs",
            "if (JSON.stringify(content) === '{}') \
                 return Promise.reject(new Error('content is not a plain object')); \
             return Promise.resolve('delay-id');",
        );
        set(
            "sendDelayedStickyEvent",
            "roomId,eventType,content,stickyDurationMs,delayMs",
            "if (JSON.stringify(content) === '{}') \
                 return Promise.reject(new Error('content is not a plain object')); \
             return Promise.resolve('delay-id');",
        );
        set(
            "restartDelayedEvent",
            "roomId,delayId",
            "globalThis.__restarts = (globalThis.__restarts || 0) + 1; \
             return Promise.resolve();",
        );
        set(
            "cancelDelayedEvent",
            "roomId,delayId",
            "return Promise.resolve();",
        );
        set(
            "sendStateEvent",
            "roomId,eventType,stateKey,content",
            "return Promise.resolve({ event_id: '$state' });",
        );
        set(
            "sendToDeviceMessage",
            "recipients,messageType,content",
            "return Promise.resolve();",
        );
        set(
            "subscribeRoom",
            "roomId,subjects,sink",
            "sink.onEncryption(false); \
             for (const type of subjects.state_event_types) { \
                 if (type === 'm.rtc.slot') sink.onStateEvents(type, [{ \
                     event_id: '$slot', sender: '@admin:example.org', event_type: type, \
                     state_key: 'm.call#room', origin_server_ts: 1, \
                     content: { status: 'open', application: { type: 'm.call' } }, \
                     encryption: { kind: 'cleartext' } }]); \
                 if (type === 'org.matrix.msc3401.call.member') sink.onStateEvents(type, []); \
             } \
             sink.onJoinedMembers(['@alice:example.org']); \
             sink.onStickyEvents([]); \
             return { cancel: () => {} };",
        );
        set(
            "subscribeToDevice",
            "eventTypes,sink",
            "return { cancel: () => {} };",
        );
        set(
            "relations",
            "roomId,eventId,relType,eventType",
            "return Promise.resolve([]);",
        );
        set(
            "getOpenIdToken",
            "",
            "return Promise.resolve({ access_token: 't', token_type: 'Bearer', \
                 matrix_server_name: 'example.org', expires_in: 3600 });",
        );
        set(
            "rtcTransports",
            "",
            "return Promise.resolve([{ type: 'm.livekit', url: 'wss://sfu.example.org' }, \
                 { type: 'livekit', livekit_service_url: 'https://jwt.example.org' }]);",
        );
        host.into()
    }

    async fn open(client: &WasmRtcClient, compat: Option<&str>) -> WasmRtcRoom {
        // A plain object, as a page passes: the default serializer turns a
        // `json!` map into an ES `Map`, which reads back as no options at all.
        let options = match compat {
            Some(compat) => serde_json::json!({ "format": compat })
                .serialize(&serde_wasm_bindgen::Serializer::json_compatible())
                .unwrap(),
            None => JsValue::UNDEFINED,
        };
        client.room(ROOM.to_owned(), options).await.expect("open")
    }

    #[derive(Serialize)]
    struct TestJoinParams {
        application_slot_id: &'static str,
    }

    fn join_params() -> JsValue {
        serde_wasm_bindgen::to_value(&TestJoinParams {
            application_slot_id: "room",
        })
        .unwrap()
    }

    /// A full join on the wasm target, with the transport taken from the
    /// backend. Also pins the clock: the join path reads wall-clock time,
    /// which on wasm32-unknown-unknown must come from `Date.now()`.
    #[wasm_bindgen_test]
    async fn a_join_succeeds_on_wasm() {
        let client = WasmRtcClient::new(mock_host(""));
        let room = open(&client, None).await;

        let call = room
            .join_call(join_params())
            .await
            .expect("join should succeed");
        assert!(!call.member_id().is_empty());
        assert!(call.is_live());
    }

    fn restarts() -> f64 {
        js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("__restarts"))
            .ok()
            .and_then(|count| count.as_f64())
            .unwrap_or(0.0)
    }

    /// The page ticks nothing: the call restarts its own delayed leave. A
    /// 400 ms timeout caps the interval at 200 ms.
    #[wasm_bindgen_test]
    async fn a_joined_call_keeps_itself_alive() {
        #[derive(Serialize)]
        struct TestJoinParams {
            application_slot_id: &'static str,
            keep_alive_timeout_ms: u64,
        }
        let client = WasmRtcClient::new(mock_host(""));
        let room = open(&client, None).await;
        let params = serde_wasm_bindgen::to_value(&TestJoinParams {
            application_slot_id: "room",
            keep_alive_timeout_ms: 400,
        })
        .unwrap();
        let call = room.join_call(params).await.expect("join");
        let before = restarts();

        matrix_rtc_core::executor::sleep(std::time::Duration::from_millis(500)).await;
        assert!(restarts() - before >= 2.0, "restarted on its own");
        call.leave(JsValue::UNDEFINED).await.expect("leave");
    }

    #[wasm_bindgen_test]
    async fn a_room_is_opened_once() {
        let client = WasmRtcClient::new(mock_host(""));
        let _room = open(&client, None).await;
        assert!(
            client
                .room(ROOM.to_owned(), JsValue::UNDEFINED)
                .await
                .is_err()
        );
    }

    #[wasm_bindgen_test]
    async fn a_left_call_has_nothing_to_keep_alive() {
        let client = WasmRtcClient::new(mock_host(""));
        let room = open(&client, None).await;
        let call = room.join_call(join_params()).await.expect("join");
        call.leave(JsValue::UNDEFINED).await.expect("leave");
        assert!(!call.is_live());
    }
}
