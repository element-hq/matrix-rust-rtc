// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! Two-client end-to-end MatrixRTC call over LiveKit, driven entirely by the
//! Rust stack (no browser, no microphone).
//!
//! The flow mirrors a real call being set up from scratch:
//!
//! 1. Two throwaway users are provisioned on the homeserver (unless
//!    `ALICE`/`BOB` credentials are supplied), log in and start a sync service.
//! 2. `alice` **creates an encrypted room**, sets history visibility to
//!    `shared`, and **invites** `bob`.
//! 3. `bob` **joins** the room; both sides wait until the two-member room
//!    membership has settled.
//! 4. `alice` **opens the slot** with an `m.rtc.slot` state event; MSC4143
//!    only counts members as joined against an open slot.
//! 5. Only then do both peers join the call through the [`LiveKitCall`] facade, which
//!    publishes each side's `m.rtc.member` membership as an MSC4354 sticky
//!    event (plus a dead man's switch delayed leave), exchanges media keys,
//!    and connects to the SFU with frame E2EE.
//! 6. `alice` publishes a 440 Hz tone and `bob` records what the SFU forwards
//!    and verifies the frequency.
//!
//! Two independent axes, every combination a test named
//! `e2e_call_<scenario>_<compat>`:
//!
//! - [`Scenario`] — the media topology: both on one SFU (`single_focus`),
//!   each on their own (`two_foci`, MSC4195 multi-SFU), or one peer redialling
//!   while the other stays (`rejoin`), or the camera published as H.264
//!   (`h264_video`), or each on their own homeserver, the two sharing one
//!   SFU (`shared_sfu`).
//! - [`MembershipFormat`] — the wire dialect both peers speak: spec-current
//!   (`msc`) or pre-sticky room state (`room_state`). In `room_state` step 4 is skipped (that
//!   generation has no slot concept) and membership is
//!   `org.matrix.msc3401.call.member` room state rather than a sticky event.
//!
//! Runs against the `demo/backend` stack (see its README) with no further
//! configuration — every endpoint defaults to the stack's localhost ports and
//! users are created on the fly:
//!
//! ```sh
//! make backend-up
//! cargo test -p matrix-rtc-livekit --features matrix-sdk,testing \
//!     --test e2e_call -- --ignored --nocapture
//! ```

mod provision;
mod resilience;
mod simulcast;

use std::env;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::Duration;

use livekit::{RoomEvent, track::RemoteTrack};
use matrix_sdk::encryption::EncryptionSettings;
use matrix_sdk::ruma::api::client::room::create_room::v3::Request as CreateRoomRequest;
use matrix_sdk::ruma::events::InitialStateEvent;
use matrix_sdk::ruma::events::room::history_visibility::{
    HistoryVisibility, RoomHistoryVisibilityEventContent,
};
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{OwnedRoomId, RoomId, UserId};
use matrix_sdk::{Client, RoomMemberships};
use matrix_sdk_ui::sync_service::SyncService;

use matrix_rtc_call::{CallEnd, CallStatus};
use matrix_rtc_call_sdk::{CallEvent, Participant as MediaParticipant};
use matrix_rtc_call_sdk::{
    LiveKitCall, LiveKitCallOptions, close_slot, open_slot, supported_video_codecs,
};
use matrix_rtc_core::compat::MembershipFormat;
use matrix_rtc_core::{LiveKitTransport, SlotEncryption};
use matrix_rtc_livekit::media;
use matrix_rtc_transport::{
    I420Buffer, MediaConstraints, MediaStreamKind, PublishOptions, VideoCodecPreference,
    VideoEncodingLimits, VideoFrame, VideoRotation, VideoSourceConfig,
};

use provision::Credentials;

/// Hard cap on the whole flow so a wedged stack fails the test instead of
/// eating the CI job timeout.
const OVERALL_DEADLINE: Duration = Duration::from_secs(300);

/// A logged-in, synced client (before it has joined any RTC session).
struct SyncedClient {
    client: Client,
    sync: SyncService,
}

/// A participant on a live call. The sync service is kept alive alongside the
/// call (dropping it stops the membership/key traffic the call depends on).
struct Participant {
    call: LiveKitCall,
    _sync: SyncService,
}

struct Config {
    homeserver: String,
    /// The second homeserver, federated with the first. In MSC a publisher's
    /// tokens come from its own homeserver, which mints them for one SFU only,
    /// so a publisher on the second SFU lives here.
    homeserver_2: String,
    slot_id: String,
    livekit_service_url: String,
    /// Second focus (authorisation service of SFU 2), used by the two-foci
    /// scenario: bob publishes here while alice publishes on the first one.
    livekit_service_url_2: String,
    /// The third homeserver, federated with the first, whose authorisation
    /// service serves SFU 1 as the first homeserver's does.
    homeserver_3: String,
    /// The third homeserver's authorisation service. Another focus whose
    /// tokens are for the same SFU room and identity as the first one's,
    /// prior to https://github.com/element-hq/lk-jwt-service/pull/295
    /// (and after it has been removed again).
    livekit_service_url_3: String,
    /// The first SFU's WebSocket URL, for a transport naming the SFU alone:
    /// its tokens come from the homeserver's MSC4195 `get_token`, which the
    /// stack's Synapse proxies to the first lk-jwt-service. Must equal that
    /// service's `LIVEKIT_URL`, which the homeserver checks the request against.
    sfu_url: String,
    /// The second SFU's WebSocket URL, its tokens from the second homeserver.
    sfu_url_2: String,
    insecure_tls: bool,
}

impl Config {
    /// Defaults target the `demo/backend` compose stack; every value can be
    /// overridden to point the same test at a remote (TLS) deployment.
    fn from_env() -> Self {
        Config {
            homeserver: env::var("HOMESERVER_URL")
                .unwrap_or_else(|_| "http://localhost:8008".to_owned()),
            homeserver_2: env::var("HOMESERVER_URL_2")
                .unwrap_or_else(|_| "http://localhost:8009".to_owned()),
            slot_id: env::var("SLOT_ID").unwrap_or_else(|_| "m.call#room".to_owned()),
            livekit_service_url: env::var("LIVEKIT_SERVICE_URL")
                .unwrap_or_else(|_| "http://localhost:6080".to_owned()),
            livekit_service_url_2: env::var("LIVEKIT_SERVICE_URL_2")
                .unwrap_or_else(|_| "http://localhost:6081".to_owned()),
            homeserver_3: env::var("HOMESERVER_URL_3")
                .unwrap_or_else(|_| "http://localhost:8010".to_owned()),
            livekit_service_url_3: env::var("LIVEKIT_SERVICE_URL_3")
                .unwrap_or_else(|_| "http://localhost:6082".to_owned()),
            sfu_url: env::var("LIVEKIT_SFU_URL")
                .unwrap_or_else(|_| "ws://localhost:7880".to_owned()),
            sfu_url_2: env::var("LIVEKIT_SFU_URL_2")
                .unwrap_or_else(|_| "ws://localhost:7890".to_owned()),
            insecure_tls: env::var("INSECURE_TLS").is_ok(),
        }
    }
}

/// Which of the stack's two SFUs a participant publishes on.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Sfu {
    First,
    /// The first SFU again, as a user of the third homeserver.
    FirstShared,
    Second,
}

impl Config {
    /// The transport a participant publishes on: in MSC the SFU's `url`, its
    /// tokens from the homeserver's MSC4195 `get_token` under
    /// `hash([sender, member.id])`; in room-state the SFU's JWT service,
    /// `/sfu/get` under `{user}:{device}` (spec 038 R17, R19).
    fn transport(&self, format: MembershipFormat, sfu: Sfu) -> LiveKitTransport {
        match (format, sfu) {
            (MembershipFormat::Msc, Sfu::First) => LiveKitTransport::sfu(self.sfu_url.clone()),
            (MembershipFormat::Msc, Sfu::FirstShared) => {
                LiveKitTransport::sfu(self.sfu_url.clone())
            }
            (MembershipFormat::Msc, Sfu::Second) => LiveKitTransport::sfu(self.sfu_url_2.clone()),
            (MembershipFormat::RoomState, Sfu::First) => {
                LiveKitTransport::service(self.livekit_service_url.clone())
            }
            (MembershipFormat::RoomState, Sfu::FirstShared) => {
                LiveKitTransport::service(self.livekit_service_url_3.clone())
            }
            (MembershipFormat::RoomState, Sfu::Second) => {
                LiveKitTransport::service(self.livekit_service_url_2.clone())
            }
        }
    }

    /// The homeserver a publisher on `sfu` lives on: in MSC the one minting
    /// that SFU's tokens, the first everywhere else. A publisher sharing the
    /// first SFU lives on the third in every format.
    fn homeserver_for(&self, format: MembershipFormat, sfu: Sfu) -> &str {
        match (format, sfu) {
            (MembershipFormat::Msc, Sfu::Second) => &self.homeserver_2,
            (_, Sfu::FirstShared) => &self.homeserver_3,
            _ => &self.homeserver,
        }
    }
}

/// Which media topology a run exercises.
#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    /// Both participants publish on the same focus (one SFU, one connection
    /// each). Media is verified through the raw LiveKit event stream.
    SingleFocus,
    /// Each participant publishes on their own focus (MSC4195 multi-SFU):
    /// every client keeps its own-focus connection for publishing and the
    /// engine opens a second connection to the peer's focus to subscribe.
    /// Media is verified through the transport-agnostic media API
    /// (`participants` / `remote_track` / frame streams), in both directions.
    TwoFoci,
    /// Single focus, but bob hangs up and calls again while alice stays: the
    /// tone must be audible on bob's *second* call.
    ///
    /// What this exercises is the **incumbent** side of a redial. Alice never
    /// leaves, so her call is the long-lived one and has to carry
    /// the whole transition: retire the key bob's first participation held, then
    /// hand his *new* participation — a fresh `member_id`, holding nothing, on a
    /// brand-new frame cryptor — a key it can decrypt the very next frame with.
    /// The unit tests cover the key bookkeeping; only a real SFU shows whether
    /// media actually resumes.
    ///
    /// It deliberately does **not** claim to cover the joiner half.
    /// [`LiveKitCall::join`] builds a fresh client and room per call, so bob starts
    /// from pristine state here and cannot reproduce a bug that needs a room
    /// carried across calls. That path belongs to hosts that keep a room open
    /// while rejoining its slot, and is covered
    /// in-process by `a_rejoin_in_the_same_process_distributes_a_key_to_the_incumbent`
    /// (matrix-rtc-core) and `a_rejoin_distributes_keys_without_new_sticky_events`
    /// (matrix-rtc-ffi).
    RejoinSameProcess,
    /// Single focus, then alice closes the slot mid-call. MSC4143 counts nobody
    /// as joined to a closed slot, so both rosters must empty out — each peer's
    /// own entry included — and both calls end themselves
    /// (`CallEnd::SlotClosed`), after which `LiveKitCall::leave` still
    /// succeeds. Not run in `RoomState`, which has no slots.
    SlotClosed,
    /// Single focus, and alice's camera is published as H.264 with the SIP
    /// bridge's caps (2.5 Mbit/s, 30 fps, simulcast): bob must decrypt and
    /// decode it. Proves a non-default codec survives frame E2EE end to end.
    H264Video,
    /// Each participant publishes on their own focus, as in `TwoFoci`, but
    /// the two foci are one SFU that two homeservers share. `alice` is on the
    /// first and `bob` on the third, whose authorisation service serves SFU 1
    /// as well. In MSC both publish on the SFU's `url`, each with tokens from
    /// their own homeserver. In room-state each on their homeserver's JWT
    /// service. Either way, prior to https://github.com/element-hq/lk-jwt-service/pull/295
    /// (and after it has been removed again), the two foci's tokens are for one
    /// SFU room and, for a given participant, one identity. A client that opens a
    /// connection per focus joins that room twice under its own identity, and
    /// the SFU closes the first for the second (`DuplicateIdentity`), over
    /// and over. Tones must flow both ways and both calls must then stay up,
    /// on a connection the SFU never closes.
    SharedSfu,
}

/// How long a `SharedSfu` call is watched after its media is verified. A
/// client with a connection per focus is evicted within seconds of joining.
const STEADY_WINDOW: Duration = Duration::from_secs(15);

/// Alice on the first homeserver, bob on `bob_homeserver`.
async fn credentials(
    cfg: &Config,
    bob_homeserver: &str,
) -> Result<(Credentials, Credentials), Box<dyn Error>> {
    let [alice, bob] =
        credentials_for(cfg, [("alice", &cfg.homeserver), ("bob", bob_homeserver)]).await?;
    Ok((alice, bob))
}

/// Each `(name, homeserver)`'s user: `ALICE`/`BOB`/... (+`_PW`) when every
/// one of them is supplied (long-lived stacks with closed registration);
/// otherwise fresh throwaway users registered for this run.
async fn credentials_for<const N: usize>(
    cfg: &Config,
    names: [(&str, &str); N],
) -> Result<[Credentials; N], Box<dyn Error>> {
    let supplied: Vec<_> = names
        .iter()
        .filter_map(|(name, _)| env::var(name.to_uppercase()).ok())
        .collect();
    let mut users = Vec::with_capacity(N);
    if supplied.len() == N {
        for ((name, homeserver), user) in names.iter().zip(supplied) {
            let var = format!("{}_PW", name.to_uppercase());
            let password = env::var(&var)
                .map_err(|_| format!("{} is set but {var} is not", name.to_uppercase()))?;
            users.push(Credentials {
                user,
                password,
                homeserver: (*homeserver).to_owned(),
            });
        }
    } else {
        let http = reqwest::Client::builder()
            .danger_accept_invalid_certs(cfg.insecure_tls)
            .build()?;
        let suffix = provision::run_suffix();
        for (name, homeserver) in names {
            users.push(provision::register_user(&http, homeserver, name, &suffix).await?);
        }
    }
    Ok(users
        .try_into()
        .unwrap_or_else(|_| unreachable!("one credential per name")))
}

/// Log in and start the sync service. Sliding sync enables the sticky-events
/// extension, so `m.rtc.member` stickies flow into the base room's sticky map
/// (see `matrix_rtc_matrix_sdk::sdk`); it also delivers the
/// `org.matrix.msc3401.call.member` room state the `room_state` compat mode
/// reads.
///
/// Cross-signing is bootstrapped at login: each user is freshly registered
/// with a single device, so that device self-signs and the MSC4153
/// cross-signed-sender requirement holds at its (default) strictest.
async fn login_and_sync(cfg: &Config, who: &Credentials) -> Result<SyncedClient, Box<dyn Error>> {
    let mut builder = Client::builder()
        .homeserver_url(&who.homeserver)
        .with_encryption_settings(EncryptionSettings {
            auto_enable_cross_signing: true,
            ..EncryptionSettings::default()
        });
    if cfg.insecure_tls {
        builder = builder.disable_ssl_verification();
    }
    let client = builder.build().await?;
    client
        .matrix_auth()
        .login_username(&who.user, &who.password)
        .initial_device_display_name("matrix-rtc-livekit e2e_call")
        .send()
        .await?;
    // The bootstrap runs as a background task; block until the device is
    // actually cross-signed so key exchange can't race it.
    client
        .encryption()
        .wait_for_e2ee_initialization_tasks()
        .await;
    let user_id = client
        .user_id()
        .ok_or("no user id after login")?
        .to_string();
    let device_id = client
        .device_id()
        .ok_or("no device id after login")?
        .to_string();
    println!("[{}] logged in as {user_id} (device {device_id})", who.user);

    let sync = SyncService::builder(client.clone()).build().await?;
    sync.start().await;

    Ok(SyncedClient { client, sync })
}

/// `alice` creates a fresh **encrypted** room with `shared` history visibility
/// and invites `invitee`. Returns the new room id.
async fn create_encrypted_room(
    client: &Client,
    invitees: &[&UserId],
) -> Result<OwnedRoomId, Box<dyn Error>> {
    let mut request = CreateRoomRequest::new();
    request.invite = invitees.iter().map(|&id| id.to_owned()).collect();
    // `org.matrix.msc3401.call.member` is a *state* event, so `state_default`
    // (50) gates it and only the room creator could publish a membership — the
    // invitee, at PL 0, would fail their join with `M_FORBIDDEN`. Real Element
    // Call rooms ship exactly this override, which is why nobody hits it there.
    // Harmless for the sticky modes, which never send the type at all.
    //
    // Raw JSON rather than the typed content: this replaces the homeserver's
    // whole default `events` map, which is fine for a throwaway test room (alice
    // is the PL 100 creator and nobody demotes anyone), and it keeps the test off
    // a ruma struct whose shape is not the point of this test.
    request.power_level_content_override = Some(
        Raw::new(&serde_json::json!({
            "events": { matrix_rtc_core::compat::STATE_MEMBER_EVENT_TYPE: 0 },
        }))?
        .cast_unchecked(),
    );
    request.initial_state = vec![
        InitialStateEvent::with_empty_state_key(RoomHistoryVisibilityEventContent::new(
            HistoryVisibility::Shared,
        ))
        .to_raw_any(),
    ];

    let room = client.create_room(request).await?;
    // Turn on megolm encryption for the room (sends `m.room.encryption`).
    room.enable_encryption().await?;
    Ok(room.room_id().to_owned())
}

/// Join the call through the [`LiveKitCall`] facade — the very wiring the facade
/// exists to absorb, so this is deliberately thin.
async fn join_call(
    cfg: &Config,
    synced: SyncedClient,
    room: matrix_sdk::Room,
    user: &str,
    transport: &LiveKitTransport,
    compat: MembershipFormat,
) -> Result<Participant, Box<dyn Error>> {
    let SyncedClient { client: _, sync } = synced;
    let call = open_call(cfg, &room, user, transport, compat).await?;
    Ok(Participant { call, _sync: sync })
}

/// The `LiveKitCall::join` half of [`join_call`], reusable on its own so a participant
/// can redial on a client that is already logged in and syncing.
async fn open_call(
    cfg: &Config,
    room: &matrix_sdk::Room,
    user: &str,
    transport: &LiveKitTransport,
    compat: MembershipFormat,
) -> Result<LiveKitCall, Box<dyn Error>> {
    let http = reqwest::Client::builder()
        .danger_accept_invalid_certs(cfg.insecure_tls)
        .build()?;
    let call = LiveKitCall::join(
        room,
        LiveKitCallOptions {
            slot_id: cfg.slot_id.clone(),
            livekit_transport: Some(transport.clone()),
            http: Some(http),
            format: compat,
            ..LiveKitCallOptions::default()
        },
    )
    .await?;
    println!(
        "[{user}] joined RTC session (membership {}) and connected to the SFU \
         (per-participant frame E2EE enabled)",
        call.membership_id()
    );

    Ok(call)
}

/// Poll until the room is known to the client, or time out.
async fn wait_for_room(
    client: &Client,
    room_id: &RoomId,
) -> Result<matrix_sdk::Room, Box<dyn Error>> {
    for _ in 0..60 {
        if let Some(room) = client.get_room(room_id) {
            return Ok(room);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!("room {room_id} did not sync within 30s").into())
}

/// Poll until `room` reports at least `target` joined members, or time out.
async fn wait_for_joined_members(
    room: &matrix_sdk::Room,
    target: usize,
    label: &str,
) -> Result<(), Box<dyn Error>> {
    for _ in 0..60 {
        let count = room
            .members(RoomMemberships::JOIN)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        if count >= target {
            println!("[{label}] room has {count} joined members");
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!("[{label}] room did not reach {target} joined members within 30s").into())
}

/// Poll a call's member count until it reaches `target`, or time out.
async fn wait_for_members(call: &LiveKitCall, target: usize, label: &str) -> bool {
    let mut last_count = 0;
    for _ in 0..60 {
        last_count = call.member_count().await;
        if last_count >= target {
            println!("[{label}] sees {last_count} members (membership round-trip OK)");
            return true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // The count separates failure modes: 0 = the slot/room-state projection
    // dropped everyone (even ourselves); 1 = own membership round-tripped but
    // the peer's never arrived.
    println!("[{label}] WARNING: observed {last_count} of {target} members within 30s");
    false
}

/// Poll a call's member count until it drops to `target`, or time out.
async fn wait_for_member_count(call: &LiveKitCall, target: usize, label: &str) -> bool {
    let mut last_count = usize::MAX;
    for _ in 0..60 {
        last_count = call.member_count().await;
        if last_count == target {
            println!("[{label}] sees {last_count} members");
            return true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("[{label}] WARNING: still {last_count} members (wanted {target}) after 30s");
    false
}

/// Wait for the call to end itself with `CallEnd::SlotClosed`.
async fn wait_for_slot_closed_end(
    status: &mut tokio::sync::watch::Receiver<CallStatus>,
    label: &str,
) -> bool {
    let ended = tokio::time::timeout(
        Duration::from_secs(30),
        status.wait_for(|status| matches!(status, CallStatus::Ended { .. })),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .map(|status| status.clone());
    println!("[{label}] call ended: {ended:?}");
    ended
        == Some(CallStatus::Ended {
            reason: CallEnd::SlotClosed,
        })
}

/// Poll until a peer's media key has been imported, or time out.
///
/// Distinct from [`wait_for_members`]: that one proves the *signalling* round
/// trip, this one proves the *key* round trip, which is a separate hop
/// (to-device, via the homeserver) and completes later. Anything that reads
/// media before this holds is measuring key latency rather than media.
async fn wait_for_key(call: &LiveKitCall, peer_identity: &str, label: &str) -> bool {
    for _ in 0..60 {
        if call.imported_key_for(peer_identity) {
            println!("[{label}] imported the peer's media key");
            return true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("[{label}] WARNING: no media key for {peer_identity} within 30s");
    false
}

/// One `#[test]` per (scenario, compat) pair.
macro_rules! e2e_tests {
    ($($name:ident => ($scenario:ident, $compat:ident),)*) => {$(
        #[test]
        #[ignore = "requires the demo/backend docker stack (make backend-up)"]
        fn $name() {
            harness(
                Scenario::$scenario,
                MembershipFormat::$compat,
            );
        }
    )*};
}

e2e_tests! {
    e2e_call_single_focus_msc => (SingleFocus, Msc),
    e2e_call_single_focus_room_state => (SingleFocus, RoomState),
    e2e_call_two_foci_msc => (TwoFoci, Msc),
    e2e_call_two_foci_room_state => (TwoFoci, RoomState),
    e2e_call_rejoin_msc => (RejoinSameProcess, Msc),
    e2e_call_rejoin_room_state => (RejoinSameProcess, RoomState),
    e2e_call_slot_closed_msc => (SlotClosed, Msc),
    e2e_call_h264_video_msc => (H264Video, Msc),
    e2e_call_shared_sfu_msc => (SharedSfu, Msc),
    e2e_call_shared_sfu_room_state => (SharedSfu, RoomState),
}

/// Process-wide one-time setup, safe to call from every test in this binary.
fn init_test_process() {
    // The dependency tree enables both rustls crypto backends (`ring` via
    // livekit/reqwest, `aws-lc-rs` via matrix-sdk), so rustls can't auto-select a
    // process-level `CryptoProvider` and panics on first TLS handshake. Install
    // one explicitly before any TLS happens (idempotent across tests).
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .try_init();
}

fn harness(scenario: Scenario, compat: MembershipFormat) {
    run_to_completion(OVERALL_DEADLINE, |cfg| run(cfg, scenario, compat));
}

/// Run one end-to-end flow on a fresh runtime, panicking on failure or when
/// it outlives `deadline`.
fn run_to_completion<F>(deadline: Duration, flow: impl FnOnce(Config) -> F)
where
    F: std::future::Future<Output = Result<(), Box<dyn Error>>>,
{
    init_test_process();
    let cfg = Config::from_env();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");
    let outcome = runtime.block_on(async { tokio::time::timeout(deadline, flow(cfg)).await });

    match outcome {
        Err(_) => panic!("e2e call did not finish within {deadline:?}"),
        Ok(Err(error)) => panic!("e2e call failed: {error}"),
        Ok(Ok(())) => {}
    }
}

async fn run(
    cfg: Config,
    scenario: Scenario,
    compat: MembershipFormat,
) -> Result<(), Box<dyn Error>> {
    let bob_sfu = match scenario {
        Scenario::TwoFoci => Sfu::Second,
        Scenario::SharedSfu => Sfu::FirstShared,
        Scenario::SingleFocus
        | Scenario::RejoinSameProcess
        | Scenario::SlotClosed
        | Scenario::H264Video => Sfu::First,
    };
    let (alice_creds, bob_creds) = credentials(&cfg, cfg.homeserver_for(compat, bob_sfu)).await?;

    // 1. Both clients log in and sync.
    let alice = login_and_sync(&cfg, &alice_creds).await?;
    let bob = login_and_sync(&cfg, &bob_creds).await?;
    let bob_id = bob.client.user_id().ok_or("bob has no user id")?.to_owned();
    let alice_client = alice.client.clone();

    // 2. Alice creates the encrypted room and invites bob.
    let room_id = create_encrypted_room(&alice.client, &[&bob_id]).await?;
    println!("[alice] created encrypted room {room_id}, invited {bob_id}");

    // 3. Both sync the new room; bob accepts the invite, and we wait for the
    //    two-member membership to settle on both sides before any RTC signalling.
    let alice_room = wait_for_room(&alice.client, &room_id).await?;
    let bob_room = wait_for_room(&bob.client, &room_id).await?;
    bob_room.join().await?;
    println!("[bob] joined room {room_id}");
    wait_for_joined_members(&alice_room, 2, "alice").await?;
    wait_for_joined_members(&bob_room, 2, "bob").await?;

    // 4. Alice (the room creator, so the only one with the power level for it)
    //    opens the slot. Without an open `m.rtc.slot` in room state, MSC4143
    //    says no member of it counts as joined.
    //
    //    Skipped in the pre-sticky dialect, which has no slot concept at all:
    //    opening one there would be a claim about a room that generation of
    //    Element Call never makes, and the bridge leaves the slot condition
    //    unenforced in that mode anyway.
    if compat != MembershipFormat::RoomState {
        open_slot(
            &alice.client,
            room_id.as_str(),
            &cfg.slot_id,
            "m.call",
            Some(SlotEncryption {
                encryption_type: "m.per_member".to_owned(),
                extra: Default::default(),
            }),
        )
        .await?;
        println!("[alice] opened slot {}", cfg.slot_id);
    }

    // 5. Now both join the call (membership + key exchange + SFU
    //    connect, all through the facade). In two-foci mode each participant
    //    publishes on their own SFU; the engines then cross-connect to the
    //    peer's focus for subscribing (MSC4195 multi-SFU).
    let alice_transport = cfg.transport(compat, Sfu::First);
    let bob_transport = cfg.transport(compat, bob_sfu);
    // Kept so bob can redial on the same room handle after hanging up.
    let bob_room_again = bob_room.clone();
    let mut alice = join_call(
        &cfg,
        alice,
        alice_room,
        &alice_creds.user,
        &alice_transport,
        compat,
    )
    .await?;
    let mut bob = join_call(&cfg, bob, bob_room, &bob_creds.user, &bob_transport, compat).await?;

    // Identity proof: the identity each side publishes under is the one its
    // transport's token flow mints — the hash from the homeserver, the
    // unhashed `{user}:{device}` from a JWT service's `/sfu/get`.
    let minted = |call: &LiveKitCall, transport: &LiveKitTransport| {
        let hashed = !call.local_identity().contains(':');
        hashed == transport.livekit_service_url().is_none()
    };
    let identities_ok = minted(&alice.call, &alice_transport) && minted(&bob.call, &bob_transport);
    println!(
        "[alice] identity {} ({compat:?}); [bob] identity {}",
        alice.call.local_identity(),
        bob.call.local_identity()
    );

    // Signalling proof: each side discovers the other's membership, over
    // whichever carrier the compat mode uses (own + peer == 2).
    let alice_sees = wait_for_members(&alice.call, 2, "alice").await;
    let bob_sees = wait_for_members(&bob.call, 2, "bob").await;

    // 6. Media proof. Single focus: alice publishes a 440 Hz tone and bob
    //    verifies it through the raw LiveKit event stream (the historical
    //    path). Two foci: tones flow in BOTH directions and are verified
    //    through the transport-agnostic media API — bob receiving alice's
    //    tone proves bob's engine connected to alice's focus, and vice versa.
    println!("[alice] publishing 440 Hz tone");
    let _alice_tone = media::publish_tone(&alice.call.session(), 440.0).await?;

    // Bound to the outer scope so the capture tasks are not aborted mid-call:
    // publishers stay alive through teardown, exactly like the single-focus
    // scenario's tone.
    let mut _bob_tone = None;
    let mut _alice_video = None;
    let mut steady_ok = true;
    let (tone_ok, reverse_tone_ok, video_ok, constraints_ok) = match scenario {
        Scenario::SingleFocus | Scenario::RejoinSameProcess | Scenario::SlotClosed => (
            record_and_verify_tone(&mut bob.call, "first-call").await?,
            true,
            true,
            true,
        ),
        Scenario::H264Video => {
            let tone_ok = record_and_verify_tone(&mut bob.call, "first-call").await?;
            // Without an H.264 encoder the publish would quietly fall back to
            // VP8 and the check below would prove nothing.
            let codecs = supported_video_codecs();
            if !codecs.contains(&VideoCodecPreference::H264) {
                return Err(format!("this platform cannot encode H.264 (only {codecs:?})").into());
            }
            println!("[alice] publishing pattern video as H.264");
            let options = PublishOptions::camera(PATTERN)
                .with_video_codec(VideoCodecPreference::H264)
                .with_video_encoding(VideoEncodingLimits {
                    max_bitrate_bps: Some(2_500_000),
                    max_framerate: Some(30),
                });
            _alice_video = Some(publish_pattern(&alice.call, options).await?);
            let video_ok = verify_video_pattern(&bob.call, "bob").await?;
            (tone_ok, true, video_ok, true)
        }
        Scenario::SharedSfu => {
            println!("[bob] publishing 660 Hz tone");
            _bob_tone = Some(media::publish_tone(&bob.call.session(), 660.0).await?);
            let bob_hears = record_peer_tone(&bob.call, "bob", 440.0).await?;
            let alice_hears = record_peer_tone(&alice.call, "alice", 660.0).await?;
            let alice_steady = stays_connected(&mut alice.call, "alice").await;
            let bob_steady = stays_connected(&mut bob.call, "bob").await;
            steady_ok = alice_steady && bob_steady;
            (bob_hears, alice_hears, true, true)
        }
        Scenario::TwoFoci => {
            println!("[bob] publishing 660 Hz tone");
            _bob_tone = Some(media::publish_tone(&bob.call.session(), 660.0).await?);
            let bob_hears = record_peer_tone(&bob.call, "bob", 440.0).await?;
            let alice_hears = record_peer_tone(&alice.call, "alice", 660.0).await?;

            // Video: alice publishes a synthetic half-bright/half-dark
            // pattern through the transport-agnostic publish path; bob
            // verifies the luma split across the two SFUs, then exercises
            // the constraints path by pausing and resuming the stream.
            println!("[alice] publishing pattern video");
            _alice_video = Some(publish_pattern_video(&alice.call).await?);
            let video_ok = verify_video_pattern(&bob.call, "bob").await?;
            let constraints_ok = if video_ok {
                verify_constraints_toggle(&bob.call, "bob").await?
                    && verify_receive_video(&alice.call, &bob.call, &mut _alice_video).await?
            } else {
                false
            };

            (bob_hears, alice_hears, video_ok, constraints_ok)
        }
    };

    // Encryption proof: bob must have imported alice's media key under alice's
    // MSC4195 pseudonymous identity (the JWT `sub`) — direct evidence the key
    // crossed the wire and the identity mapping is correct. With GCM frame E2EE
    // enabled, bob could not have decoded the tone above without it.
    let alice_key_seen_by_bob = bob.call.imported_key_for(alice.call.local_identity());
    println!("[bob] imported alice's per-participant media key: {alice_key_seen_by_bob}");

    // Reactions proof: alice's raised hand and emoji reaction — plain room
    // events relating to her membership event — reach bob's roster and event
    // stream through the timeline bridge, in every dialect.
    let reactions_ok = verify_reactions(&alice.call, &bob.call).await?;

    // Hang up and call again, with alice staying put and still publishing. Her
    // core is the long-lived one across this transition: it retires the key bob's
    // first participation held and must hand his new one a key it can decrypt the
    // next frame with, on a frame cryptor that starts empty.
    let (rejoin_tone_ok, rejoin_key_ok) = if scenario == Scenario::RejoinSameProcess {
        let Participant {
            call: first_call,
            _sync,
        } = bob;
        println!("[bob] leaving, then redialling in the same process");
        first_call.leave().await?;

        let mut second = Participant {
            call: open_call(
                &cfg,
                &bob_room_again,
                &bob_creds.user,
                &bob_transport,
                compat,
            )
            .await?,
            _sync,
        };
        if !wait_for_members(&second.call, 2, "bob-redial").await {
            println!("[bob] WARNING: the second call never saw alice's membership");
        }

        // Wait for alice's key before recording, which the first call never had
        // to do. There, both peers exchanged keys while the call settled and
        // alice only published afterwards. Here she is *already* publishing, so
        // the redial subscribes to her track within milliseconds of connecting —
        // while her key for this new membership is still making its way through
        // a to-device round trip. Recording on subscription samples that gap and
        // sees silence, which says nothing about whether the redial works.
        //
        // The wait is the test being fair, not the test being lenient: a peer
        // that never gets a key fails it just the same, on the deadline.
        let key_ok = wait_for_key(&second.call, alice.call.local_identity(), "bob-redial").await;
        let tone_ok = record_and_verify_tone(&mut second.call, "redial").await?;
        bob = second;
        (tone_ok, key_ok)
    } else {
        (true, true)
    };

    // Alice closes the slot while both are still in the call. Nothing else
    // happens in the room afterwards, so this also shows the close is noticed
    // without other membership traffic to prompt a re-read.
    let slot_closed_ok = if scenario == Scenario::SlotClosed {
        let mut alice_status = alice.call.subscribe_status();
        let mut bob_status = bob.call.subscribe_status();
        println!("[alice] closing slot {}", cfg.slot_id);
        close_slot(&alice_client, room_id.as_str(), &cfg.slot_id).await?;
        let alice_empty = wait_for_member_count(&alice.call, 0, "alice").await;
        let bob_empty = wait_for_member_count(&bob.call, 0, "bob").await;
        // Both calls end themselves; the closer is not exempt.
        let alice_ended = wait_for_slot_closed_end(&mut alice_status, "alice").await;
        let bob_ended = wait_for_slot_closed_end(&mut bob_status, "bob").await;
        alice_empty && bob_empty && alice_ended && bob_ended
    } else {
        true
    };

    // Tear down both peers cleanly and symmetrically: `LiveKitCall::leave` ends the
    // keep-alive, sends the leave event (cancelling the delayed leave), shuts
    // the media engine down (closing peer-focus connections), and closes the
    // own SFU connection. A per-leave timeout keeps a wedged teardown from
    // eating the overall deadline; failures are logged rather than aborting
    // teardown of the other peer, but they fail the test. `LiveKitCall::leave` logs
    // each step at debug level (RUST_LOG=matrix_rtc_livekit=debug) so a
    // timeout here pinpoints which await wedged.
    let mut teardown_ok = true;
    for (participant, label) in [(alice, "alice"), (bob, "bob")] {
        match tokio::time::timeout(Duration::from_secs(30), participant.call.leave()).await {
            Ok(Ok(())) => println!("[{label}] left cleanly"),
            Ok(Err(error)) => {
                teardown_ok = false;
                eprintln!("[{label}] leave failed: {error}");
            }
            Err(_) => {
                teardown_ok = false;
                eprintln!("[{label}] WARNING: leave timed out after 30s (teardown wedged)");
            }
        }
    }

    println!("\n=== RESULT ===");
    println!("compat mode:                            {compat:?}");
    println!("transports ({compat:?}) mint the identities:  {identities_ok}");
    println!("membership discovered by alice:         {alice_sees}");
    println!("membership discovered by bob:           {bob_sees}");
    println!("alice's media key received by bob:      {alice_key_seen_by_bob}");
    println!("tone alice->bob received + verified:    {tone_ok}");
    println!("raised hand + reaction alice->bob:      {reactions_ok}");
    if scenario == Scenario::TwoFoci {
        println!("tone bob->alice received + verified:    {reverse_tone_ok}");
        println!("video pattern alice->bob verified:      {video_ok}");
        println!("constraints pause/resume verified:      {constraints_ok}");
    }
    if scenario == Scenario::SharedSfu {
        println!("tone bob->alice received + verified:    {reverse_tone_ok}");
        println!("one connection, never closed by the SFU: {steady_ok}");
    }
    if scenario == Scenario::H264Video {
        println!("H.264 video pattern alice->bob verified: {video_ok}");
    }
    if scenario == Scenario::RejoinSameProcess {
        println!("alice's key received on bob's redial:   {rejoin_key_ok}");
        println!("tone alice->bob on bob's redial:        {rejoin_tone_ok}");
    }
    if scenario == Scenario::SlotClosed {
        println!("slot close emptied + ended both calls:  {slot_closed_ok}");
    }
    println!("clean teardown (leave both sides):      {teardown_ok}");

    if alice_sees
        && bob_sees
        && identities_ok
        && alice_key_seen_by_bob
        && tone_ok
        && reactions_ok
        && reverse_tone_ok
        && video_ok
        && constraints_ok
        && steady_ok
        && rejoin_tone_ok
        && rejoin_key_ok
        && slot_closed_ok
        && teardown_ok
    {
        println!("END-TO-END TEST PASSED (with per-participant frame E2EE)");
        Ok(())
    } else {
        Err("end-to-end test failed (see WARNING lines above)".into())
    }
}

/// Watches `call` for [`STEADY_WINDOW`]. It must stay connected with nobody
/// reconnecting or unreachable, and the SFU must never have closed the
/// connection we joined on — which it does, for a duplicate identity, to a
/// client holding a second connection to the same SFU room.
async fn stays_connected(call: &mut LiveKitCall, label: &str) -> bool {
    use matrix_rtc_call_sdk::ConnectionState;

    let mut steady = true;
    let deadline = tokio::time::Instant::now() + STEADY_WINDOW;
    while steady && tokio::time::Instant::now() < deadline {
        let status = call.status();
        if !matches!(status, CallStatus::Connected { .. }) {
            println!("[{label}] WARNING: call is no longer connected: {status:?}");
            steady = false;
        }
        let interruptions = call.engine().interruptions();
        if interruptions.own_media != ConnectionState::Connected
            || !interruptions.members_reconnecting.is_empty()
            || !interruptions.members_unreachable.is_empty()
        {
            println!("[{label}] WARNING: media interrupted: {interruptions:?}");
            steady = false;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    while let Ok(event) = call.events().try_recv() {
        if let RoomEvent::Disconnected { reason } = event {
            println!("[{label}] WARNING: the SFU closed our connection: {reason:?}");
            steady = false;
        }
    }
    println!("[{label}] stayed connected for {STEADY_WINDOW:?}: {steady}");
    steady
}

/// Alice raises her hand, lowers it, and reacts; bob must see each step on his
/// call event stream and roster, and alice's second reaction inside the cooldown
/// must be refused locally.
async fn verify_reactions(alice: &LiveKitCall, bob: &LiveKitCall) -> Result<bool, Box<dyn Error>> {
    use matrix_rtc_call::ReactionError;
    use matrix_rtc_call_sdk::LiveKitCallError;

    const DEADLINE: Duration = Duration::from_secs(60);
    let alice_member = alice.membership_id().to_owned();
    let mut events = bob.subscribe_call_events();

    /// The next event of bob's matching `predicate`, or `None` on timeout.
    async fn next_matching(
        events: &mut tokio::sync::broadcast::Receiver<CallEvent>,
        mut predicate: impl FnMut(&CallEvent) -> bool,
    ) -> Option<CallEvent> {
        tokio::time::timeout(DEADLINE, async {
            loop {
                match events.recv().await {
                    Ok(event) if predicate(&event) => return Some(event),
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                }
            }
        })
        .await
        .ok()
        .flatten()
    }

    println!("[alice] raising hand");
    alice.raise_hand().await?;
    let raised = next_matching(&mut events, |event| {
        matches!(event, CallEvent::HandRaised { member_id, .. } if *member_id == alice_member)
    })
    .await
    .is_some();
    println!("[bob] saw alice's hand go up: {raised}");
    let on_roster = bob
        .participants()
        .iter()
        .any(|p| p.member_id == alice_member && p.hand_raised_at_ms.is_some());
    let listed = bob
        .raised_hands()
        .await
        .iter()
        .any(|hand| hand.member_id == alice_member);
    println!("[bob] alice's hand on the roster: {on_roster}, in raised_hands(): {listed}");

    println!("[alice] lowering hand");
    alice.lower_hand().await?;
    let lowered = next_matching(
        &mut events,
        |event| matches!(event, CallEvent::HandLowered { member_id } if *member_id == alice_member),
    )
    .await
    .is_some();
    println!("[bob] saw alice's hand go down: {lowered}");

    println!("[alice] reacting 👏 (clapping)");
    alice.send_reaction("👏", "clapping").await?;
    let reaction = next_matching(&mut events, |event| {
        matches!(event, CallEvent::Reaction { member_id, .. } if *member_id == alice_member)
    })
    .await;
    let reaction_ok = matches!(
        &reaction,
        Some(CallEvent::Reaction { emoji, name, sound, .. })
            if emoji == "👏" && name == "clapping" && sound == "clap"
    );
    println!("[bob] saw alice's reaction: {reaction:?}");

    // Inside Element Call's window a second reaction would be dropped by every
    // peer, so the SDK refuses it before it reaches the homeserver.
    let cooldown_ok = matches!(
        alice.send_reaction("🎉", "party").await,
        Err(LiveKitCallError::Reaction(ReactionError::Cooldown { .. }))
    );
    println!("[alice] second reaction refused by the cooldown: {cooldown_ok}");

    Ok(raised && on_roster && listed && lowered && reaction_ok && cooldown_ok)
}

/// Poll until the roster shows a remote participant, or `deadline`.
async fn wait_for_peer(
    call: &LiveKitCall,
    deadline: tokio::time::Instant,
) -> Option<MediaParticipant> {
    loop {
        if let Some(peer) = call.participants().into_iter().find(|p| !p.is_local) {
            return Some(peer);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Poll until the peer's stream of `kind` is subscribed, or `deadline`.
async fn wait_for_remote_track(
    call: &LiveKitCall,
    member_id: &str,
    kind: MediaStreamKind,
    deadline: tokio::time::Instant,
) -> Option<std::sync::Arc<dyn matrix_rtc_transport::RemoteTrackHandle>> {
    loop {
        if let Some(track) = call.remote_track(member_id, kind) {
            return Some(track);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Abort-on-drop guard for the synthetic video capture task.
struct VideoPublisher {
    task: tokio::task::JoinHandle<()>,
    /// The publication, for reading its send statistics.
    track: std::sync::Arc<dyn matrix_rtc_transport::LocalTrackHandle>,
}

impl Drop for VideoPublisher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// The size mobile captures at since plan 023: livekit encodes it as three
// simulcast layers, 240x180, 480x360 and 960x720.
const PATTERN: VideoSourceConfig = VideoSourceConfig {
    width: 960,
    height: 720,
};

/// An I420 frame whose left half is bright (Y=235) and right half dark
/// (Y=16) — a split that survives VP8 compression comfortably.
fn pattern_frame(size: VideoSourceConfig) -> VideoFrame {
    let width = size.width as usize;
    let height = size.height as usize;
    let chroma_width = size.width.div_ceil(2) as usize;
    let chroma_height = size.height.div_ceil(2) as usize;

    let mut data_y = vec![16u8; width * height];
    for row in data_y.chunks_exact_mut(width) {
        row[..width / 2].fill(235);
    }
    VideoFrame {
        buffer: I420Buffer {
            width: size.width,
            height: size.height,
            data_y,
            stride_y: size.width,
            data_u: vec![128u8; chroma_width * chroma_height],
            stride_u: chroma_width as u32,
            data_v: vec![128u8; chroma_width * chroma_height],
            stride_v: chroma_width as u32,
        },
        rotation: VideoRotation::Deg0,
        timestamp_us: 0,
    }
}

/// Publish the pattern as a camera track at ~15 fps through the
/// transport-agnostic publish path.
async fn publish_pattern_video(call: &LiveKitCall) -> Result<VideoPublisher, Box<dyn Error>> {
    publish_pattern(call, PublishOptions::camera(PATTERN)).await
}

/// Publish the pattern with `options` (its size included) and feed it at
/// ~15 fps until the returned guard drops.
async fn publish_pattern(
    call: &LiveKitCall,
    options: PublishOptions,
) -> Result<VideoPublisher, Box<dyn Error>> {
    let size = options.video.ok_or("a pattern needs a video source")?;
    let track = call.publish(options).await?;
    let capture = track.clone();
    let task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(66));
        let mut captured = 0u64;
        loop {
            ticker.tick().await;
            if let Err(error) = capture.capture_video(pattern_frame(size)) {
                eprintln!("[alice] video capture failed after {captured} frames: {error}");
                break;
            }
            captured += 1;
            // ~every 5s at 15fps, so a silent capture-side death is visible.
            if captured.is_multiple_of(75) {
                println!("[alice] captured {captured} video frames");
            }
        }
    });
    Ok(VideoPublisher { task, track })
}

/// Mean luma of the left and right halves of a frame, honouring the stride.
fn halves_mean_luma(buffer: &I420Buffer) -> (f64, f64) {
    let width = buffer.width as usize;
    let stride = buffer.stride_y as usize;
    let half = width / 2;
    let (mut left, mut right, mut count) = (0u64, 0u64, 0u64);
    for row in 0..buffer.height as usize {
        let line = &buffer.data_y[row * stride..][..width];
        left += line[..half].iter().map(|&y| u64::from(y)).sum::<u64>();
        right += line[half..].iter().map(|&y| u64::from(y)).sum::<u64>();
        count += half as u64;
    }
    (left as f64 / count as f64, right as f64 / count as f64)
}

/// Receive the peer's camera stream through the media API and verify the
/// half-bright/half-dark pattern.
async fn verify_video_pattern(call: &LiveKitCall, label: &str) -> Result<bool, Box<dyn Error>> {
    use futures_util::StreamExt;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let Some(peer) = wait_for_peer(call, deadline).await else {
        println!("[{label}] WARNING: no remote participant on the roster");
        return Ok(false);
    };
    let Some(track) =
        wait_for_remote_track(call, &peer.member_id, MediaStreamKind::Camera, deadline).await
    else {
        println!(
            "[{label}] WARNING: no camera stream from {} within 60s",
            peer.member_id
        );
        return Ok(false);
    };
    println!("[{label}] receiving camera stream of {}", peer.member_id);
    // A new video plays only once constrained, as a host does on showing it.
    call.set_constraints(
        &peer.member_id,
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );

    let mut frames = track
        .video_frames()
        .ok_or("camera track has no video frame stream")?;
    let mut seen = 0usize;
    loop {
        let frame = match tokio::time::timeout_at(deadline, frames.next()).await {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                println!("[{label}] WARNING: video frame stream ended");
                return Ok(false);
            }
            Err(_) => {
                println!("[{label}] WARNING: no video frame within the deadline");
                return Ok(false);
            }
        };
        seen += 1;
        // Skip the first few frames: early keyframes can still be settling.
        if seen < 5 {
            continue;
        }
        let (left, right) = halves_mean_luma(&frame.buffer);
        println!(
            "[{label}] video frame {}x{}: left/right luma {left:.0}/{right:.0}",
            frame.buffer.width, frame.buffer.height,
        );
        return Ok(left > 140.0 && right < 90.0);
    }
}

/// Exercise both constraint demand states on the peer's camera stream:
///
/// 1. `visible = false` → **pause** (subscription kept): frames stop, then
///    resume instantly on `visible = true` — the scroll case.
/// 2. `enabled = false` → **off**: the stream is released as fully as the
///    transport supports (LiveKit currently pauses too — its client-side
///    resubscribe is unreliable at 0.7.48), then `enabled = true` brings
///    frames back — the closed-tile case. The re-fetch loop below stays
///    valid for transports whose `Off` really unsubscribes (new track).
async fn verify_constraints_toggle(
    call: &LiveKitCall,
    label: &str,
) -> Result<bool, Box<dyn Error>> {
    use futures_util::StreamExt;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let Some(peer) = wait_for_peer(call, deadline).await else {
        return Ok(false);
    };
    let Some(track) =
        wait_for_remote_track(call, &peer.member_id, MediaStreamKind::Camera, deadline).await
    else {
        return Ok(false);
    };
    let mut frames = track
        .video_frames()
        .ok_or("camera track has no video frame stream")?;

    // --- Pause / resume (visible) -----------------------------------------
    call.set_constraints(
        &peer.member_id,
        MediaStreamKind::Camera,
        MediaConstraints {
            visible: false,
            ..Default::default()
        },
    );

    // Frames may still be in flight; paused = a 3s window with none.
    let paused = loop {
        match tokio::time::timeout(Duration::from_secs(3), frames.next()).await {
            Ok(Some(_)) => {
                if tokio::time::Instant::now() >= deadline {
                    break false;
                }
            }
            Ok(None) => break false,
            Err(_) => break true,
        }
    };
    println!("[{label}] video paused while visible=false: {paused}");

    call.set_constraints(
        &peer.member_id,
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    let resumed = matches!(
        tokio::time::timeout(Duration::from_secs(15), frames.next()).await,
        Ok(Some(_))
    );
    println!("[{label}] video resumed after visible=true: {resumed}");

    // --- Unsubscribe / resubscribe (enabled) -------------------------------
    call.set_constraints(
        &peer.member_id,
        MediaStreamKind::Camera,
        MediaConstraints {
            enabled: false,
            ..Default::default()
        },
    );

    // The unsubscribe drops the track: the frame stream ends (or at least
    // goes silent while teardown propagates).
    let stopped = loop {
        match tokio::time::timeout(Duration::from_secs(5), frames.next()).await {
            Ok(Some(_)) => {
                if tokio::time::Instant::now() >= deadline {
                    break false;
                }
            }
            Ok(None) => break true, // stream ended: track dropped
            Err(_) => break true,   // silent long enough
        }
    };
    println!("[{label}] video stopped after enabled=false: {stopped}");

    // Re-enabling renegotiates the subscription; a NEW track appears (the
    // engine re-announces the stream), so re-fetch the handle.
    call.set_constraints(
        &peer.member_id,
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    // Wait out the old handle: the tracks map entry is replaced on
    // resubscription. Poll for frames on a fresh stream.
    let restart_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut restarted = false;
    while tokio::time::Instant::now() < restart_deadline {
        if let Some(track) = call.remote_track(&peer.member_id, MediaStreamKind::Camera)
            && let Some(mut fresh_frames) = track.video_frames()
            && matches!(
                tokio::time::timeout(Duration::from_secs(5), fresh_frames.next()).await,
                Ok(Some(_))
            )
        {
            restarted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("[{label}] video restarted after enabled=true: {restarted}");

    Ok(paused && resumed && stopped && restarted)
}

/// RTP packets received on `member_id`'s `kind` over `window`; `None` while
/// the stream has no counters.
async fn packets_over(
    call: &LiveKitCall,
    member_id: &str,
    kind: MediaStreamKind,
    window: Duration,
) -> Option<u64> {
    let before = call.receive_stats(member_id, kind).await?.packets_received;
    tokio::time::sleep(window).await;
    let after = call.receive_stats(member_id, kind).await?.packets_received;
    Some(after.saturating_sub(before))
}

/// 055: the receive switch, on bob's side.
///
/// 1. Off: alice's camera stops arriving within a second while her
///    microphone keeps flowing.
/// 2. Off: a camera alice publishes anew (the shape of a member joining
///    during the mode) is not subscribed at all.
/// 3. On: her camera is subscribed and flows again.
async fn verify_receive_video(
    alice: &LiveKitCall,
    bob: &LiveKitCall,
    alice_video: &mut Option<VideoPublisher>,
) -> Result<bool, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let Some(peer) = wait_for_peer(bob, deadline).await else {
        return Ok(false);
    };
    let alice_id = peer.member_id;
    let window = Duration::from_secs(2);
    bob.set_constraints(
        &alice_id,
        MediaStreamKind::Camera,
        MediaConstraints::default(),
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let flowing = packets_over(bob, &alice_id, MediaStreamKind::Camera, window).await;
    println!("[bob] camera packets before the switch: {flowing:?}");

    bob.set_receive_video(false);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let camera = packets_over(bob, &alice_id, MediaStreamKind::Camera, window).await;
    let microphone = packets_over(bob, &alice_id, MediaStreamKind::Microphone, window).await;
    println!("[bob] video off: camera packets {camera:?}, microphone packets {microphone:?}");
    let paused = flowing.is_some_and(|n| n > 0)
        && camera.is_some_and(|n| n == 0)
        && microphone.is_some_and(|n| n > 0);

    println!("[alice] republishing her camera while bob receives no video");
    alice_video.take();
    alice.engine().unpublish(MediaStreamKind::Camera).await?;
    wait_until_gone(bob, &alice_id, MediaStreamKind::Camera).await;
    *alice_video = Some(publish_pattern_video(alice).await?);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let held_back = bob
        .remote_track(&alice_id, MediaStreamKind::Camera)
        .is_none();
    println!("[bob] new camera left unsubscribed while video is off: {held_back}");

    bob.set_receive_video(true);
    let resumed_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let resubscribed =
        wait_for_remote_track(bob, &alice_id, MediaStreamKind::Camera, resumed_deadline)
            .await
            .is_some();
    // A new video plays once constrained; bob's constraint from step 1 still
    // stands, so nothing more is asked.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let resumed = resubscribed
        && packets_over(bob, &alice_id, MediaStreamKind::Camera, window)
            .await
            .is_some_and(|n| n > 0);
    println!("[bob] video on: camera subscribed {resubscribed}, flowing {resumed}");

    Ok(paused && held_back && resumed)
}

/// Waits up to 10 s for `member_id`'s `kind` to leave `call`.
async fn wait_until_gone(call: &LiveKitCall, member_id: &str, kind: MediaStreamKind) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while call.remote_track(member_id, kind).is_some() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Receive a peer's tone through the transport-agnostic media API: find the
/// remote participant on the roster, wait for their microphone stream (in
/// two-foci mode this only appears once the engine has connected to *their*
/// focus), pull ~2s of PCM off the frame stream, and verify the frequency.
async fn record_peer_tone(
    call: &LiveKitCall,
    label: &str,
    freq: f64,
) -> Result<bool, Box<dyn Error>> {
    use futures_util::StreamExt;
    use matrix_rtc_transport::MediaStreamKind;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);

    let peer = loop {
        if let Some(peer) = call.participants().into_iter().find(|p| !p.is_local) {
            break peer;
        }
        if tokio::time::Instant::now() >= deadline {
            println!("[{label}] WARNING: no remote participant on the roster within 60s");
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    let target_samples = media::SAMPLE_RATE as usize * 2;
    let mut pcm: Vec<i16> = Vec::with_capacity(target_samples);
    // A stream that stalls or ends is fetched again, as a host does on the
    // next `StreamAdded`: when the peer's media moves to another SFU, the
    // stream held from the old one goes quiet before the new one lands.
    while pcm.len() < target_samples {
        let track = loop {
            if let Some(track) = call.remote_track(&peer.member_id, MediaStreamKind::Microphone) {
                break track;
            }
            if tokio::time::Instant::now() >= deadline {
                println!(
                    "[{label}] WARNING: no microphone stream from {} within 60s",
                    peer.member_id
                );
                return Ok(false);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        println!(
            "[{label}] receiving microphone stream of {} ({})",
            peer.member_id, peer.user_id
        );
        let mut frames = track
            .audio_frames()
            .ok_or("microphone track has no audio frame stream")?;
        while pcm.len() < target_samples {
            let stall = (tokio::time::Instant::now() + Duration::from_secs(3)).min(deadline);
            match tokio::time::timeout_at(stall, frames.next()).await {
                Ok(Some(frame)) => pcm.extend_from_slice(&frame.data),
                Ok(None) => {
                    println!("[{label}] frame stream ended after {} samples", pcm.len());
                    break;
                }
                Err(_) => {
                    println!(
                        "[{label}] WARNING: frame stream stalled at {} samples",
                        pcm.len()
                    );
                    break;
                }
            }
        }
        if pcm.len() >= target_samples || tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let energy = media::detect_tone(&pcm, media::SAMPLE_RATE, freq);
    println!(
        "[{label}] {freq} Hz energy ratio: {energy:.3} over {} samples",
        pcm.len()
    );
    Ok(energy > 0.5)
}

/// Consume bob's SFU events until a remote audio track is subscribed, record a
/// couple of seconds, write a WAV, and verify the 440 Hz tone.
/// Where this test writes recordings: `target/e2e/`, inside the repository.
///
/// Not the system temp directory — on macOS that is a per-user
/// `/var/folders/…` path nobody can guess from the outside, so the evidence a
/// failed run leaves behind is effectively hidden. `target/` is already
/// git-ignored and `cargo clean` disposes of it.
///
/// Derived from `CARGO_TARGET_TMPDIR` (`<target-dir>/tmp`) because that is the
/// only pointer cargo gives an integration test to the target directory, which
/// `CARGO_TARGET_DIR` may have relocated.
fn artifact_dir() -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .parent()
        .unwrap_or_else(|| Path::new("target"))
        .join("e2e");
    if let Err(error) = std::fs::create_dir_all(&dir) {
        eprintln!("could not create {}: {error}", dir.display());
    }
    dir
}

/// `label` names the recording, so a scenario that records more than once (the
/// redial) keeps both files instead of overwriting the first — the two are
/// different evidence when only the second one fails.
async fn record_and_verify_tone(
    call: &mut LiveKitCall,
    label: &str,
) -> Result<bool, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    loop {
        let event = match tokio::time::timeout_at(deadline, call.events().recv()).await {
            Ok(Some(event)) => event,
            Ok(None) => {
                println!("[bob] SFU event stream ended before any track arrived");
                return Ok(false);
            }
            Err(_) => {
                println!("[bob] WARNING: no remote track within 30s");
                return Ok(false);
            }
        };

        match event {
            RoomEvent::TrackSubscribed {
                track, participant, ..
            } => {
                println!("[bob] track subscribed from {:?}", participant.identity());
                if let RemoteTrack::Audio(audio) = track {
                    println!("[bob] recording ~2s of audio...");
                    let pcm = media::record_track(&audio, Duration::from_secs(2)).await;
                    // CI uploads target/e2e/ on failure, so keep the name stable.
                    let wav_path = artifact_dir().join(format!("received-{label}.wav"));
                    let wav_path = wav_path.to_string_lossy();
                    if let Err(error) = media::write_wav(&wav_path, &pcm, media::SAMPLE_RATE) {
                        eprintln!("[bob] failed to write WAV: {error}");
                    } else {
                        println!("[bob] wrote {wav_path} ({} samples)", pcm.len());
                    }
                    let energy = media::detect_tone(&pcm, media::SAMPLE_RATE, 440.0);
                    println!("[bob] 440 Hz energy ratio: {energy:.3}");
                    return Ok(energy > 0.5);
                }
            }
            RoomEvent::Disconnected { reason } => {
                println!("[bob] disconnected from SFU: {reason:?}");
                return Ok(false);
            }
            _ => {}
        }
    }
}
