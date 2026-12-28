// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! In-process smoke tests of the media FFI surface, driving the exported
//! functions exactly as a host would (the uniffi traits are implemented in
//! Rust here). Run with `cargo test -p matrix-rtc-ffi --features media` —
//! they need the libwebrtc build, but no SFU and no homeserver.

use crate::backend::test_support::MockHost;
use crate::backend::{FfiEventEncryption, FfiEventIn};
use crate::params::FfiJoinTransport;
use crate::{
    FfiJoinSessionParams, FfiLeaveSessionParams, FfiRoomOptions, RtcCall, RtcClient, RtcRoom,
};
use std::sync::Arc;

use super::session::{DISCONNECT_BUDGET, MediaSession, MediaSessionConfig, connect_media_session};
use super::types::{
    FfiConnectionState, FfiInterruptions, FfiLocalState, FfiMediaConstraints, FfiQualityLimitation,
    FfiSendStats, FfiStreamKind, FfiStreamRef, FfiTileId, FfiTileRoster, FfiVideoDetail,
    zip_stream_stats,
};
use super::{MediaFfiError, runtime};

/// An SFU nobody reaches: the mock homeserver's tokens for it never come
/// ([`dead_sfu_host`]), so no connection to it is ever attempted.
const DEAD_SFU_URL: &str = "ws://127.0.0.1:9";

/// A host whose homeserver cannot be reached for SFU tokens: every focus is
/// dead, and the failure stays before any WebRTC is set up.
fn dead_sfu_host() -> Arc<MockHost> {
    let mock = MockHost::new();
    mock.unreachable_tokens
        .store(true, std::sync::atomic::Ordering::SeqCst);
    mock
}

fn config() -> MediaSessionConfig {
    MediaSessionConfig::default()
}

fn dead_sfu() -> FfiJoinTransport {
    FfiJoinTransport::Publish {
        url: Some(DEAD_SFU_URL.to_owned()),
        livekit_service_url: None,
    }
}

/// Opens the room with an open slot, the way a host does on subscribe, and
/// joins it with `transport`. The room comes back too: dropping it would end
/// the subscription.
fn joined_call(mock: &Arc<MockHost>, transport: FfiJoinTransport) -> (Arc<RtcRoom>, Arc<RtcCall>) {
    let client = RtcClient::new(mock.clone());
    runtime().block_on(async {
        let open = client
            .clone()
            .room("!room:example.org".to_owned(), FfiRoomOptions::default());
        tokio::pin!(open);
        let seed = async {
            while mock.subjects("!room:example.org").is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            let sink = mock.room_sink("!room:example.org");
            sink.on_encryption(false);
            sink.on_state_events(
                matrix_rtc_core::SLOT_EVENT_TYPE.to_owned(),
                vec![FfiEventIn {
                    event_id: "$slot".to_owned(),
                    sender: "@admin:example.org".to_owned(),
                    event_type: matrix_rtc_core::SLOT_EVENT_TYPE.to_owned(),
                    state_key: Some("m.call#room".to_owned()),
                    origin_server_ts: 1,
                    content_json: r#"{"status":"open","application":{"type":"m.call"}}"#.to_owned(),
                    encryption: FfiEventEncryption {
                        encrypted: false,
                        sender_device_id: None,
                        sender_confirmed: None,
                    },
                }],
            );
            sink.on_joined_members(vec!["@alice:example.org".to_owned()]);
            sink.on_sticky_events(Vec::new());
        };
        let (room, ()) = tokio::join!(open, seed);
        let room = room.unwrap();
        let call = room
            .clone()
            .join_call(FfiJoinSessionParams {
                application_slot_id: None,
                transport,
                keep_alive_timeout_ms: None,
                sticky_duration_ms: None,
                degraded_lifetime_ms: None,
                encryption_config: None,
                kind: crate::FfiCallKind::Group { notify: None },
                reactions: None,
                intent: None,
            })
            .await
            .unwrap();
        (room, call)
    })
}

#[test]
fn connect_requires_a_live_call() {
    let mock = MockHost::new();
    let (_room, call) = joined_call(&mock, dead_sfu());
    runtime()
        .block_on(call.leave(FfiLeaveSessionParams { leave_reason: None }))
        .unwrap();
    let result = runtime().block_on(connect_media_session(call, config()));
    assert!(
        matches!(result, Err(MediaFfiError::NotJoined(_))),
        "connecting media on a call that has left must fail with NotJoined",
    );
}

/// 034 C10: the session returns at once whatever the SFU does; a dead one
/// shows as our own media connecting (never up, so not reconnecting), and is
/// given up at the end of the budget, the call ending `NeverConnected`.
fn a_dead_own_focus_is_given_up_at_the_end_of_the_budget(
    transport: FfiJoinTransport,
    mock: Arc<MockHost>,
) {
    let (_room, call) = joined_call(&mock, transport);

    let session = runtime()
        .block_on(connect_media_session(
            call.clone(),
            MediaSessionConfig {
                own_reconnect_budget_ms: Some(1_000),
                ..config()
            },
        ))
        .expect("returns without waiting for the SFU");
    assert_eq!(
        session.interruptions().own_media,
        FfiConnectionState::Connecting
    );
    assert!(matches!(call.status(), crate::FfiCallStatus::Connecting));

    let ended = runtime().block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let crate::FfiCallStatus::Ended { reason } = call.status() {
                    return reason;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("ended within the budget")
    });
    assert!(
        matches!(
            ended,
            crate::FfiCallEnd::ConnectionClosed {
                reason: crate::FfiConnectionLossReason::NeverConnected,
                ..
            }
        ),
        "{ended:?}"
    );
}

#[test]
fn wiring_reaches_the_transport_and_gives_a_dead_sfu_up() {
    a_dead_own_focus_is_given_up_at_the_end_of_the_budget(dead_sfu(), dead_sfu_host());
}

#[test]
fn an_advertised_join_connects_to_the_advertised_focus() {
    let mock = dead_sfu_host();
    *mock.transports_json.lock().unwrap() =
        serde_json::json!([{ "type": "m.livekit", "url": DEAD_SFU_URL }]).to_string();
    // The host passed no focus: trying the dead one means it came from the call.
    a_dead_own_focus_is_given_up_at_the_end_of_the_budget(FfiJoinTransport::Advertised, mock);
}

#[test]
fn a_receive_only_call_connects_without_a_focus_of_its_own() {
    let mock = MockHost::new();
    let (_room, call) = joined_call(&mock, FfiJoinTransport::ReceiveOnly);

    let session = runtime()
        .block_on(connect_media_session(call, config()))
        .expect("no own focus to connect to");
    runtime()
        .block_on(session.disconnect())
        .expect("disconnect");
}

#[test]
fn a_close_that_hangs_does_not_hold_the_disconnect() {
    let (release, released) = std::sync::mpsc::channel();
    let session = runtime().block_on(async {
        let engine = idle_engine();
        let events = engine.subscribe_events();
        MediaSession::new(
            matrix_rtc_call_sdk::MediaAttachment {
                engine,
                own_connection: Some(BlockingConnection {
                    released: std::sync::Mutex::new(released),
                }),
                own_identity: "own".to_owned(),
                events,
            },
            Arc::new(matrix_rtc_transport::MediaKeyHandler::new()),
        )
    });

    let started = std::time::Instant::now();
    runtime()
        .block_on(session.disconnect())
        .expect("a hung close is not a failed disconnect");
    let waited = started.elapsed();

    assert!(
        waited >= DISCONNECT_BUDGET,
        "returned before the close gave up: {waited:?}"
    );
    assert!(
        waited < DISCONNECT_BUDGET + std::time::Duration::from_secs(1),
        "held past the budget: {waited:?}"
    );
    // Frees the runtime worker the close is still blocking.
    release.send(()).expect("the close is still waiting");
}

/// An engine with no transports and nothing to follow.
fn idle_engine() -> matrix_rtc_call_sdk::CallEngine {
    let (_memberships, memberships_rx) = tokio::sync::watch::channel(Vec::new());
    matrix_rtc_call_sdk::CallEngine::new(
        matrix_rtc_call_sdk::EngineConfig {
            transports: Vec::new(),
            own_member_id: "own".to_owned(),
            ctx: matrix_rtc_transport::ConnectionContext {
                room_id: "!room:example.org".to_owned(),
                slot_id: "m.call#room".to_owned(),
                member: matrix_rtc_transport::OwnMemberClaims {
                    member_id: "own".to_owned(),
                    user_id: "@alice:example.org".to_owned(),
                    device_id: "DEVICE".to_owned(),
                },
                e2ee: true,
            },
            own_connection_key: None,
            raised_hands: None,
            reactions: None,
            ended: None,
            media_status: None,
            stability: Default::default(),
            signalling: None,
            own_membership_lapsed: None,
            own_reconnect_budget: matrix_rtc_transport::pool::OWN_RECONNECT_BUDGET,
            sfu_fallback: false,
        },
        memberships_rx,
    )
}

/// An own-focus connection whose close blocks its thread, the way a stuck
/// synchronous libwebrtc call does, until the test releases it.
struct BlockingConnection {
    released: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

#[async_trait::async_trait]
impl matrix_rtc_transport::TransportConnection for BlockingConnection {
    fn connection_key(&self) -> &str {
        "own"
    }

    async fn publish(
        &self,
        _options: matrix_rtc_transport::PublishOptions,
    ) -> Result<Arc<dyn matrix_rtc_transport::LocalTrackHandle>, matrix_rtc_transport::TransportError>
    {
        Err(matrix_rtc_transport::TransportError::Unsupported(
            "nothing is published here".into(),
        ))
    }

    async fn close(&self) -> Result<(), matrix_rtc_transport::TransportError> {
        let _ = self.released.lock().unwrap().recv();
        Ok(())
    }
}

#[test]
fn constraint_dtos_fold_like_the_core_model() {
    let constraints: matrix_rtc_transport::MediaConstraints = FfiMediaConstraints {
        enabled: true,
        visible: false,
        detail: FfiVideoDetail::Dimensions {
            width: 320,
            height: 180,
        },
    }
    .into();

    assert!(matches!(
        constraints.detail,
        matrix_rtc_transport::VideoDetail::Dimensions(d) if d.width == 320 && d.height == 180
    ));
    let resolved = constraints.resolve(matrix_rtc_transport::MediaStreamKind::Camera);
    assert_eq!(resolved.demand, matrix_rtc_transport::StreamDemand::Paused);
}

#[test]
fn send_stats_dtos_keep_every_layer_in_order() {
    use matrix_rtc_transport::{QualityLimitation, SendLayerStats, SendStats};

    let layer = |rid: &str, height: u32, active: bool| SendLayerStats {
        rid: rid.to_owned(),
        frame_width: height * 4 / 3,
        frame_height: height,
        active,
        ..Default::default()
    };
    let mut top = layer("f", 720, false);
    top.quality_limitation = QualityLimitation::Bandwidth;
    let stats: FfiSendStats = SendStats {
        layers: vec![layer("q", 180, true), layer("h", 360, true), top],
        codec: Some("video/VP9".to_owned()),
    }
    .into();
    assert_eq!(stats.codec.as_deref(), Some("video/VP9"));

    let shape: Vec<_> = stats
        .layers
        .iter()
        .map(|l| (l.rid.as_str(), l.frame_height, l.active))
        .collect();
    assert_eq!(
        shape,
        [("q", 180, true), ("h", 360, true), ("f", 720, false)]
    );
    assert_eq!(
        stats.layers[2].quality_limitation,
        FfiQualityLimitation::Bandwidth
    );
}

// ---- tile DTOs (spec 002) ------------------------------------------------------

fn participant(id: &str) -> matrix_rtc_call_sdk::Participant {
    matrix_rtc_call_sdk::Participant {
        member_id: id.to_owned(),
        user_id: format!("@{id}:example.org"),
        device_id: None,
        is_local: false,
        connection: matrix_rtc_call_sdk::ConnectionState::Connected,
        unable_to_decrypt: None,
        streams: vec![],
        hand_raised_at_ms: None,
        hand_raised_position: None,
        joined_at_ms: None,
    }
}

/// 034 C5, C6: the interruptions record and the connection state cross the
/// FFI field for field.
#[test]
fn interruptions_cross_the_ffi_cause_by_cause() {
    use matrix_rtc_call_sdk::{ConnectionState, Interruptions};
    let record = Interruptions {
        signalling: matrix_rtc_call::SignallingHealth::Unreachable { since_ms: 7 },
        own_membership_lapsed: true,
        own_media: ConnectionState::Reconnecting,
        members_reconnecting: vec!["bob".to_owned()],
        members_unreachable: vec!["carol".to_owned()],
        unable_to_decrypt: vec!["dave".to_owned()],
        unmappable: vec!["id-erin".to_owned()],
    };
    assert_eq!(
        FfiInterruptions::from(record),
        FfiInterruptions {
            signalling: crate::FfiSignallingHealth::Unreachable { since_ms: 7 },
            own_membership_lapsed: true,
            own_media: FfiConnectionState::Reconnecting,
            members_reconnecting: vec!["bob".to_owned()],
            members_unreachable: vec!["carol".to_owned()],
            unable_to_decrypt: vec!["dave".to_owned()],
            unmappable: vec!["id-erin".to_owned()],
        }
    );
    assert_eq!(
        FfiInterruptions::from(Interruptions::default()).own_media,
        FfiConnectionState::Connected
    );
}

#[test]
fn tile_id_round_trips_through_the_ffi() {
    use matrix_rtc_call_sdk::TileKind::{Person, ScreenShare};
    for kind in [Person, ScreenShare] {
        let id = matrix_rtc_call_sdk::TileId {
            member_id: "m".to_owned(),
            kind,
        };
        let back: matrix_rtc_call_sdk::TileId = FfiTileId::from(id.clone()).into();
        assert_eq!(back, id);
    }
}

#[test]
fn stream_ref_converts_every_kind() {
    use FfiStreamKind::{Camera, Data, Microphone, ScreenShare, ScreenShareAudio};
    for kind in [Microphone, Camera, ScreenShare, ScreenShareAudio, Data] {
        let (member_id, back): (String, matrix_rtc_transport::MediaStreamKind) = FfiStreamRef {
            member_id: "m".to_owned(),
            kind,
        }
        .into();
        assert_eq!(member_id, "m");
        assert_eq!(FfiStreamKind::from(back), kind);
    }
}

#[test]
fn stream_stats_dto_zips_request_with_results() {
    let request = vec![
        FfiStreamRef {
            member_id: "bob".to_owned(),
            kind: FfiStreamKind::Microphone,
        },
        FfiStreamRef {
            member_id: "bob".to_owned(),
            kind: FfiStreamKind::Camera,
        },
    ];
    let answered = matrix_rtc_transport::ReceiveStats {
        packets_received: 7,
        ..Default::default()
    };
    let dto = zip_stream_stats(request, vec![Some(answered), None]);

    assert_eq!(dto.len(), 2);
    assert_eq!(dto[0].member_id, "bob");
    assert_eq!(dto[0].kind, FfiStreamKind::Microphone);
    assert_eq!(dto[0].stats.as_ref().map(|s| s.packets_received), Some(7));
    assert_eq!(dto[1].kind, FfiStreamKind::Camera);
    // Asked about and answered with nothing, rather than left out.
    assert!(dto[1].stats.is_none());
}

#[test]
fn tile_roster_dto_preserves_order_and_detail() {
    let roster: Vec<_> = (0..5).map(|i| participant(&format!("m{i}"))).collect();
    let ranked = matrix_rtc_call_sdk::derive_tiles(
        &roster,
        &Default::default(),
        &Default::default(),
        &Default::default(),
        0,
    )
    .remote;
    let last = ranked[4].id();
    let w = matrix_rtc_call_sdk::DetailWindow {
        offset: 1,
        len: 2,
        also: [last].into(),
    };
    let dto: FfiTileRoster = matrix_rtc_call_sdk::window(&ranked, &w).into();

    assert_eq!(dto.order.len(), 5, "order is never truncated");
    assert_eq!(dto.detail.len(), 3);
    // Detail joins to order by id: ranks 1 and 2, plus the named last tile.
    let detail_ids: Vec<&str> = dto.detail.iter().map(|t| t.member_id.as_str()).collect();
    let expected: Vec<&str> = [1usize, 2, 4]
        .iter()
        .map(|&i| dto.order[i].id.member_id.as_str())
        .collect();
    assert_eq!(detail_ids, expected);
}

#[test]
fn local_state_dto_carries_the_share_flag() {
    let mut me = participant("me");
    me.is_local = true;
    let own = matrix_rtc_call_sdk::derive_tiles(
        &[me],
        &Default::default(),
        &Default::default(),
        &Default::default(),
        0,
    )
    .own
    .expect("own tile");
    let dto: FfiLocalState = matrix_rtc_call_sdk::LocalState {
        tile: own,
        is_screen_sharing: true,
    }
    .into();
    assert_eq!(dto.tile.member_id, "me");
    assert!(dto.is_screen_sharing);
}

/// 067 R19: a member on a connection the SFU closed for a duplicate identity
/// is unreachable, and the tile says so over the FFI with the state it
/// already had.
#[test]
fn an_unreachable_member_s_tile_says_so_over_the_ffi() {
    let mut bob = participant("bob");
    bob.connection = matrix_rtc_call_sdk::ConnectionState::Unreachable;
    let ranked = matrix_rtc_call_sdk::derive_tiles(
        &[bob],
        &Default::default(),
        &Default::default(),
        &Default::default(),
        0,
    )
    .remote;
    let w = matrix_rtc_call_sdk::DetailWindow {
        offset: 0,
        len: 1,
        also: Default::default(),
    };
    let dto: FfiTileRoster = matrix_rtc_call_sdk::window(&ranked, &w).into();
    assert_eq!(dto.detail.len(), 1);
    assert_eq!(dto.detail[0].member_id, "bob");
    assert_eq!(dto.detail[0].connection, FfiConnectionState::Unreachable);
}
