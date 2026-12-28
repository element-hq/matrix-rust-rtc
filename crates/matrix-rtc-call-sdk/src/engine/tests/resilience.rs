// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! 034: connection state, decryptability, the lapse's pause and the
//! interruptions record.

use super::*;
use crate::tile::TileKind;

fn record(fx: &Fixture) -> Interruptions {
    fx.engine.interruptions()
}

fn unsupported(member_id: &str) -> JoinedMembership {
    let mut member = member(member_id, &format!("@{member_id}:example.org"));
    member.transports = vec![RtcTransport::Unsupported(
        matrix_rtc_core::UnsupportedTransport {
            transport_type: "p2p".to_owned(),
            extra_fields: Default::default(),
        },
    )];
    member
}

fn tile(fx: &Fixture, member_id: &str) -> CallTile {
    fx.engine
        .tiles()
        .detail
        .into_iter()
        .find(|tile| tile.member_id == member_id && tile.kind == TileKind::Person)
        .expect("a tile")
}

async fn with_bob_on_a_peer_focus(fx: &Fixture) -> UnboundedSender<ConnectionEvent> {
    adopt(fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member_on("bob", "@bob:example.org", PEER_FOCUS),
            unsupported("carol"),
        ])
        .unwrap();
    rostered(fx, &["own", "bob", "carol"]).await;
    wait_until(|| peer_sender(fx, PEER_FOCUS).is_some()).await;
    peer_sender(fx, PEER_FOCUS).unwrap()
}

/// R28: each tile carries its member's connection; `degraded` stays.
#[tokio::test]
async fn each_members_tile_carries_its_connection_state() {
    let fx = fixture();
    let peer = with_bob_on_a_peer_focus(&fx).await;
    wait_until(|| record(&fx).members_unreachable == ["carol"]).await;
    assert_eq!(tile(&fx, "bob").connection, ConnectionState::Connected);
    assert_eq!(tile(&fx, "carol").connection, ConnectionState::Unreachable);

    peer.send(ConnectionEvent::Reconnecting).unwrap();
    wait_until(|| record(&fx).members_reconnecting == ["bob"]).await;
    assert_eq!(tile(&fx, "bob").connection, ConnectionState::Reconnecting);
    assert_eq!(
        participant(&fx, "bob").connection,
        ConnectionState::Reconnecting
    );
    assert_eq!(
        fx.engine.local_state().unwrap().tile.connection,
        ConnectionState::Connected
    );
    assert_eq!(degraded(&fx), Some(true));

    peer.send(ConnectionEvent::Reconnected).unwrap();
    wait_until(|| record(&fx).members_reconnecting.is_empty()).await;
    assert_eq!(tile(&fx, "bob").connection, ConnectionState::Connected);
    assert_eq!(degraded(&fx), Some(false));
}

/// R23: the own tile and the record both carry our own SFU's state.
#[tokio::test]
async fn the_own_tile_reports_our_connection_state() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    wait_until(|| record(&fx).own_media == ConnectionState::Connected).await;

    own.send(ConnectionEvent::Reconnecting).unwrap();
    wait_until(|| record(&fx).own_media == ConnectionState::Reconnecting).await;
    assert_eq!(
        fx.engine.local_state().unwrap().tile.connection,
        ConnectionState::Reconnecting
    );
    own.send(ConnectionEvent::Reconnected).unwrap();
    wait_until(|| record(&fx).own_media == ConnectionState::Connected).await;
    assert_eq!(
        fx.engine.local_state().unwrap().tile.connection,
        ConnectionState::Connected
    );
}

/// R23, C5: `own_media` is in the record from its first value, before
/// our own tile exists.
#[tokio::test]
async fn own_media_is_in_the_first_record_before_our_membership_lands() {
    let fx = fixture();
    assert_eq!(
        record(&fx).own_media,
        ConnectionState::Connecting,
        "not adopted"
    );
    let own = adopt(&fx);
    wait_until(|| record(&fx).own_media == ConnectionState::Connected).await;
    own.send(ConnectionEvent::Reconnecting).unwrap();
    wait_until(|| record(&fx).own_media == ConnectionState::Reconnecting).await;
    assert!(fx.engine.local_state().is_none());
}

/// R33: an undecryptable member is flagged; `has_video` and the order
/// do not move.
#[tokio::test(start_paused = true)]
async fn an_undecryptable_member_is_flagged_and_has_video_is_untouched() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
            member("carol", "@carol:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob", "carol"]).await;
    own.send(ConnectionEvent::TrackAdded {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
        track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
    })
    .unwrap();
    wait_until(|| tile(&fx, "bob").has_video).await;
    let order = order_ids(&fx);

    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::MissingKey,
    })
    .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt == ["bob"]).await;
    assert_eq!(
        tile(&fx, "bob").unable_to_decrypt,
        Some(UnableToDecrypt::MissingKey)
    );
    assert!(tile(&fx, "bob").has_video);
    assert_eq!(order_ids(&fx), order);

    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::Ok,
    })
    .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt.is_empty()).await;
    assert_eq!(tile(&fx, "bob").unable_to_decrypt, None);
}

/// C6: frames failing for less than `KEY_GRACE` without a break, as
/// around a key rotation, never show the member undecryptable; each
/// spell counts from its own start.
#[tokio::test(start_paused = true)]
async fn a_key_rotation_blip_is_not_shown_undecryptable() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    own.send(ConnectionEvent::TrackAdded {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
        track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
    })
    .unwrap();
    let state = |state| {
        own.send(ConnectionEvent::EncryptionStateChanged {
            identity: "id-bob".to_owned(),
            state,
        })
        .unwrap();
    };

    state(FrameEncryptionState::MissingKey);
    tokio::time::sleep(KEY_GRACE - Duration::from_millis(500)).await;
    state(FrameEncryptionState::Ok);
    state(FrameEncryptionState::MissingKey);
    tokio::time::sleep(KEY_GRACE - Duration::from_millis(500)).await;
    assert_eq!(
        tile(&fx, "bob").unable_to_decrypt,
        None,
        "a new spell, not yet past"
    );
    assert!(record(&fx).unable_to_decrypt.is_empty());

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        tile(&fx, "bob").unable_to_decrypt,
        Some(UnableToDecrypt::MissingKey)
    );
    assert_eq!(record(&fx).unable_to_decrypt, ["bob"]);
}

/// C6: a host can set the key grace.
#[tokio::test(start_paused = true)]
async fn the_key_grace_is_configurable() {
    let fx = fixture_with(StabilityConfig {
        key_grace: Duration::from_secs(10),
        ..StabilityConfig::default()
    });
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    own.send(ConnectionEvent::TrackAdded {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
        track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
    })
    .unwrap();
    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::MissingKey,
    })
    .unwrap();
    tokio::time::sleep(Duration::from_secs(9)).await;
    assert_eq!(tile(&fx, "bob").unable_to_decrypt, None);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        tile(&fx, "bob").unable_to_decrypt,
        Some(UnableToDecrypt::MissingKey)
    );
}

/// R33: a key that does not decrypt is told apart from a missing one.
#[tokio::test(start_paused = true)]
async fn a_bad_key_is_told_apart_from_a_missing_one() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    own.send(ConnectionEvent::TrackAdded {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
        track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
    })
    .unwrap();
    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::DecryptionFailed,
    })
    .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt == ["bob"]).await;
    assert_eq!(
        tile(&fx, "bob").unable_to_decrypt,
        Some(UnableToDecrypt::BadKey)
    );
}

/// C6: a member who publishes nothing has nothing to fail to decrypt.
/// Their tracks gone, as when a client dies without leaving, the key
/// state it left behind no longer shows on their tile.
#[tokio::test(start_paused = true)]
async fn a_member_without_media_is_never_shown_undecryptable() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    own.send(ConnectionEvent::TrackAdded {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
        track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
    })
    .unwrap();
    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::MissingKey,
    })
    .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt == ["bob"]).await;

    own.send(ConnectionEvent::TrackRemoved {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
    })
    .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt.is_empty()).await;
    assert_eq!(tile(&fx, "bob").unable_to_decrypt, None);
}

/// C6: a track declared unencrypted is never added, and its member
/// reads `NotEncrypted` at once, whatever their frame cryptor says,
/// until they leave.
#[tokio::test(start_paused = true)]
async fn a_track_sent_in_clear_is_refused_and_flagged_at_once() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    own.send(ConnectionEvent::TrackNotEncrypted {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
    })
    .unwrap();
    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::Ok,
    })
    .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt == ["bob"]).await;
    settle(&fx.engine).await;
    assert_eq!(
        tile(&fx, "bob").unable_to_decrypt,
        Some(UnableToDecrypt::NotEncrypted)
    );
    assert!(!tile(&fx, "bob").has_video, "never added");
    assert_eq!(record(&fx).unable_to_decrypt, ["bob"]);

    fx.memberships
        .send(vec![member("own", "@alice:example.org")])
        .unwrap();
    wait_until(|| record(&fx).unable_to_decrypt.is_empty()).await;
}

/// R33: nothing of ours is decrypted, so our own tile always is.
#[tokio::test]
async fn the_own_tile_is_always_decryptable() {
    let mut fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    own.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-own".to_owned(),
        state: FrameEncryptionState::MissingKey,
    })
    .unwrap();
    let _ = next_event(&mut fx.events).await; // FrameEncryptionState, logged
    settle(&fx.engine).await;
    assert_eq!(
        fx.engine.local_state().unwrap().tile.unable_to_decrypt,
        None
    );
    assert!(record(&fx).unable_to_decrypt.is_empty());
}

async fn published(fx: &Fixture, options: PublishOptions) {
    fx.engine.publish(options).await.expect("publish");
    settle(&fx.engine).await;
}

fn mutes(fx: &Fixture) -> Vec<(MediaStreamKind, bool)> {
    fx.state.local_mutes.lock().unwrap().clone()
}

/// R17: a lapse pauses publishing at the transport; the user's mute is
/// kept apart and holds when the lapse clears.
#[tokio::test]
async fn a_lapsed_membership_pauses_publishing_and_keeps_the_users_mute() {
    let fx = fixture();
    in_call(&fx).await;
    adopt(&fx);
    published(&fx, PublishOptions::microphone()).await;
    published(
        &fx,
        PublishOptions::camera(VideoSourceConfig {
            width: 640,
            height: 480,
        }),
    )
    .await;

    fx.lapsed.send(true).unwrap();
    wait_until(|| record(&fx).own_membership_lapsed).await;
    let mut paused = mutes(&fx);
    paused.sort();
    assert_eq!(
        paused,
        [
            (MediaStreamKind::Microphone, true),
            (MediaStreamKind::Camera, true)
        ]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
    );

    // The user mutes the microphone during the lapse.
    fx.engine
        .set_local_muted(MediaStreamKind::Microphone, true)
        .await
        .expect("mute");
    fx.state.local_mutes.lock().unwrap().clear();

    fx.lapsed.send(false).unwrap();
    wait_until(|| !record(&fx).own_membership_lapsed).await;
    assert_eq!(
        mutes(&fx),
        [(MediaStreamKind::Camera, false)],
        "only what the user had not muted resumes"
    );
    fx.engine
        .set_local_muted(MediaStreamKind::Microphone, false)
        .await
        .expect("unmute");
    assert_eq!(
        mutes(&fx).last(),
        Some(&(MediaStreamKind::Microphone, false))
    );
}

/// R17, C7: the pause never moves the own tile or the share flag.
#[tokio::test]
async fn the_pause_never_moves_the_own_tile_or_the_share_flag() {
    let fx = fixture();
    in_call(&fx).await;
    adopt(&fx);
    published(
        &fx,
        PublishOptions::camera(VideoSourceConfig {
            width: 640,
            height: 480,
        }),
    )
    .await;
    published(
        &fx,
        PublishOptions::screen_share(VideoSourceConfig {
            width: 1920,
            height: 1080,
        }),
    )
    .await;
    let before = fx.engine.local_state().unwrap();
    assert!(before.tile.has_video && before.is_screen_sharing);

    fx.lapsed.send(true).unwrap();
    wait_until(|| mutes(&fx).len() == 2).await;
    settle(&fx.engine).await;
    assert_eq!(fx.engine.local_state().unwrap(), before);
}

/// R17: a snapshot without us after we arrived is the lapse observed.
#[tokio::test]
async fn a_snapshot_without_us_is_a_lapse_observed() {
    let fx = fixture();
    in_call(&fx).await;
    fx.memberships
        .send(vec![member("bob", "@bob:example.org")])
        .unwrap();
    wait_until(|| record(&fx).own_membership_lapsed).await;
    in_call(&fx).await;
    wait_until(|| !record(&fx).own_membership_lapsed).await;
}

/// R38: each cause in its own field; clearing one clears only it.
#[tokio::test(start_paused = true)]
async fn interruptions_list_every_cause_separately() {
    let fx = fixture();
    let peer = with_bob_on_a_peer_focus(&fx).await;
    let own = wait_sender(&fx, OWN_FOCUS);
    peer.send(ConnectionEvent::TrackAdded {
        identity: "id-bob".to_owned(),
        kind: MediaStreamKind::Camera,
        track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
    })
    .unwrap();
    peer.send(ConnectionEvent::Reconnecting).unwrap();
    own.send(ConnectionEvent::RemoteJoined {
        identity: "id-stranger".to_owned(),
    })
    .unwrap();
    peer.send(ConnectionEvent::EncryptionStateChanged {
        identity: "id-bob".to_owned(),
        state: FrameEncryptionState::DecryptionFailed,
    })
    .unwrap();
    fx.signalling
        .send(SignallingHealth::Unreachable { since_ms: 5 })
        .unwrap();
    fx.lapsed.send(true).unwrap();

    let all = Interruptions {
        signalling: SignallingHealth::Unreachable { since_ms: 5 },
        own_membership_lapsed: true,
        own_media: ConnectionState::Connected,
        members_reconnecting: vec!["bob".to_owned()],
        members_unreachable: vec!["carol".to_owned()],
        unable_to_decrypt: vec!["bob".to_owned()],
        unmappable: vec!["id-stranger".to_owned()],
    };
    wait_until(|| record(&fx) == all).await;

    fx.signalling.send(SignallingHealth::Reachable).unwrap();
    wait_until(|| record(&fx).signalling == SignallingHealth::Reachable).await;
    // Spec 038 R25: with signalling healthy, a participant with no
    // membership is no interruption; it is listed apart once its
    // grace has run.
    assert_eq!(
        record(&fx),
        Interruptions {
            signalling: SignallingHealth::Reachable,
            unmappable: Vec::new(),
            ..all
        }
    );
}

/// R38: a reader woken by the record finds the tiles already agreeing.
#[tokio::test]
async fn the_record_follows_the_roster_within_one_change() {
    let fx = fixture();
    let peer = with_bob_on_a_peer_focus(&fx).await;
    let mut records = fx.engine.subscribe_interruptions();
    records.borrow_and_update();
    peer.send(ConnectionEvent::Reconnecting).unwrap();
    loop {
        records.changed().await.unwrap();
        if records.borrow_and_update().members_reconnecting == ["bob"] {
            break;
        }
    }
    assert_eq!(tile(&fx, "bob").connection, ConnectionState::Reconnecting);
}

/// Spec 038 R25: with signalling healthy, an identity on an SFU with
/// no membership is listed as unverified once it has been so for
/// the grace, apart from the interruptions, until it maps or leaves.
#[tokio::test(start_paused = true)]
async fn an_unmapped_participant_is_unverified_after_the_grace_until_it_maps_or_leaves() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    for identity in ["id-dave", "id-erin"] {
        own.send(ConnectionEvent::RemoteJoined {
            identity: identity.to_owned(),
        })
        .unwrap();
    }
    tokio::time::sleep(UNVERIFIED_GRACE - Duration::from_secs(1)).await;
    assert!(
        fx.engine.unverified_participants().is_empty(),
        "inside the grace"
    );
    assert!(
        record(&fx).unmappable.is_empty(),
        "never an interruption here"
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    wait_until(|| fx.engine.unverified_participants() == ["id-dave", "id-erin"]).await;
    assert!(
        record(&fx).is_empty(),
        "a healthy call shows no interruption"
    );

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("dave", "@dave:example.org"),
        ])
        .unwrap();
    wait_until(|| fx.engine.unverified_participants() == ["id-erin"]).await;
    own.send(ConnectionEvent::RemoteLeft {
        identity: "id-erin".to_owned(),
    })
    .unwrap();
    wait_until(|| fx.engine.unverified_participants().is_empty()).await;
}

/// 034 R16, as 038 R25 narrows it: while signalling is unhealthy, an
/// unmapped participant is an interruption cause at once, and nobody
/// is listed unverified.
#[tokio::test(start_paused = true)]
async fn with_signalling_unhealthy_an_unmapped_participant_is_an_interruption() {
    let fx = fixture();
    in_call(&fx).await;
    let own = adopt(&fx);
    fx.signalling
        .send(SignallingHealth::Unreachable { since_ms: 5 })
        .unwrap();
    own.send(ConnectionEvent::RemoteJoined {
        identity: "id-dave".to_owned(),
    })
    .unwrap();
    wait_until(|| record(&fx).unmappable == ["id-dave"]).await;
    tokio::time::sleep(UNVERIFIED_GRACE * 2).await;
    assert!(fx.engine.unverified_participants().is_empty());
    assert_eq!(record(&fx).unmappable, ["id-dave"]);
}

/// R31: a peer's focus down for an hour never ends the call.
#[tokio::test(start_paused = true)]
async fn a_peers_focus_down_for_an_hour_never_ends_the_call() {
    let fx = fixture();
    let peer = with_bob_on_a_peer_focus(&fx).await;
    fx.state.fail_attempts.store(u32::MAX, Ordering::SeqCst);
    peer.send(ConnectionEvent::Closed {
        message: "gone".to_owned(),
        reason: matrix_rtc_transport::CloseReason::Other,
    })
    .unwrap();
    tokio::time::sleep(Duration::from_secs(3_600)).await;
    assert_eq!(
        degraded(&fx),
        Some(true),
        "connected, degraded, never ended"
    );
    assert_eq!(record(&fx).members_reconnecting, ["bob"]);
}

/// 067 R19: a connection we do not publish on, closed by the SFU
/// because another one joined under its identity, is not
/// reconnected: its member reads unreachable, never reconnecting,
/// and the call goes on.
#[tokio::test(start_paused = true)]
async fn a_member_on_an_evicted_connection_is_unreachable_and_the_call_goes_on() {
    let fx = fixture();
    let peer = with_bob_on_a_peer_focus(&fx).await;
    peer.send(ConnectionEvent::Closed {
        message: "duplicate identity".to_owned(),
        reason: matrix_rtc_transport::CloseReason::DuplicateIdentity,
    })
    .unwrap();
    wait_until(|| record(&fx).members_unreachable == ["bob", "carol"]).await;
    assert_eq!(tile(&fx, "bob").connection, ConnectionState::Unreachable);
    assert!(record(&fx).members_reconnecting.is_empty());

    tokio::time::sleep(Duration::from_secs(3_600)).await;
    assert_eq!(connect_count(&fx, PEER_FOCUS), 1, "never retried");
    assert_eq!(record(&fx).members_unreachable, ["bob", "carol"]);
    assert_eq!(degraded(&fx), Some(false), "connected, never ended");
    assert_eq!(record(&fx).own_media, ConnectionState::Connected);
}

/// 067 R9, R14: our own focus's token is for the connection a peer's
/// focus already has up. That one is closed first, ours connects
/// after, the member is carried by ours, and the join does not fail.
#[tokio::test(start_paused = true)]
async fn our_own_focus_replaces_a_peer_connection_to_the_same_sfu_room() {
    let fx = fixture();
    fx.state.own_connects.store(true, Ordering::SeqCst);
    fx.state.resolved.lock().unwrap().insert(
        PEER_FOCUS.to_owned(),
        matrix_rtc_transport::ResolvedConnection {
            sfu: OWN_FOCUS.to_owned(),
            room: "room".to_owned(),
            identity: "me".to_owned(),
        },
    );
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member_on("bob", "@bob:example.org", PEER_FOCUS),
        ])
        .unwrap();
    rostered(&fx, &["own", "bob"]).await;
    wait_until(|| peer_sender(&fx, PEER_FOCUS).is_some()).await;

    let (connection, _events) = fake_connection(&fx.state, OWN_FOCUS);
    fx.state.senders.lock().unwrap().remove(OWN_FOCUS);
    fx.engine.connect_own(connection);
    wait_until(|| record(&fx).own_media == ConnectionState::Connected).await;

    assert_eq!(
        *fx.state.order.lock().unwrap(),
        [
            format!("close {PEER_FOCUS}"),
            format!("connect own {OWN_FOCUS}"),
        ],
        "the peer's connection closed before ours connected"
    );
    assert_eq!(connect_count(&fx, PEER_FOCUS), 1);
    wait_until(|| tile(&fx, "bob").connection == ConnectionState::Connected).await;

    // Bob's media arrives over ours now.
    wait_sender(&fx, OWN_FOCUS)
        .send(ConnectionEvent::TrackAdded {
            identity: "id-bob".to_owned(),
            kind: MediaStreamKind::Camera,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Camera)),
        })
        .unwrap();
    wait_until(|| {
        participant(&fx, "bob")
            .streams
            .iter()
            .any(|stream| stream.kind == MediaStreamKind::Camera)
    })
    .await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(connect_count(&fx, PEER_FOCUS), 1, "not connected again");
    assert_eq!(record(&fx).own_media, ConnectionState::Connected);
}

/// R24, C10: our own focus is taken before it is up; a publication
/// made meanwhile goes through its handle rather than failing, and
/// our media reads connecting until it is first up.
#[tokio::test]
async fn publishing_before_our_own_focus_is_up_goes_through_its_handle() {
    let fx = fixture();
    let (connection, _events) = fake_connection(&fx.state, OWN_FOCUS);
    fx.engine.connect_own(connection);
    fx.engine
        .publish(PublishOptions::microphone())
        .await
        .expect("the handle takes it");
    assert_eq!(fx.state.published.lock().unwrap().len(), 1);
    assert_eq!(record(&fx).own_media, ConnectionState::Connecting);
}

/// R12: signalling unreachable for five minutes never touches our own
/// connection.
#[tokio::test(start_paused = true)]
async fn signalling_loss_does_not_touch_the_own_connection() {
    let fx = fixture();
    in_call(&fx).await;
    adopt(&fx);
    fx.signalling
        .send(SignallingHealth::Unreachable { since_ms: 1 })
        .unwrap();
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert!(!closed(&fx, OWN_FOCUS));
    assert_eq!(connect_count(&fx, OWN_FOCUS), 0);
    assert_eq!(degraded(&fx), Some(false));
    assert_eq!(record(&fx).own_media, ConnectionState::Connected);
}
