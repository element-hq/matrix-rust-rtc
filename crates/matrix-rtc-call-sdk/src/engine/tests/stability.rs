// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! Stability (spec 002 R10, R11): what may move a tile, and when. All on a
//! paused clock.

use super::*;

fn speaking(fx: &Fixture, member_id: &str) -> bool {
    fx.engine
        .tiles()
        .detail
        .iter()
        .any(|t| t.member_id == member_id && t.speaking)
}

fn mic_muted(fx: &Fixture, member_id: &str) -> bool {
    fx.engine
        .tiles()
        .detail
        .iter()
        .find(|t| t.member_id == member_id)
        .is_some_and(|t| t.microphone_muted)
}

/// Own + a, b, c on the roster and published, in that order.
async fn with_abc(fx: &Fixture) {
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("a", "@a:example.org"),
            member("b", "@b:example.org"),
            member("c", "@c:example.org"),
        ])
        .unwrap();
    wait_until(|| order_ids(fx) == ["a", "b", "c"]).await;
}

/// Records every order consumers are given from now on.
fn observe_orders(fx: &Fixture) -> Arc<Mutex<Vec<Vec<String>>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut rx = fx.engine.subscribe_tiles();
    rx.borrow_and_update();
    let sink = seen.clone();
    tokio::spawn(async move {
        while rx.changed().await.is_ok() {
            let ids: Vec<String> = rx
                .borrow()
                .order
                .iter()
                .map(|r| r.id.member_id.clone())
                .collect();
            sink.lock().unwrap().push(ids);
        }
    });
    seen
}

/// Own + a, b, c published, with the own connection adopted so transport
/// speaker events reach the engine.
async fn with_abc_connected(fx: &Fixture) -> UnboundedSender<ConnectionEvent> {
    with_abc(fx).await;
    adopt(fx)
}

// The flag is raw (R11) and only the rank is damped (R10). A promotion
// lands after `promote` plus the coalesce window, since it is a reorder.

#[tokio::test(start_paused = true)]
async fn r10_speaking_is_reported_at_once_and_ranked_only_after_sustained_voice() {
    let fx = fixture();
    let connection = with_abc_connected(&fx).await;
    connection.send(speakers(&["c"])).unwrap();
    after(50).await;
    assert!(speaking(&fx, "c"), "the flag is not damped");
    assert_eq!(order_ids(&fx), ["a", "b", "c"], "the rank is");
    after(1400).await;
    assert_eq!(
        order_ids(&fx),
        ["a", "b", "c"],
        "1.5 s of voice is required"
    );
    after(400).await;
    assert_eq!(order_ids(&fx), ["c", "a", "b"]);
}

#[tokio::test(start_paused = true)]
async fn r10_a_speaker_stops_at_once_and_keeps_their_rank_through_the_cooldown() {
    let fx = fixture();
    let connection = with_abc_connected(&fx).await;
    connection.send(speakers(&["c"])).unwrap();
    after(2000).await;
    assert_eq!(order_ids(&fx), ["c", "a", "b"]);
    connection.send(speakers(&[])).unwrap();
    after(50).await;
    assert!(!speaking(&fx, "c"), "the flag is not damped");
    assert_eq!(order_ids(&fx), ["c", "a", "b"], "the rank is");
    after(1400).await;
    assert_eq!(
        order_ids(&fx),
        ["c", "a", "b"],
        "still ranked inside the cooldown"
    );
    after(400).await;
    assert_eq!(
        order_ids(&fx),
        ["c", "a", "b"],
        "demoted, but ahead of the members who never spoke"
    );
}

#[tokio::test(start_paused = true)]
async fn r8_the_most_recent_former_speaker_ranks_first_after_demotion() {
    let fx = fixture();
    let connection = with_abc_connected(&fx).await;
    connection.send(speakers(&["b"])).unwrap();
    after(2000).await;
    connection.send(speakers(&[])).unwrap();
    after(2000).await;
    assert_eq!(order_ids(&fx), ["b", "a", "c"]);
    connection.send(speakers(&["c"])).unwrap();
    after(2000).await;
    connection.send(speakers(&[])).unwrap();
    after(2000).await;
    assert_eq!(order_ids(&fx), ["c", "b", "a"]);
}

#[tokio::test(start_paused = true)]
async fn r10_a_burst_shorter_than_the_promotion_never_moves_the_tile() {
    let fx = fixture();
    let connection = with_abc_connected(&fx).await;
    let seen = observe_orders(&fx);
    connection.send(speakers(&["c"])).unwrap();
    after(500).await;
    assert!(speaking(&fx, "c"));
    connection.send(speakers(&[])).unwrap();
    after(2500).await;
    assert!(!speaking(&fx, "c"));
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .all(|order| order.first().map(String::as_str) == Some("a")),
        "the promotion timer went stale when the voice stopped"
    );
}

#[tokio::test(start_paused = true)]
async fn r10_the_thresholds_are_configurable() {
    let fx = fixture_with(StabilityConfig {
        promote: Duration::from_millis(500),
        ..StabilityConfig::default()
    });
    let connection = with_abc_connected(&fx).await;
    connection.send(speakers(&["c"])).unwrap();
    after(400).await;
    assert_eq!(order_ids(&fx), ["a", "b", "c"]);
    after(500).await;
    assert_eq!(order_ids(&fx), ["c", "a", "b"]);
}

#[tokio::test(start_paused = true)]
async fn r11_the_first_order_is_not_coalesced() {
    let fx = fixture();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    after(50).await;
    assert_eq!(
        order_ids(&fx),
        ["bob"],
        "populating an empty order is not a reorder"
    );
}

#[tokio::test(start_paused = true)]
async fn r11_rank_changes_inside_the_window_land_as_one_reorder() {
    let fx = fixture();
    with_abc(&fx).await;
    let seen = observe_orders(&fx);

    // Two rank changes 100 ms apart: c raises a hand, then b.
    fx.raised_hands.send(vec![hand("c", 1)]).unwrap();
    after(100).await;
    fx.raised_hands
        .send(vec![hand("c", 1), hand("b", 2)])
        .unwrap();
    after(400).await;

    let mut orders = seen.lock().unwrap().clone();
    orders.dedup();
    assert_eq!(
        orders,
        vec![vec!["a", "b", "c"], vec!["c", "b", "a"]],
        "the old order held with fresh state, then one reorder — never [c, a, b] in between"
    );
}

#[tokio::test(start_paused = true)]
async fn join_order_is_the_first_event_seen_and_a_refresh_does_not_move_it() {
    let fx = fixture();
    let at = |id: &str, ts: u64| JoinedMembership {
        origin_server_ts: Some(ts),
        ..member(id, &format!("@{id}:example.org"))
    };
    // member_id order would be [a, b]; join order is [b, a].
    fx.memberships
        .send(vec![at("a", 2000), at("b", 1000)])
        .unwrap();
    wait_until(|| order_ids(&fx) == ["b", "a"]).await;

    // b's sticky refresh carries a later timestamp.
    fx.memberships
        .send(vec![at("a", 2000), at("b", 3000)])
        .unwrap();
    after(400).await;
    assert_eq!(order_ids(&fx), ["b", "a"]);
}

#[tokio::test(start_paused = true)]
async fn under_the_ranking_threshold_a_hand_does_not_reorder_until_it_drops() {
    let fx = fixture();
    fx.engine.set_ranking_threshold(3);
    with_abc(&fx).await;
    let seen = observe_orders(&fx);

    fx.raised_hands.send(vec![hand("c", 1)]).unwrap();
    after(400).await;
    // Spotlight: one tile shown, so the three are ranked again.
    fx.engine.set_ranking_threshold(1);
    after(400).await;

    let mut orders = seen.lock().unwrap().clone();
    orders.dedup();
    assert_eq!(orders, vec![vec!["a", "b", "c"], vec!["c", "a", "b"]]);
}

#[tokio::test(start_paused = true)]
async fn r11_state_is_never_delayed_by_the_coalesce_window() {
    let fx = fixture();
    with_abc(&fx).await;
    let connection = adopt(&fx);
    connection
        .send(ConnectionEvent::TrackAdded {
            identity: "id-b".to_owned(),
            kind: MediaStreamKind::Microphone,
            track: Arc::new(FakeTrack::new(MediaStreamKind::Microphone)),
        })
        .unwrap();
    wait_until(|| !mic_muted(&fx, "b")).await;

    // c raises a hand: the order will change, so a window opens.
    fx.raised_hands.send(vec![hand("c", 1)]).unwrap();
    after(100).await;
    // b mutes inside it.
    connection
        .send(ConnectionEvent::TrackMuted {
            identity: "id-b".to_owned(),
            kind: MediaStreamKind::Microphone,
        })
        .unwrap();
    after(50).await;
    assert_eq!(
        order_ids(&fx),
        ["a", "b", "c"],
        "the order waits for the window"
    );
    assert!(mic_muted(&fx, "b"), "the mute does not");

    after(200).await;
    assert_eq!(order_ids(&fx), ["c", "a", "b"]);
}

#[tokio::test(start_paused = true)]
async fn r11_a_member_leaving_inside_the_window_leaves_the_order_at_once() {
    let fx = fixture();
    with_abc(&fx).await;
    fx.raised_hands.send(vec![hand("c", 1)]).unwrap();
    after(100).await;
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("a", "@a:example.org"),
            member("c", "@c:example.org"),
        ])
        .unwrap();
    after(50).await;
    assert_eq!(
        order_ids(&fx),
        ["a", "c"],
        "b is gone now; c has not moved yet"
    );
    after(200).await;
    assert_eq!(order_ids(&fx), ["c", "a"]);
}
