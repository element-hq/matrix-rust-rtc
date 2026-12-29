// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! Tiles (spec 002): a projection of the roster, and the window that bounds
//! their records.

use super::*;

/// Tiles are a projection of the roster: they appear and disappear with
/// memberships, through the same publish.
#[tokio::test]
async fn tiles_ride_on_the_roster() {
    let fx = fixture();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    wait_until(|| order_ids(&fx) == ["bob"]).await;

    fx.memberships
        .send(vec![member("own", "@alice:example.org")])
        .unwrap();
    wait_until(|| order_ids(&fx).is_empty()).await;
}

/// R7, C3: our own tile is published beside the list, never in it, and is
/// never a hero. `None` until our membership is on the roster.
#[tokio::test]
async fn own_tile_is_beside_the_list_not_in_it() {
    let fx = fixture();
    assert!(fx.engine.local_state().is_none());

    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("bob", "@bob:example.org"),
        ])
        .unwrap();
    wait_until(|| fx.engine.local_state().is_some()).await;

    let local = fx.engine.local_state().unwrap();
    assert_eq!(local.tile.member_id, "own");
    assert!(!local.tile.hero);
    assert!(!local.is_screen_sharing);
    assert!(order_ids(&fx).iter().all(|id| id != "own"));
}

/// C12: the window bounds the full records, never the order. The default
/// is everything; an explicitly named tile appears at its rank position.
#[tokio::test]
async fn detail_window_bounds_the_records_not_the_order() {
    let fx = fixture();
    fx.memberships
        .send(vec![
            member("own", "@alice:example.org"),
            member("a", "@a:example.org"),
            member("b", "@b:example.org"),
            member("c", "@c:example.org"),
            member("d", "@d:example.org"),
        ])
        .unwrap();
    wait_until(|| fx.engine.tiles().order.len() == 4).await;
    assert_eq!(
        fx.engine.tiles().detail.len(),
        4,
        "default window is everything"
    );

    let last = fx.engine.tiles().order[3].id.clone();
    fx.engine.set_detail_window(0, 2, [last.clone()]);
    wait_until(|| fx.engine.tiles().detail.len() == 3).await;

    let roster = fx.engine.tiles();
    assert_eq!(roster.order.len(), 4, "order is never truncated");
    let detail: Vec<TileId> = roster.detail.iter().map(|t| t.id()).collect();
    assert_eq!(
        detail,
        vec![roster.order[0].id.clone(), roster.order[1].id.clone(), last],
        "range first, then the named tile at its own rank position"
    );
}

/// R14, C8: the screen-sharing flag follows the publication — up **and
/// unmuted** — not our intent, so it goes false however the share ends.
#[tokio::test]
async fn screen_sharing_follows_the_publication_up_and_unmuted() {
    let fx = fixture();
    fx.memberships
        .send(vec![member("own", "@own:example.org")])
        .unwrap();
    wait_until(|| fx.engine.local_state().is_some()).await;
    let _connection = adopt(&fx);
    let sharing = || fx.engine.local_state().unwrap().is_screen_sharing;
    assert!(!sharing());

    fx.engine
        .publish(PublishOptions::screen_share(VideoSourceConfig {
            width: 1920,
            height: 1080,
        }))
        .await
        .expect("publish should succeed");
    wait_until(sharing).await;

    // Muted is "not sharing": one consumer publishes muted and unmutes
    // only once capture is live, and the flag must not lead the picture.
    fx.engine
        .set_local_muted(MediaStreamKind::ScreenShare, true)
        .await
        .expect("mute should succeed");
    wait_until(|| !sharing()).await;
    fx.engine
        .set_local_muted(MediaStreamKind::ScreenShare, false)
        .await
        .expect("unmute should succeed");
    wait_until(sharing).await;

    fx.engine
        .unpublish(MediaStreamKind::ScreenShare)
        .await
        .expect("unpublish should succeed");
    wait_until(|| !sharing()).await;
}
