/*
Copyright 2026 Element Creations Ltd.

SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
Please see LICENSE in the repository root for full details.
*/

// The media roster end-to-end, without livekit: a fake transport delegate
// stands in for livekit-js, so what is under test is everything Rust owns —
// join, membership reconciliation, the multi-focus connection pool, the
// MSC4195 identities on roster entries, and stream state fed through the
// connection-event sink.

import { describe, it, expect } from 'vitest';
import { existsSync } from 'node:fs';
import { mockBackendHost, openSlotEvent, memberEventIn } from './mock-backend-host.mjs';

const nodeBindingUrl = new URL('../pkg/node/matrix_rtc_wasm.js', import.meta.url);

const ROOM_ID = '!call:example.org';
const APPLICATION_SLOT_ID = 'call';
const SLOT_ID = `m.call#${APPLICATION_SLOT_ID}`;
const USER_ID = '@me:example.org';
const DEVICE_ID = 'MYDEVICE';
const OWN_FOCUS = 'wss://sfu.example.org';
const PEER_FOCUS = 'wss://sfu.othersite.org';

// Stands in for the livekit-js half: resolves token fetches with a canned SFU
// token, records connects and hands their sinks back to the test, and counts
// closes and local key-index switches.
function fakeDelegate() {
  const log = {
    tokenRequests: [],
    connects: [],
    sinks: [],
    keysSet: [],
    localKeyIndexes: [],
    events: [],
    rosters: [],
    tileRosters: [],
    localStates: [],
    constraints: [],
    receiveVideo: [],
    closed: 0,
  };
  const delegate = {
    fetchJson: (url, body) => {
      log.tokenRequests.push({ url, body });
      return Promise.resolve({
        status: 200,
        body: JSON.stringify({ jwt: 'the-jwt', url: 'wss://sfu.example.org' }),
      });
    },
    connect: (request, sink) => {
      log.connects.push(request);
      log.sinks.push(sink);
      return Promise.resolve({
        close: () => {
          log.closed += 1;
          return Promise.resolve();
        },
        applyConstraints: (identity, kind, constraints) => {
          log.constraints.push({ connectionKey: request.connectionKey, identity, kind, constraints });
        },
        setReceiveVideo: (receive) => {
          log.receiveVideo.push(receive);
        },
      });
    },
    setKey: (identity, index, key) => {
      log.keysSet.push({ identity, index, length: key.length });
      return Promise.resolve(true);
    },
    setLocalKeyIndex: (index) => {
      log.localKeyIndexes.push(index);
    },
    onEvent: (event) => {
      log.events.push(event);
    },
    onParticipants: (roster) => {
      log.rosters.push(roster);
    },
    onRoster: (roster) => {
      log.tileRosters.push(roster);
    },
    onLocalState: (state) => {
      log.localStates.push(state);
    },
  };
  return { delegate, log };
}

// The engine's actor runs on the microtask queue; poll until it has caught up.
async function waitFor(probe, description, attempts = 100) {
  for (let i = 0; i < attempts; i++) {
    const value = probe();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${description}`);
}

// The pool's key for an SFU reached through the homeserver's `get_token`.
const csApiKey = (url, serverName) => JSON.stringify({ flow: 'cs_api', url, server_name: serverName });

describe('web media roster over a fake transport delegate', () => {
  it('reconciles memberships, foci, and sink events into the roster', async () => {
    if (!existsSync(nodeBindingUrl)) {
      console.warn('pkg/node not built; run `npm run build:node` first');
      return;
    }
    const bindings = await import(nodeBindingUrl);
    const host = mockBackendHost({
      userId: USER_ID,
      deviceId: DEVICE_ID,
      slots: [openSlotEvent(SLOT_ID)],
      members: [USER_ID, '@peer:example.org', '@far:othersite.org'],
    });
    const client = new bindings.WasmRtcClient(host);
    const room = await client.room(ROOM_ID, undefined);

    // Join, then deliver the sticky state as a server would echo it:
    // ourselves, plus one peer on our focus and one on a second focus.
    const call = await room.joinCall({
      application_slot_id: APPLICATION_SLOT_ID,
      transport: { kind: 'publish', url: OWN_FOCUS },
    });
    const memberId = call.memberId;
    host._sink(ROOM_ID).onStickyEvents([
      memberEventIn({ sender: USER_ID, deviceId: DEVICE_ID, memberId, slotId: SLOT_ID, focus: OWN_FOCUS }),
      memberEventIn({
        sender: '@peer:example.org',
        deviceId: 'PEERDEVICE',
        memberId: 'peer-member-1',
        slotId: SLOT_ID,
        focus: OWN_FOCUS,
      }),
      memberEventIn({
        sender: '@far:othersite.org',
        deviceId: 'FARDEVICE',
        memberId: 'far-member-1',
        slotId: SLOT_ID,
        focus: PEER_FOCUS,
      }),
    ]);

    const { delegate, log } = fakeDelegate();
    const session = await call.connectMedia({}, delegate);

    // The own focus was connected through the token exchange Rust built and
    // the delegate fetched. (No ordering with the pooled connect below: the
    // engine starts reconciling the moment it exists.)
    // `connectMedia` does not wait for it (034 R24).
    const ownKey = csApiKey(OWN_FOCUS, 'example.org');
    const ownConnect = await waitFor(
      () => log.connects.find((c) => c.connectionKey === ownKey),
      'the own focus connected',
    );
    // Every token comes from the homeserver's `get_token` (spec 038 R20).
    expect(ownConnect).toEqual({
      connectionKey: ownKey,
      sfuUrl: OWN_FOCUS,
      jwt: `jwt-for-${OWN_FOCUS}`,
      // A clear room: no frame encryption (spec 038 R11).
      e2ee: false,
    });
    expect(log.tokenRequests).toEqual([]);

    // The second focus is the engine's to open: one pooled connection for the
    // far member, keyed by its SFU and that SFU's server (R21).
    await waitFor(
      () => log.connects.some((c) => c.connectionKey === csApiKey(PEER_FOCUS, 'othersite.org')),
      'the peer-focus connection',
    );
    expect(log.connects.length).toBe(2);

    // Roster: signalling truth, each entry carrying the MSC4195 identity
    // `hash([sender, member.id])` (spec 038 R22).
    const roster = await waitFor(() => {
      const participants = session.participants();
      return participants.length === 3 ? participants : null;
    }, 'a three-entry roster');
    const me = roster.find((p) => p.member_id === memberId);
    const peer = roster.find((p) => p.member_id === 'peer-member-1');
    expect(me.is_local).toBe(true);
    expect(me.rtc_identity).toBe(session.ownRtcIdentity());
    expect(peer.is_local).toBe(false);
    expect(peer.connection).toBe('connected');
    // `null`, as declared, not left out.
    expect(peer.unable_to_decrypt).toBe(null);
    expect(peer.hand_raised_position).toBe(null);
    expect(peer.rtc_identity).not.toBe('@peer:example.org:PEERDEVICE');
    expect(peer.rtc_identity).toMatch(/^[A-Za-z0-9+/]{43}$/);
    expect(me.rtc_identity).toMatch(/^[A-Za-z0-9+/]{43}$/);

    // Media arriving through the sink attaches to the signalled entry.
    const sink = log.sinks[0];
    sink.trackAdded(peer.rtc_identity, 'camera');
    let updated = await waitFor(() => {
      const participants = session.participants();
      const entry = participants.find((p) => p.member_id === 'peer-member-1');
      return entry.streams.length === 1 ? entry : null;
    }, 'the camera stream on the peer');
    expect(updated.streams[0]).toEqual({ kind: 'camera', muted: false });

    sink.trackMuted(peer.rtc_identity, 'camera', true);
    updated = await waitFor(() => {
      const participants = session.participants();
      const entry = participants.find((p) => p.member_id === 'peer-member-1');
      return entry.streams[0].muted ? entry : null;
    }, 'the muted camera stream');

    // The event callback reports the same transitions, and the roster
    // callback carried the same truth.
    const streamEvents = await waitFor(() => {
      const seen = log.events.filter(
        (event) => event.type === 'stream_started' || event.type === 'stream_muted',
      );
      return seen.length >= 2 ? seen : null;
    }, 'the stream events to reach onEvent');
    expect(streamEvents[0]).toEqual({
      type: 'stream_started',
      member_id: 'peer-member-1',
      kind: 'camera',
    });
    expect(streamEvents[1].type).toBe('stream_muted');
    expect(log.rosters.length).toBeGreaterThan(0);

    // The tile roster: the remote tiles in rank order, full records for all
    // of them until a window is declared, our own tile beside it.
    const tiles = await waitFor(() => {
      const current = session.roster();
      return current.order.length === 2 ? current : null;
    }, 'two remote tiles');
    expect(tiles.order.map((tile) => tile.id.kind)).toEqual(['person', 'person']);
    expect(tiles.order.map((tile) => tile.id.member_id).sort()).toEqual(['far-member-1', 'peer-member-1']);
    expect(tiles.detail.map((tile) => tile.member_id)).toEqual(tiles.order.map((tile) => tile.id.member_id));
    const peerTile = tiles.detail.find((tile) => tile.member_id === 'peer-member-1');
    expect(peerTile).toMatchObject({
      user_id: '@peer:example.org',
      hero: false,
      has_video: false,
      connection: 'connected',
      rtc_identities: peer.rtc_identities,
    });
    expect(peerTile.unable_to_decrypt).toBe(null);
    const local = await waitFor(() => session.localState(), 'our own tile');
    expect(local.tile).toMatchObject({ member_id: memberId, kind: 'person', rtc_identities: [me.rtc_identity] });
    expect(local.is_screen_sharing).toBe(false);
    // Pushed too, first as it was.
    await waitFor(() => log.tileRosters.some((roster) => roster.order.length === 2), 'onRoster');
    await waitFor(() => log.localStates.some((state) => state !== null), 'onLocalState');

    // A window of one: the order stays whole, one record, plus `also`.
    const [first, second] = tiles.order;
    session.setDetailWindow(0, 1);
    await waitFor(() => session.roster().detail.length === 1, 'a one-tile window');
    expect(session.roster().order).toHaveLength(2);
    expect(session.roster().detail[0].member_id).toBe(first.id.member_id);
    session.setDetailWindow(0, 1, [second.id]);
    await waitFor(() => session.roster().detail.length === 2, 'the window plus `also`');
    expect(() => session.setDetailWindow(0, 1, [{ member_id: 'x', kind: 'nonsense' }])).toThrow(/invalid tile ids/);
    session.setRankingThreshold(4);

    // Constraints reach the room handle of the connection serving the
    // member, under its livekit-js identity, resolved.
    session.setConstraints('peer-member-1', 'camera', {
      visible: true,
      detail: { type: 'dimensions', width: 480, height: 360 },
    });
    const applied = await waitFor(() => log.constraints.at(-1), 'the constraints applied');
    expect(applied).toEqual({
      connectionKey: ownKey,
      identity: peer.rtc_identity,
      kind: 'camera',
      constraints: { demand: 'active', detail: { type: 'dimensions', width: 480, height: 360 } },
    });
    session.setConstraints('peer-member-1', 'camera', { visible: false });
    await waitFor(() => log.constraints.at(-1).constraints.demand === 'paused', 'the pause');
    expect(() => session.setConstraints('peer-member-1', 'nonsense', {})).toThrow(/unknown stream kind/);
    expect(() =>
      session.setConstraints('peer-member-1', 'camera', { detail: { type: 'huge' } }),
    ).toThrow(/invalid constraints/);

    // The call-wide switch reaches every room, and wins over the stream's own.
    expect(session.receivesVideo).toBe(true);
    session.setReceiveVideo(false);
    expect(session.receivesVideo).toBe(false);
    await waitFor(() => log.receiveVideo.includes(false), 'setReceiveVideo(false) on the handles');
    session.setConstraints('peer-member-1', 'camera', { visible: true });
    await waitFor(() => log.constraints.length >= 3, 'the constraints applied again');
    expect(log.constraints.at(-1).constraints.demand).toBe('paused');
    session.setReceiveVideo(true);

    // A transport-level leave is diagnostics, never roster truth.
    sink.remoteLeft(peer.rtc_identity);
    expect(session.participants().length).toBe(3);

    // Disconnect closes the own focus through the delegate; pooled peer-focus
    // connections close inside the engine.
    await session.disconnect();
    expect(log.closed).toBeGreaterThanOrEqual(1);
  }, 20000);
});
