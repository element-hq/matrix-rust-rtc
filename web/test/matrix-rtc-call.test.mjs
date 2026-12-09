/*
Copyright 2026 Element Creations Ltd.

SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
Please see LICENSE in the repository root for full details.
*/

// MatrixRtcCall over a mocked livekit-client module and the real wasm
// bindings: the RoomEvent translation table, the roster join by
// rtc_identity, and the delegate wiring (token fetch, key provider, close).

import { describe, it, expect } from 'vitest';
import { existsSync } from 'node:fs';
import { mockBackendHost, openSlotEvent, memberEventIn } from './mock-backend-host.mjs';
import { MatrixRtcCall } from '../src/matrix-rtc-call.mjs';

const nodeBindingUrl = new URL('../pkg/node/matrix_rtc_wasm.js', import.meta.url);

const ROOM_ID = '!call:example.org';
const APPLICATION_SLOT_ID = 'call';
const SLOT_ID = `m.call#${APPLICATION_SLOT_ID}`;
const USER_ID = '@me:example.org';
const DEVICE_ID = 'MYDEVICE';
const OWN_FOCUS = 'wss://sfu.example.org';

// --- a livekit-client stand-in -------------------------------------------

const RoomEvent = {
  ParticipantConnected: 'participantConnected',
  ParticipantDisconnected: 'participantDisconnected',
  TrackSubscribed: 'trackSubscribed',
  TrackPublished: 'trackPublished',
  TrackUnsubscribed: 'trackUnsubscribed',
  LocalTrackPublished: 'localTrackPublished',
  LocalTrackUnpublished: 'localTrackUnpublished',
  TrackMuted: 'trackMuted',
  TrackUnmuted: 'trackUnmuted',
  ActiveSpeakersChanged: 'activeSpeakersChanged',
  Reconnecting: 'reconnecting',
  Reconnected: 'reconnected',
  Disconnected: 'disconnected',
};

class FakeParticipant {
  constructor(identity) {
    this.identity = identity;
  }
}

function fakeLivekit() {
  const instances = [];
  class FakeRoom {
    constructor(options) {
      this.options = options;
      this.handlers = new Map();
      this.remotes = new Map();
      this.localParticipant = new FakeParticipant('local-unset');
      this.disconnected = false;
      instances.push(this);
    }
    // Every handler of an event, as livekit-js's emitter calls them.
    on(event, handler) {
      this.handlers.set(event, [...(this.handlers.get(event) ?? []), handler]);
      return this;
    }
    get remoteParticipants() {
      return this.remotes;
    }
    async connect(url, token) {
      this.url = url;
      this.token = token;
    }
    async disconnect() {
      this.disconnected = true;
    }
    async setE2EEEnabled(enabled) {
      this.e2eeEnabled = enabled;
    }
    getParticipantByIdentity(identity) {
      return this.remotes.get(identity);
    }
    emit(event, ...args) {
      for (const handler of this.handlers.get(event) ?? []) handler(...args);
    }
  }
  class BaseKeyProvider {
    constructor(options) {
      this.options = options;
      this.set = [];
    }
    onSetEncryptionKey(cryptoKey, identity, index) {
      this.set.push({ cryptoKey, identity, index });
    }
  }
  const createKeyMaterialFromBuffer = async (buffer) => ({ fakeKeyFor: buffer.byteLength });
  return {
    module: {
      Room: FakeRoom,
      RoomEvent,
      BaseKeyProvider,
      createKeyMaterialFromBuffer,
      VideoQuality: { LOW: 0, MEDIUM: 1, HIGH: 2 },
    },
    instances,
  };
}

async function waitFor(probe, description, attempts = 100) {
  for (let i = 0; i < attempts; i++) {
    const value = probe();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${description}`);
}

describe('MatrixRtcCall over a mocked livekit-client', () => {
  it('joins roster entries to livekit participants and translates room events', async () => {
    if (!existsSync(nodeBindingUrl)) {
      console.warn('pkg/node not built; run `npm run build` first');
      return;
    }
    const bindings = await import(nodeBindingUrl);
    const host = mockBackendHost({
      userId: USER_ID,
      deviceId: DEVICE_ID,
      slots: [openSlotEvent(SLOT_ID)],
      members: [USER_ID, '@peer:example.org'],
    });
    const client = new bindings.WasmRtcClient(host);
    const rtcRoom = await client.room(ROOM_ID, undefined);

    const rtcCall = await rtcRoom.joinCall({
      application_slot_id: APPLICATION_SLOT_ID,
      transport: { kind: 'publish', url: OWN_FOCUS },
    });
    const memberId = rtcCall.memberId;
    // The sticky set as the server echoes it: ourselves plus one peer.
    host._sink(ROOM_ID).onStickyEvents([
      memberEventIn({ sender: USER_ID, deviceId: DEVICE_ID, memberId, slotId: SLOT_ID, focus: OWN_FOCUS }),
      memberEventIn({
        sender: '@peer:example.org',
        deviceId: 'PEERDEVICE',
        memberId: 'peer-member-1',
        slotId: SLOT_ID,
        focus: OWN_FOCUS,
      }),
    ]);

    const { module: livekit, instances } = fakeLivekit();
    const rosterUpdates = [];
    const call = new MatrixRtcCall({
      call: rtcCall,
      livekit,
      fetchJson: () =>
        Promise.resolve({
          status: 200,
          body: JSON.stringify({ jwt: 'the-jwt', url: 'wss://sfu.example.org' }),
        }),
    });
    call.onParticipants = (roster) => rosterUpdates.push(roster);

    await call.connect();

    // Per-participant keys with a ring that holds every MSC4143 index, 0 to
    // 255 (spec 038 R38).
    expect(call.keyProvider.options).toMatchObject({ sharedKey: false, keyringSize: 256 });

    // One focus in play, so one Room, connected with what the token fetch
    // returned. The own focus connects after `connect` returns (034 R24).
    await waitFor(() => instances.length === 1 || null, 'the own focus connected');
    expect(instances).toHaveLength(1);
    const room = instances[0];
    expect(room.url).toBe('wss://sfu.example.org');
    // The homeserver's `get_token` (spec 038 R20).
    expect(room.token).toBe('jwt-for-wss://sfu.example.org');
    // The room's encryption is off, so the media is not (spec 038 R11).
    expect(room.options.e2ee).toBeUndefined();

    // Roster entries join to livekit participants by rtc_identity once the
    // room knows them.
    const roster = await waitFor(
      () => (call.participants().length === 2 ? call.participants() : null),
      'a two-entry roster',
    );
    const peer = roster.find((p) => p.member_id === 'peer-member-1');
    expect(peer.livekitParticipant).toBeUndefined();

    const peerParticipant = new FakeParticipant(peer.rtc_identity);
    room.remotes.set(peer.rtc_identity, peerParticipant);
    room.emit(RoomEvent.ParticipantConnected, peerParticipant);
    expect(
      call.participants().find((p) => p.member_id === 'peer-member-1')
        .livekitParticipant,
    ).toBe(peerParticipant);

    // A subscribed track flows through the translation table into the roster
    // and out through onParticipants.
    room.emit(
      RoomEvent.TrackSubscribed,
      {},
      { source: 'camera' },
      peerParticipant,
    );
    await waitFor(() => {
      const latest = rosterUpdates.at(-1);
      const entry = latest?.find((p) => p.member_id === 'peer-member-1');
      return entry?.streams?.length === 1;
    }, 'the camera stream to reach onParticipants');
    const latest = rosterUpdates.at(-1).find((p) => p.member_id === 'peer-member-1');
    expect(latest.streams[0]).toEqual({ kind: 'camera', muted: false });
    expect(latest.livekitParticipant).toBe(peerParticipant);

    await call.disconnect();
    expect(room.disconnected).toBe(true);
  }, 20000);

  it('frame-encrypts in an encrypted room and refuses an unencrypted track', async () => {
    if (!existsSync(nodeBindingUrl)) return;
    const bindings = await import(nodeBindingUrl);
    const host = mockBackendHost({
      userId: USER_ID,
      deviceId: DEVICE_ID,
      encrypted: true,
      slots: [openSlotEvent(SLOT_ID, 'm.per_member')],
      members: [USER_ID, '@peer:example.org'],
    });
    const client = new bindings.WasmRtcClient(host);
    const rtcRoom = await client.room(ROOM_ID, undefined);
    const rtcCall = await rtcRoom.joinCall({
      application_slot_id: APPLICATION_SLOT_ID,
      transport: { kind: 'publish', url: OWN_FOCUS },
    });
    host._sink(ROOM_ID).onStickyEvents([
      memberEventIn({
        sender: USER_ID,
        deviceId: DEVICE_ID,
        memberId: rtcCall.memberId,
        slotId: SLOT_ID,
        focus: OWN_FOCUS,
      }),
      memberEventIn({
        sender: '@peer:example.org',
        deviceId: 'PEERDEVICE',
        memberId: 'peer-member-1',
        slotId: SLOT_ID,
        focus: OWN_FOCUS,
      }),
    ]);

    const { module: livekit, instances } = fakeLivekit();
    const call = new MatrixRtcCall({
      call: rtcCall,
      livekit,
      fetchJson: () =>
        Promise.resolve({
          status: 200,
          body: JSON.stringify({ jwt: 'the-jwt', url: 'wss://sfu.example.org' }),
        }),
      roomOptions: { e2ee: { worker: 'the-worker' } },
    });
    await call.connect();
    await waitFor(() => instances.length === 1 || null, 'the own focus connected');
    const room = instances[0];
    // Found under its opaque connection key, not the focus URL.
    await waitFor(() => call.ownRoom, 'the own room to be connected');
    expect(call.ownRoom).toBe(room);
    expect(call.rooms.has(OWN_FOCUS)).toBe(false);
    expect(room.options.e2ee).toMatchObject({ worker: 'the-worker', keyProvider: call.keyProvider });
    expect(room.e2eeEnabled).toBe(true);

    // R12: an unencrypted track is refused, never shown as the member's.
    const peer = await waitFor(
      () => call.participants().find((p) => p.member_id === 'peer-member-1'),
      'the peer on the roster',
    );
    const participant = new FakeParticipant(peer.rtc_identity);
    room.remotes.set(peer.rtc_identity, participant);
    room.emit(RoomEvent.ParticipantConnected, participant);
    let unsubscribed = false;
    room.emit(
      RoomEvent.TrackSubscribed,
      {},
      { source: 'camera', isEncrypted: false, setSubscribed: () => (unsubscribed = true) },
      participant,
    );
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(unsubscribed).toBe(true);
    const entry = call.participants().find((p) => p.member_id === 'peer-member-1');
    expect(entry.streams ?? []).toHaveLength(0);

    await call.disconnect();
  }, 20000);

  it('applies the core\'s constraints to livekit publications, and holds video back on request', async () => {
    if (!existsSync(nodeBindingUrl)) return;
    const bindings = await import(nodeBindingUrl);
    const host = mockBackendHost({
      userId: USER_ID,
      deviceId: DEVICE_ID,
      slots: [openSlotEvent(SLOT_ID)],
      members: [USER_ID, '@peer:example.org'],
    });
    const client = new bindings.WasmRtcClient(host);
    const rtcRoom = await client.room(ROOM_ID, undefined);
    const rtcCall = await rtcRoom.joinCall({
      application_slot_id: APPLICATION_SLOT_ID,
      transport: { kind: 'publish', url: OWN_FOCUS },
    });
    host._sink(ROOM_ID).onStickyEvents([
      memberEventIn({ sender: USER_ID, deviceId: DEVICE_ID, memberId: rtcCall.memberId, slotId: SLOT_ID, focus: OWN_FOCUS }),
      memberEventIn({
        sender: '@peer:example.org',
        deviceId: 'PEERDEVICE',
        memberId: 'peer-member-1',
        slotId: SLOT_ID,
        focus: OWN_FOCUS,
      }),
    ]);
    const { module: livekit, instances } = fakeLivekit();
    const call = new MatrixRtcCall({
      call: rtcCall,
      livekit,
      fetchJson: () =>
        Promise.resolve({ status: 200, body: JSON.stringify({ jwt: 'the-jwt', url: OWN_FOCUS }) }),
    });
    const statuses = [];
    const interruptions = [];
    const rosters = [];
    call.onStatus = (status) => statuses.push(status);
    call.onInterruptions = (record) => interruptions.push(record);
    call.onRoster = (roster) => rosters.push(roster);
    await call.connect({ own_reconnect_budget_ms: 30_000 });
    await waitFor(() => call.ownRoom, 'the own room to be connected');
    const room = instances[0];
    // The push half reaches the page, each first as it is.
    await waitFor(() => statuses.length && interruptions.length && rosters.length, 'the pushes');
    expect(interruptions[0].own_membership_lapsed).toBe(false);
    const peer = await waitFor(
      () => call.participants().find((p) => p.member_id === 'peer-member-1'),
      'the peer on the roster',
    );

    // A camera publication, recording what is asked of it.
    const asked = [];
    const publication = (source) => ({
      source,
      isDesired: false,
      isSubscribed: false,
      setSubscribed(subscribed) {
        this.isDesired = subscribed;
        asked.push(['subscribed', source, subscribed]);
      },
      setEnabled: (enabled) => asked.push(['enabled', source, enabled]),
      setVideoDimensions: (size) => asked.push(['dimensions', source, size]),
      setVideoQuality: (quality) => asked.push(['quality', source, quality]),
    });
    const camera = publication('camera');
    const participant = new FakeParticipant(peer.rtc_identity);
    participant.trackPublications = new Map([['camera', camera]]);
    room.remotes.set(peer.rtc_identity, participant);

    // Asked before the track is subscribed: held, then applied once it is.
    call.session.setConstraints('peer-member-1', 'camera', {
      detail: { type: 'dimensions', width: 480, height: 360 },
    });
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(asked.filter(([what]) => what !== 'subscribed')).toEqual([]);
    camera.isSubscribed = true;
    room.emit(RoomEvent.TrackSubscribed, {}, camera, participant);
    expect(asked.filter(([what]) => what !== 'subscribed')).toEqual([
      ['enabled', 'camera', true],
      ['dimensions', 'camera', { width: 480, height: 360 }],
    ]);

    // Scrolled away: paused, the size left as it was. (The pool may first
    // apply the last constraints again, as the stream started.)
    await new Promise((resolve) => setTimeout(resolve, 300));
    asked.length = 0;
    call.session.setConstraints('peer-member-1', 'camera', { visible: false });
    await waitFor(() => asked.length > 0, 'the pause');
    expect(asked).toEqual([['enabled', 'camera', false]]);

    // No video received: a screen share published now is not subscribed.
    call.session.setReceiveVideo(false);
    expect(call.session.receivesVideo).toBe(false);
    // The engine hands it to the room on its own queue.
    await new Promise((resolve) => setTimeout(resolve, 100));
    asked.length = 0;
    const screen = publication('screen_share');
    participant.trackPublications.set('screen_share', screen);
    room.emit(RoomEvent.TrackPublished, screen, participant);
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(asked).toEqual([]);
    call.session.setReceiveVideo(true);
    await waitFor(() => screen.isDesired, 'the screen share subscribed once video is received');

    await call.disconnect();
  }, 20000);
});
