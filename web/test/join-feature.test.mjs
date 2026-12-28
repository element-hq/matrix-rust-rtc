/*
Copyright 2026 Element Creations Ltd.

SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
Please see LICENSE in the repository root for full details.
*/

import { describe, it, expect, beforeEach, vi } from 'vitest';
import { existsSync } from 'node:fs';
import { mockBackendHost, openSlotEvent } from './mock-backend-host.mjs';

const nodeBindingUrl = new URL('../pkg/node/matrix_rtc_wasm.js', import.meta.url);

const ROOM_ID = '!test:example.org';
const APPLICATION_SLOT_ID = 'test';
const SLOT_ID = `m.call#${APPLICATION_SLOT_ID}`;
const USER_ID = '@alice:example.org';
const DEVICE_ID = 'device123';
const CALLEE_ID = '@bob:example.org';
const SFU = 'wss://sfu.example.com';

// Helper function to get values from wasm-bindgen serialized content (Map, string, or object)
function getContentValue(content, key) {
  if (content instanceof Map) {
    return content.get(key);
  } else if (typeof content === 'string') {
    const obj = JSON.parse(content);
    return obj[key];
  } else {
    return content[key];
  }
}

const joinParams = {
  application_slot_id: APPLICATION_SLOT_ID,
  transport: { kind: 'publish', url: SFU },
};

describe('WASM bindings with a mock backend host', () => {
  let bindings;
  let host;

  beforeEach(async () => {
    if (!existsSync(nodeBindingUrl)) {
      // Skip all tests if bindings haven't been built
      return;
    }
    bindings = await import(nodeBindingUrl.href);
    host = mockBackendHost({
      userId: USER_ID,
      deviceId: DEVICE_ID,
      slots: [openSlotEvent(SLOT_ID)],
      transports: [{ type: 'm.livekit', url: SFU }],
    });
  });

  describe('WasmRtcClient, WasmRtcRoom and WasmRtcCall', () => {
    it('checks the homeserver for the MSC format, naming what is missing (038 R45)', async () => {
      const client = new bindings.WasmRtcClient(host);
      const support = await client.mscSupport(['org.matrix.msc4143']);
      expect(support).toEqual({
        missing: ['sticky_events'],
        warnings: ['delayed_events'],
      });
    });

    it('opens a room and subscribes to what it needs', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      expect(room.roomId).toBe(ROOM_ID);

      const subjects = host._subjects(ROOM_ID);
      expect(subjects.state_event_types).toEqual(['m.rtc.slot', 'org.matrix.msc4143.rtc.slot']);
      expect(host._toDevice()).not.toBeNull();

      await expect(client.room(ROOM_ID, undefined)).rejects.toThrow(/already open/);
      await expect(client.room(ROOM_ID, undefined)).rejects.toMatchObject({ code: 'room_already_open' });
    });

    it('joinCall() with transport: undefined takes the advertised one, like no key', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      host._clear();

      // How a caller writes "advertised unless I pick one"; serde sees unit,
      // not a missing key.
      await room.joinCall({ ...joinParams, transport: undefined });

      const content = host._getStickyEvents()[0].content;
      const transports = getContentValue(content, 'transports');
      expect(getContentValue(transports, 'published')[0]).toEqual({ type: 'm.livekit', url: SFU });
    });

    it('joinCall() without a transport takes the advertised one and sends the membership', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      host._clear();

      const { transport, ...withoutTransport } = joinParams;
      void transport;
      const call = await room.joinCall(withoutTransport);
      const memberId = call.memberId;
      expect(memberId).toBeTruthy();
      expect(call.roomId).toBe(ROOM_ID);
      expect(call.slotId).toBe(SLOT_ID);
      expect(call.isLive).toBe(true);

      const stickyEvents = host._getStickyEvents();
      expect(stickyEvents.length).toBe(1);
      expect(stickyEvents[0].roomId).toBe(ROOM_ID);
      // The wire spelling: peers do not match on `m.rtc.member`.
      expect(stickyEvents[0].eventType).toBe('org.matrix.msc4143.rtc.member');

      const content = stickyEvents[0].content;
      expect(getContentValue(content, 'slot_id')).toBe(SLOT_ID);
      // member.id must be unique per join, so it must not be derived from the
      // (stable) user and device IDs.
      const stickyKey = getContentValue(content, 'msc4354_sticky_key');
      expect(stickyKey).toBe(memberId);
      expect(stickyKey).not.toBe(`${USER_ID}-${DEVICE_ID}`);
      expect(getContentValue(getContentValue(content, 'member'), 'membership')).toBe('join');
      // The transport came from the backend.
      const transports = getContentValue(content, 'transports');
      expect(getContentValue(transports, 'published')[0]).toEqual({ type: 'm.livekit', url: SFU });

      // The dead man's switch, armed by the join.
      const delayedEvents = host._getDelayedEvents();
      expect(delayedEvents.length).toBe(1);
      expect(delayedEvents[0].eventType).toBe('org.matrix.msc4143.rtc.member');
      expect(delayedEvents[0].stateKey).toBeNull();
      const leaveReason = getContentValue(delayedEvents[0].content, 'leave_reason');
      expect(getContentValue(leaveReason, 'code')).toBe('delayed_leave');
    });

    it('leave() with a leave reason works and ends the call', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      const call = await room.joinCall(joinParams);
      host._clear();

      await call.leave({
        leave_reason: { code: 'leave', reason: 'user hung up' },
      });
      // leave() returns at once; the leave event and the delayed-leave cancel go out after it.
      for (let i = 0; i < 100 && host._getCancelledEvents().length === 0; i++) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }

      const stickyEvents = host._getStickyEvents();
      expect(stickyEvents.length).toBe(1);
      const content = stickyEvents[0].content;
      const leaveReason = getContentValue(content, 'leave_reason');
      expect(getContentValue(leaveReason, 'code')).toBe('leave');
      expect(getContentValue(leaveReason, 'reason')).toBe('user hung up');
      expect(getContentValue(getContentValue(content, 'member'), 'membership')).toBe('leave');

      const cancelledEvents = host._getCancelledEvents();
      expect(cancelledEvents.length).toBe(1);
      expect(cancelledEvents[0].delayId).toBe('delayed-event-0');

      expect(call.isLive).toBe(false);
      await expect(call.leave(undefined)).rejects.toThrow(/over/);
      await expect(call.leave(undefined)).rejects.toMatchObject({ name: 'RtcError', code: 'call_over' });
    });

    it('joining a joined slot is refused', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      await room.joinCall(joinParams);
      await expect(room.joinCall(joinParams)).rejects.toThrow();
    });

    it('close() leaves a joined call, ends the subscription, and frees the room', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      const call = await room.joinCall(joinParams);
      host._clear();

      await room.close();
      expect(host._getCancelledEvents().length).toBe(1);
      expect(host._sink(ROOM_ID)).toBeUndefined();
      expect(call.isLive).toBe(false);
      // A no-op the second time; the room's other methods reject.
      await room.close();
      await expect(room.joinCall(joinParams)).rejects.toThrow(/closed/);
      // The room can be opened again.
      const reopened = await client.room(ROOM_ID, undefined);
      expect(reopened.roomId).toBe(ROOM_ID);
    });

    it('joinCall() into a room with no open slot is refused', async () => {
      const closed = mockBackendHost({ userId: USER_ID, deviceId: DEVICE_ID, slots: [] });
      const client = new bindings.WasmRtcClient(closed);
      const room = await client.room(ROOM_ID, undefined);
      await expect(room.joinCall(joinParams)).rejects.toThrow(/not open/);
      // Typed, as the FFI's errors are: the page reads the kind, not the text.
      await expect(room.joinCall(joinParams)).rejects.toMatchObject({
        name: 'RtcError',
        code: 'slot_closed',
        slot_id: `m.call#${APPLICATION_SLOT_ID}`,
      });
      expect(closed._getStickyEvents().length).toBe(0);
    });

  });

  describe('The kind of call a join is', () => {
    /** A DM: we and the callee are its joined members, and nobody is in the call yet. */
    const dmHost = () =>
      mockBackendHost({
        userId: USER_ID,
        deviceId: DEVICE_ID,
        members: [USER_ID, CALLEE_ID],
        slots: [openSlotEvent(SLOT_ID)],
        transports: [{ type: 'm.livekit', url: SFU }],
      });
    // The MSC format's invite and the room-state format's notification share this wire type.
    const notifications = (backend) =>
      backend._getStickyEvents().filter((event) => event.eventType === 'org.matrix.msc4075.rtc.notification');

    it('a DM call with a ring rings the room and is calling the callee', async () => {
      const backend = dmHost();
      const room = await new bindings.WasmRtcClient(backend).room(ROOM_ID, undefined);
      const call = await room.joinCall({
        ...joinParams,
        kind: { type: 'direct', ring: { lifetime_ms: 30000, intent: 'audio' } },
      });

      await vi.waitFor(() => expect(notifications(backend)).toHaveLength(1));
      const content = notifications(backend)[0].content;
      // An MSC invite: the ring's lifetime, to the whole room (030 R5, R6).
      expect(getContentValue(content, 'lifetime')).toBe(30000);
      expect(getContentValue(getContentValue(content, 'm.mentions'), 'room')).toBe(true);
      await vi.waitFor(() => expect(call.status).toMatchObject({ type: 'calling', callee: CALLEE_ID }));
      await call.leave({});
    });

    it('a DM call without a ring finds nobody and ends at once, ringing nobody (030 R33)', async () => {
      const backend = dmHost();
      const room = await new bindings.WasmRtcClient(backend).room(ROOM_ID, undefined);
      const call = await room.joinCall({ ...joinParams, kind: { type: 'direct' } });

      await vi.waitFor(() => expect(call.status).toMatchObject({ type: 'ended', reason: 'empty' }));
      expect(notifications(backend)).toHaveLength(0);
    });

    it('a group call that starts notifies the room, and is never calling', async () => {
      const backend = dmHost();
      const room = await new bindings.WasmRtcClient(backend).room(ROOM_ID, undefined);
      const call = await room.joinCall({ ...joinParams, kind: { type: 'group', notify: { intent: 'video' } } });

      await vi.waitFor(() => expect(notifications(backend)).toHaveLength(1));
      expect(call.status.type).not.toBe('calling');
      await call.leave({});
    });

    it('without a kind, a quiet group call', async () => {
      const backend = dmHost();
      const room = await new bindings.WasmRtcClient(backend).room(ROOM_ID, undefined);
      const call = await room.joinCall(joinParams);

      expect(call.status.type).not.toBe('calling');
      expect(notifications(backend)).toHaveLength(0);
      await call.leave({});
    });

    it('an unknown kind is refused', async () => {
      const room = await new bindings.WasmRtcClient(dmHost()).room(ROOM_ID, undefined);
      await expect(room.joinCall({ ...joinParams, kind: { type: 'ring' } })).rejects.toThrow(/invalid join params/);
    });
  });

  describe('Error handling', () => {
    it('join with malformed params throws', async () => {
      const client = new bindings.WasmRtcClient(host);
      const room = await client.room(ROOM_ID, undefined);
      const invalidParams = { ...joinParams, transport: { kind: 'publish' } };
      await expect(room.joinCall(invalidParams)).rejects.toThrow(/invalid join params/);
    });
  });
});
