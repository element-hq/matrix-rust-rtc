/*
Copyright 2026 Element Creations Ltd.

SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
Please see LICENSE in the repository root for full details.
*/

/**
 * The call model for web apps: a joined wasm call's roster and connection
 * lifecycle, joined with livekit-js participants.
 * This is the thin JS half of the web media session. Rust owns the protocol
 * (membership reconciliation, the multi-focus pool, MSC4195 identities, token
 * request shapes, key bookkeeping); this wrapper owns what only JS can:
 * `fetch`, the livekit-js `Room`, and the RoomEvent-to-sink translation. Every
 * roster entry is a plain object from Rust plus `livekitParticipant` — the
 * live livekit-js participant, when the room knows the entry's `rtc_identity`.
 * `livekit-client` is not imported here: the app passes its module (or a
 * compatible mock) to the constructor, keeping it a peer dependency and this
 * file testable without it.
 */

/** livekit-js `Track.Source` values that map onto roster stream kinds. */
const KNOWN_KINDS = new Set([
  'microphone',
  'camera',
  'screen_share',
  'screen_share_audio',
]);

const VIDEO_KINDS = new Set(['camera', 'screen_share']);

/**
 * One stream's `RtcResolvedConstraints` onto its livekit-js publication.
 * `off` pauses like `paused`, as the native transport does: the same zero
 * bandwidth, and a stream that comes back at once. A size asks the SFU for
 * the smallest simulcast layer tall enough; a quality, for that layer.
 */
function applyConstraints(livekit, publication, { demand, detail }) {
  const active = demand === 'active';
  publication.setEnabled(active);
  if (!active || !VIDEO_KINDS.has(publication.source)) return;
  if (detail.type === 'dimensions') {
    publication.setVideoDimensions({ width: detail.width, height: detail.height });
  } else if (detail.type === 'quality') {
    const { VideoQuality } = livekit;
    publication.setVideoQuality(
      { low: VideoQuality.LOW, medium: VideoQuality.MEDIUM, high: VideoQuality.HIGH }[detail.limit],
    );
  }
}

export class MatrixRtcCall {
  /**
   * @param {object} options
   * @param {object} options.call - the `WasmRtcCall` that `room.joinCall`
   *   returned.
   * @param {object} options.livekit - the `livekit-client` module (peer
   *   dependency): `Room`, `RoomEvent`, `ExternalE2EEKeyProvider` are used.
   * @param {(url: string, body: object) => Promise<{status: number, body: string}>}
   *   [options.fetchJson] - the token POST; defaults to global `fetch`.
   * @param {object} [options.roomOptions] - extra livekit-js `Room` options,
   *   merged under the E2EE ones. Pass `e2ee.worker` here: the room decides
   *   whether frames are encrypted, and an encrypted call without a worker
   *   fails to connect.
   */
  constructor({ call, livekit, fetchJson, roomOptions }) {
    this.call = call;
    this.livekit = livekit;
    this.fetchJson = fetchJson ?? defaultFetchJson;
    this.roomOptions = roomOptions ?? {};
    /** connectionKey -> Room */
    this.rooms = new Map();
    this.keyProvider = null;
    this.session = null;
    /** @type {(participants: object[]) => void} */
    this.onParticipants = () => {};
    /** @type {(event: object) => void} */
    this.onEvent = () => {};
    /** The tile roster (`RtcTileRoster`): as it is first, then after each change. */
    this.onRoster = () => {};
    /** Our own tile (`RtcLocalState | null`): as it is first, then after each change. */
    this.onLocalState = () => {};
    /** The call's status (`RtcCallStatus`): as it is first, then each change, last the end. */
    this.onStatus = () => {};
    /** What is interrupting the call (`RtcInterruptions`): as it is first, then each change. */
    this.onInterruptions = () => {};
    /**
     * Invoked with each livekit-js `Room` when it is created, BEFORE it
     * connects: `TrackSubscribed` and friends can fire while `connect()` is
     * still awaiting, so a listener added any later misses them.
     * @type {(room: object, connectionKey: string) => void}
     */
    this.onRoomCreated = () => {};
  }

  /**
   * Attach media to the joined call. Resolves once the own-focus room is
   * connected; roster changes then arrive via `onParticipants` and call
   * events via `onEvent`.
   *
   * The own focus is the one the join publishes on (none for a receive-only
   * call) and the account is the backend's.
   *
   * @param {object} [config] - `MediaSessionConfigIn`: `{ format?,
   *   stability?, own_reconnect_budget_ms?, allow_livekit_get_token? }`, the
   *   last temporary (spec 049)
   */
  async connect(config = {}) {
    if (this.session) throw new Error('already connected');
    this.config = config;
    this.keyProvider = makePerParticipantKeyProvider(this.livekit);

    this.session = await this.call.connectMedia(
      {
        format: config.format,
        stability: config.stability,
        own_reconnect_budget_ms: config.own_reconnect_budget_ms,
        allow_livekit_get_token: config.allow_livekit_get_token,
      },
      this.delegate(),
    );

    return this.participants();
  }

  /**
   * Send an Element Call emoji reaction. `name` is what peers pick a sound by
   * (`reactionCatalog()` in the bindings); only the first grapheme of `emoji`
   * is sent. Resolves with the event id; rejects inside the send cooldown.
   */
  sendReaction(emoji, name) {
    return this.call.sendReaction(emoji, name);
  }

  /** Raise our hand (idempotent while it is up). Shows on our roster entry at once. */
  raiseHand() {
    return this.call.raiseHand();
  }

  /** Lower our hand (a no-op when it is down). */
  lowerHand() {
    return this.call.lowerHand();
  }

  /** The raised hands right now, oldest first (`RaisedHand[]`). */
  raisedHands() {
    return this.call.raisedHands();
  }

  /**
   * The own-focus livekit-js `Room` — the one to publish into — once it is
   * connected; `undefined` before that and for a receive-only call. The own
   * focus connects after `connect` resolves (034 R24), so wait for it.
   * `rooms` is keyed by opaque connection keys, not focus URLs.
   */
  get ownRoom() {
    const key = this.session?.ownConnectionKey();
    return key === undefined ? undefined : this.rooms.get(key);
  }

  /** The current roster, each entry with its `livekitParticipant` when live. */
  participants() {
    return this.withLivekitParticipants(this.session.participants());
  }

  /**
   * Close every room and shut the media session down.
   * Leaving the slot is the call's (`call.leave`).
   */
  async disconnect() {
    if (this.session) {
      // Closes peer-focus rooms via the engine and the own focus through the
      // delegate's handle.
      await this.session.disconnect();
      this.session = null;
    }
    this.rooms.clear();
  }

  /** The delegate the wasm transport drives (see the transport module docs). */
  delegate() {
    const wrapper = this;
    return {
      fetchJson: (url, body) => wrapper.fetchJson(url, body),
      connect: (request, sink) => wrapper.connectRoom(request, sink),
      setKey: (identity, index, key) =>
        // livekit-js's provider: material, participant identity, key index.
        Promise.resolve(wrapper.keyProvider.setKey(key, identity, index)).then(
          (accepted) => accepted ?? true,
        ),
      // livekit-js moves the local sender with `setKey` for the local
      // participant; nothing further to do. Kept as a seam for versions (or
      // providers) where the sender index is a separate call.
      setLocalKeyIndex: () => {},
      // The push half: roster changes and call events.
      onParticipants: (roster) =>
        wrapper.onParticipants(wrapper.withLivekitParticipants(roster)),
      onEvent: (event) => wrapper.onEvent(event),
      onRoster: (roster) => wrapper.onRoster(roster),
      onLocalState: (state) => wrapper.onLocalState(state),
      onStatus: (status) => wrapper.onStatus(status),
      onInterruptions: (record) => wrapper.onInterruptions(record),
    };
  }

  /**
   * One livekit-js room per focus: connect it, register the RoomEvent
   * translation onto the sink, and hand back the close handle.
   */
  async connectRoom(request, sink) {
    // The room's encryption decides (spec 038 R11), not the page.
    if (request.e2ee && !this.roomOptions.e2ee) {
      throw new Error('this call is encrypted: pass roomOptions.e2ee.worker');
    }
    const e2ee = request.e2ee
      ? { keyProvider: this.keyProvider, ...this.roomOptions.e2ee }
      : undefined;
    const room = new this.livekit.Room({ ...this.roomOptions, e2ee });
    if (e2ee) {
      // Constructing the room with `e2ee` only arms *decryption*; without
      // this, everything we publish goes out (and is signalled) in the clear —
      // peers show it with a "not encrypted" warning while it decodes fine.
      await room.setE2EEEnabled(true);
    }
    // Only the participants the core asks for are subscribed (`setWanted`):
    // a peer reached through two rooms, or our own publication seen from a
    // second one, would otherwise arrive twice.
    let wanted = new Set();
    // While video is not received (`setReceiveVideo(false)`), a camera or
    // screen share is not subscribed; it is once video is received again.
    let receiveVideo = true;
    const subscribable = (publication) => receiveVideo || !VIDEO_KINDS.has(publication.source);
    const subscribeWanted = (participant) => {
      if (!wanted.has(participant.identity)) return;
      for (const publication of participant.trackPublications.values()) {
        if (!publication.isDesired && subscribable(publication)) publication.setSubscribed(true);
      }
    };
    room.on(this.livekit.RoomEvent.TrackPublished, (publication, participant) => {
      if (wanted.has(participant.identity) && subscribable(publication)) {
        publication.setSubscribed(true);
      }
    });
    // What the core asked for each stream, by identity and kind: applied at
    // once when the track is subscribed, else as soon as it is.
    const desired = new Map();
    const constrain = (participant, publication) => {
      const constraints = desired.get(`${participant.identity}|${publication.source}`);
      if (constraints && publication.isSubscribed) applyConstraints(this.livekit, publication, constraints);
    };
    room.on(this.livekit.RoomEvent.TrackSubscribed, (_track, publication, participant) =>
      constrain(participant, publication),
    );
    this.registerSink(room, sink, request.connectionKey, request.e2ee);
    this.onRoomCreated(room, request.connectionKey);
    await room.connect(request.sfuUrl, request.jwt, { autoSubscribe: false });
    this.rooms.set(request.connectionKey, room);
    return {
      close: async () => {
        this.rooms.delete(request.connectionKey);
        await room.disconnect();
      },
      setWanted: (identities) => {
        wanted = new Set(identities);
        for (const participant of room.remoteParticipants.values()) {
          subscribeWanted(participant);
        }
      },
      applyConstraints: (identity, kind, constraints) => {
        desired.set(`${identity}|${kind}`, constraints);
        const participant = room.getParticipantByIdentity?.(identity);
        const publication = participant
          ? [...participant.trackPublications.values()].find((p) => p.source === kind)
          : undefined;
        if (publication) constrain(participant, publication);
      },
      setReceiveVideo: (receive) => {
        receiveVideo = receive;
        if (!receive) return;
        for (const participant of room.remoteParticipants.values()) {
          subscribeWanted(participant);
        }
      },
    };
  }

  /** The RoomEvent → sink translation table. */
  registerSink(room, sink, connectionKey, encrypted) {
    const { RoomEvent } = this.livekit;
    const kindOf = (publication) =>
      KNOWN_KINDS.has(publication?.source) ? publication.source : null;

    room.on(RoomEvent.ParticipantConnected, (participant) =>
      sink.remoteJoined(participant.identity),
    );
    room.on(RoomEvent.ParticipantDisconnected, (participant) =>
      sink.remoteLeft(participant.identity),
    );
    // In an encrypted call a track declared unencrypted is refused, whatever
    // the page's options: its frames would play as they come, and the SFU
    // relays that declaration (spec 038 R12).
    const refused = (publication) => Boolean(encrypted) && publication?.isEncrypted === false;
    room.on(RoomEvent.TrackSubscribed, (_track, publication, participant) => {
      const kind = kindOf(publication);
      if (!kind) return;
      if (refused(publication)) {
        publication.setSubscribed(false);
        sink.trackNotEncrypted(participant.identity, kind);
        return;
      }
      sink.trackAdded(participant.identity, kind);
    });
    room.on(RoomEvent.TrackUnsubscribed, (_track, publication, participant) => {
      const kind = kindOf(publication);
      if (kind && !refused(publication)) {
        sink.trackRemoved(participant.identity, kind);
      }
    });
    // Local publications too, so our own roster entry carries our streams.
    room.on(RoomEvent.LocalTrackPublished, (publication) => {
      const kind = kindOf(publication);
      if (kind) sink.trackAdded(room.localParticipant.identity, kind);
    });
    room.on(RoomEvent.LocalTrackUnpublished, (publication) => {
      const kind = kindOf(publication);
      if (kind) sink.trackRemoved(room.localParticipant.identity, kind);
    });
    room.on(RoomEvent.TrackMuted, (publication, participant) => {
      const kind = kindOf(publication);
      if (kind) sink.trackMuted(participant.identity, kind, true);
    });
    room.on(RoomEvent.TrackUnmuted, (publication, participant) => {
      const kind = kindOf(publication);
      if (kind) sink.trackMuted(participant.identity, kind, false);
    });
    room.on(RoomEvent.ActiveSpeakersChanged, (speakers) =>
      sink.activeSpeakers(
        speakers.map((speaker) => ({
          identity: speaker.identity,
          level: speaker.audioLevel ?? 0,
        })),
      ),
    );
    room.on(RoomEvent.Reconnecting, () => sink.reconnecting());
    room.on(RoomEvent.Reconnected, () => sink.reconnected());
    room.on(RoomEvent.Disconnected, (reason) => {
      this.rooms.delete(connectionKey);
      // Another connection joined under this identity: the library must not
      // reconnect this one, or it would evict that one in turn (067 R13).
      const duplicate =
        reason !== undefined && reason === this.livekit.DisconnectReason?.DUPLICATE_IDENTITY;
      sink.closed(String(reason ?? 'disconnected'), duplicate ? 'duplicate_identity' : undefined);
      sink.free?.();
    });
  }

  /** Join roster entries to live livekit-js participants by rtc_identities. */
  withLivekitParticipants(roster) {
    return roster.map((entry) => ({
      ...entry,
      livekitParticipant: (entry.rtc_identities ?? [])
        .map((identity) => this.findParticipant(identity))
        .find(Boolean),
    }));
  }

  findParticipant(identity) {
    for (const room of this.rooms.values()) {
      if (room.localParticipant?.identity === identity) {
        return room.localParticipant;
      }
      const participant = room.getParticipantByIdentity?.(identity);
      if (participant) return participant;
    }
    return undefined;
  }
}

/**
 * A per-participant key provider over the injected livekit-client module.
 *
 * NOT `ExternalE2EEKeyProvider`: that one is "a single shared passphrase
 * between all participants" — with it, the local sender encrypts with
 * whichever key was set *last* (usually a peer's), and nobody decrypts us.
 * MSC4195 keys are per participant identity, so this subclasses
 * `BaseKeyProvider` with `sharedKey: false` and hands each raw key to the
 * E2EE worker as HKDF material under its identity and index — the exact
 * mirror of the native `KeyProvider::set_key`.
 */
function makePerParticipantKeyProvider(livekit) {
  class PerParticipantKeyProvider extends livekit.BaseKeyProvider {
    constructor() {
      // No ratcheting: MSC4143 rotates by distributing whole new keys at new
      // indices. failureTolerance -1 keeps the cryptor trying (a key may
      // simply not have arrived yet). keyringSize 256 makes every index,
      // 0 to 255, usable (spec 038 R38); the wasm guard assumes the same.
      super({ sharedKey: false, ratchetWindowSize: 0, failureTolerance: -1, keyringSize: 256 });
    }

    /** The `FrameKeyRing` shape: raw bytes, participant identity, key index. */
    async setKey(material, participantIdentity, keyIndex) {
      const cryptoKey = await livekit.createKeyMaterialFromBuffer(material.buffer);
      this.onSetEncryptionKey(cryptoKey, participantIdentity, keyIndex);
      return true;
    }
  }
  return new PerParticipantKeyProvider();
}

async function defaultFetchJson(url, body) {
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.text() };
}
