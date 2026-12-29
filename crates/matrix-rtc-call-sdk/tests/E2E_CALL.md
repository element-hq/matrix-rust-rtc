# `e2e_call` — end-to-end MatrixRTC/LiveKit test (two Rust clients)

An integration test that drives the **whole Rust MatrixRTC stack** end to end —
no browser, no microphone. The flow mirrors setting up a real call from scratch:
`alice` **creates an encrypted room and invites** `bob`, `bob` **joins**, and only
once the two-member room membership has settled do both peers join the same
MatrixRTC slot, discover each other through MSC4354 sticky events, exchange
per-participant media keys over encrypted to-device messages, connect to the
LiveKit SFU **with per-participant frame E2EE enabled**, and prove real media:
`alice` publishes a 440 Hz tone, `bob` decrypts what the SFU forwards and verifies
the frequency.

It is `#[ignore]`-gated because it needs the `demo/backend` docker stack; CI
runs it on every PR (`.github/workflows/e2e-call.yml`).

Source: [`e2e_call/main.rs`](./e2e_call/main.rs) (flow) and
[`e2e_call/provision.rs`](./e2e_call/provision.rs) (throwaway-user
registration).

## What it proves

| Layer | What's exercised |
| --- | --- |
| **Room setup** | `alice` creates an **encrypted** room (`m.room.encryption`) with `shared` history visibility and invites `bob`; `bob` joins; both wait for the 2-member membership before any RTC signalling. |
| **Signalling** | Each client publishes its own `m.rtc.member` membership as a sticky event (+ a dead-man's-switch delayed leave) and discovers the peer via `sticky_events().subscribe()` → the call crate's feeder → the room. Both peers join the room before RTC signalling. Success = each side sees 2 members. |
| **Transport** | Token exchange and SFU connect for both clients, through the format's flow: in MSC each publishes on an `m.livekit` SFU `url`, with tokens from the homeserver's MSC4195 `get_token` (identity `hash([sender, member.id])`), which Synapse proxies to lk-jwt-service as an application service; in room-state on the JWT service's `/sfu/get` (identity `{user}:{device}`). Each run checks its identities are the ones its transports' flows mint. |
| **Encryption** | The core `EncryptionManager` generates a per-participant media key and distributes it to the peer as an Olm-encrypted `m.rtc.encryption_key` to-device message (`SdkMatrixBackend::send_to_device_message`). Each side imports received keys into its LiveKit `KeyProvider` (`MediaKeyBridge`), addressed by the MSC4195 pseudonymous identity. Success = `bob` imported `alice`'s key. |
| **Media** | 440 Hz tone published by `alice`, **GCM frame-encrypted** at the SFU, decrypted and recorded by `bob`, verified with a Goertzel filter (`media::detect_tone > 0.5`). A WAV is written to `target/e2e/received-<label>.wav` — inside the repo, not the system temp dir — and uploaded as a CI artifact on failure. A scenario that records twice (the redial) keeps both files. The tone only decodes because the keys were exchanged and mapped correctly. |
| **Multi-SFU** (`e2e_call_two_foci_*`) | The same flow with `alice` publishing on SFU 1 and `bob` on SFU 2 (the backend stack runs two SFU + lk-jwt pairs). In MSC `bob` is a user of the second homeserver, `synapse2`, which mints SFU 2's tokens; alice's tokens for SFU 2 are relayed to it over federation. Each client's `CallEngine` reads the peer's `transports` from their membership and opens a second connection to the peer's focus (MSC4195 multi-SFU). Tones flow in **both directions** (alice 440 Hz, bob 660 Hz) and are received through the transport-agnostic media API (`LiveKitCall::participants` → `LiveKitCall::remote_track` → frame streams) instead of raw LiveKit events. |
| **Video + constraints** (same scenario) | `alice` publishes a synthetic half-bright/half-dark I420 pattern through `LiveKitCall::publish` (camera track, simulcast + dynacast); `bob` receives it via `video_frames()` across the SFUs and verifies the luma split (robust to VP8 compression). Then `bob` exercises both constraint demand states: `visible = false` **pauses** the stream (frames stop, subscription kept — `set_enabled(false)`) and `visible = true` resumes it instantly; `enabled = false` turns it **off** (released as fully as the transport supports — LiveKit currently pauses here too, because its client-side resubscribe is unreliable at 0.7.48) and `enabled = true` brings frames back. |
| **Shared SFU** (`e2e_call_shared_sfu_*`) | Two homeservers sharing one SFU: `alice` is a user of `synapse` and `bob` of `synapse3`, whose lk-jwt-service (`auth-service3`) serves SFU 1 too. In MSC mode both publish on SFU 1's `url`, each with tokens from their own homeserver. In room-state mode each publishes on their homeserver's JWT service. Either way, prior to https://github.com/element-hq/lk-jwt-service/pull/295 (and after it has been removed again) the two foci's tokens are for the same SFU room and identity. A client holding a connection per focus joins that room twice under its own identity and the SFU evicts the first (`DuplicateIdentity`). Tones flow in both directions, then each call is watched for 15s to ensure it is still `Connected`, nobody is reconnecting or unreachable, and no `Disconnected` occurred. |
| **H.264 video** (`e2e_call_h264_video_msc`) | Single focus; `alice` publishes the pattern with `VideoCodecPreference::H264` and the SIP bridge's caps (2.5 Mbit/s, 30 fps, simulcast), and `bob` decrypts and decodes it. Fails outright if `supported_video_codecs()` lacks H.264, since the publish would otherwise fall back to VP8 and prove nothing. |

## Resilience scenarios (`e2e_resilience_*`)

`e2e_call/resilience.rs` stops and starts the stack's containers under a call
(feature 034): Synapse restarted (media keeps flowing, both clients report
signalling unreachable then reachable, nobody is reported gone, no call ends),
our SFU stopped and started inside the 60 s budget (reconnected, same member
id), our SFU stopped for good with bob's up and `sfu_fallback` on (our media
moves to bob's SFU and bob hears it again), and both SFUs stopped (no fallback;
the call ends with `Budget`). They put the stack back however they end, and must
run one at a time. One more leaves the containers alone: LiveKit is made to do a
full reconnect under bob, who must hear alice again (#101).

```sh
cargo test -p matrix-rtc-call-sdk --features matrix-sdk,testing \
    --test e2e_call -- --ignored --nocapture --test-threads=1 e2e_resilience
```

## How it's wired

Each participant is a `matrix_rtc_call_sdk::LiveKitCall` (`src/livekit/call.rs`) — the crate's
join/leave facade, so the test exercises exactly what a consumer would use.
Inside `LiveKitCall::join`:

```
matrix_sdk::Client ──login──▶ SyncService (sliding sync; sticky ext auto-on)
        │
        ▼
 SdkMatrixBackend (matrix-rtc-matrix-sdk: src/sdk.rs) — the one MatrixBackend
   sends: sticky / delayed / state / to-device (Olm)      reads: subscribe_room, subscribe_to_device,
        ▲                                                        relations, openid_token, rtc_transports
        │ DialectBackend (compat routing)                        │ complete current sets, on subscribe
        │                                                        ▼ and on every sticky / state wake
 RtcClient → RtcRoom ◀── RoomFeeder / ToDeviceFeeder (core: src/feeder) ── executor::spawn
   └─ join_call → RtcCall (own membership sticky + delayed leave; upkeep)
        │  └─ EncryptionManager: generates + distributes per-participant keys
        │        via the backend's send_to_device_message
        │  └─ MediaKeyBridge (src/keys.rs): received keys ──▶ LiveKit KeyProvider
        ▼                          ▲ (keyed by MSC4195 pseudonymous identity)
 matrix_rtc_livekit::connect_e2ee(..., key_provider) ──▶ LiveKitSession (GCM frame E2EE)
                                            └─ publish_tone / record_track (src/media.rs)
```

The test runs on a multi-thread tokio runtime, with a 300 s overall timeout so
a wedged stack fails fast.

## Prerequisites

The `demo/backend` stack (Synapse + LiveKit SFU + `lk-jwt` auth service).
**Element Web is not needed** — the two Rust clients are each other's peer, and
users, room, and slot are all created at runtime.

```sh
make backend-up
```

## Dependency caveat (important)

The workspace depends on **upstream `matrix-org/matrix-rust-sdk`** (rev in the
root `Cargo.toml`) with its `unstable-msc4354` feature, which our `matrix-sdk`
feature turns on.

Member events go through `matrix_rtc_core::RawStickyEventContent` and
`m.rtc.encryption_key` to-device messages through a raw handler in `call.rs`,
never ruma's typed RTC events: upstream ruma does not model the 2026 MSC4143
rewrite, and the core cannot depend on ruma.

The root `Cargo.toml` also carries the SDK's own `[patch]` blocks (cargo doesn't
propagate a git dep's patches to the consumer).

## Build & run

First build is long (it compiles `matrix-sdk` + native `libwebrtc`).

```sh
# the whole suite (or `make test-e2e`)
cargo test -p matrix-rtc-call-sdk --features matrix-sdk,testing \
  --test e2e_call -- --ignored --nocapture --test-threads=1
```

That's the whole invocation against a local `make backend-up` stack — every
setting has a matching default, and two throwaway users (`alice-<run>` /
`bob-<run>`) are registered on the fly, so a persistent `data/` dir never causes
collisions. Overrides for pointing at another deployment:

| Env var | Default | Meaning |
| --- | --- | --- |
| `HOMESERVER_URL` | `http://localhost:8008` | Synapse CS-API base URL |
| `HOMESERVER_URL_2` | `http://localhost:8009` | The second, federated Synapse, home of a publisher on SFU 2 in MSC |
| `LIVEKIT_SERVICE_URL` / `_2` | `http://localhost:6080` / `6081` | `lk-jwt` base URLs (`/sfu/get`), pinned in room-state runs via `LiveKitCallOptions::livekit_transport` (overrides the homeserver's MSC4143 transports endpoint) |
| `HOMESERVER_URL_3` | `http://localhost:8010` | The third, federated Synapse, sharing SFU 1: bob's home in the shared-SFU runs |
| `LIVEKIT_SERVICE_URL_3` | `http://localhost:6082` | The third homeserver's `lk-jwt`, in front of SFU 1 |
| `LIVEKIT_SFU_URL` / `_2` | `ws://localhost:7880` / `7890` | The SFUs' WebSocket URLs, pinned in MSC runs; each must equal its lk-jwt's `LIVEKIT_URL`, which `get_token` checks it against |
| `SLOT_ID` | `m.call#room` | MatrixRTC slot |
| `ALICE` / `ALICE_PW`, `BOB` / `BOB_PW` | *(auto-provisioned)* | Use pre-existing users instead of registering throwaways (for stacks with closed registration) |
| `INSECURE_TLS` | *(unset)* | set (any value) to accept self-signed certs on a remote TLS stack |
| `RUST_LOG` | `info` | tracing filter |

### Expected output (success)

```
[provision] registered alice-…
[provision] registered bob-…
[alice-…] logged in as @alice-…:synapse (device …)
[bob-…]   logged in as @bob-…:synapse   (device …)
[alice] created encrypted room !… , invited @bob-…:synapse
[bob]   joined room !…
[alice] room has 2 joined members
[bob]   room has 2 joined members
[alice] opened slot m.call#room
[alice-…] joined RTC session (membership …)
[bob-…]   joined RTC session (membership …)
[alice-…] connected to the SFU (per-participant frame E2EE enabled)
[bob-…]   connected to the SFU (per-participant frame E2EE enabled)
[alice] sees 2 members (sticky round-trip OK)
[bob]   sees 2 members (sticky round-trip OK)
[alice] publishing 440 Hz tone
[bob]   track subscribed from …
[bob]   wrote target/e2e/received-first-call.wav (… samples)
[bob]   440 Hz energy ratio: 0.9xx
[bob]   imported alice's per-participant media key: true
=== RESULT ===
…
END-TO-END TEST PASSED (with per-participant frame E2EE)
```

## Notes / troubleshooting

- **Benign log noise.** `matrix_sdk::latest_events…: Failed to deserialize the event`
  (`missing field slot_id`, `CallMemberEventContent` variant mismatch, `missing field
  m.call.id`) and `event_cache…: missing target event id from the redaction event`
  come from the SDK's room-preview builder failing to type legacy/RTC member events.
  They don't touch the sticky path. Quiet them with
  `RUST_LOG=matrix_sdk::latest_events=off,matrix_sdk::event_cache=off`.
- **macOS.** `build.rs` passes `-ObjC` to the linker for examples *and tests* so
  libwebrtc's Objective-C categories aren't dead-stripped (otherwise it aborts at
  runtime with `+[NSString stringForAbslStringView:]: unrecognized selector`). If
  that ever produces duplicate-symbol link errors, switch to `-force_load <libwebrtc.a>`.
- **`room … did not sync within 30s`** — the freshly created room (or `bob`'s
  invite) hasn't come down sliding sync yet; usually a transient re-run fixes it.
- **Registration 500 (`M_UNKNOWN` Internal Server Error) / requests hanging
  mid-test** — synapse's sqlite hit `disk I/O error` (check
  `make backend-logs`). Historically caused by the DB living on a Docker
  Desktop bind mount; it now lives in a named volume, so
  `make backend-down && make backend-up` gives a fresh homeserver. If you see
  this on a checkout that still bind-mounts `./data/synapse`, run
  `make backend-reset`. A wedged homeserver also explains a `leave timed out`
  teardown: RTC sends are bounded (15 s × 3 attempts) so they error out
  instead of hanging forever.
- **Stale `Cargo.lock`** resolving crates.io `matrix-sdk 0.18` → run
  `cargo update -p matrix-sdk`.

## Current limitations / follow-ups

- In the single-focus scenario media is **subscribe-only on the receiver**
  (only `alice` publishes; `bob` records) and verified over the raw LiveKit
  event stream. The two-foci scenario exercises both directions through the
  media API; migrating the single-focus scenario off the raw accessors (and
  deleting them) is the remaining step.
- `receive_encryption_key` fans a received key out to every session in the room
  (the MSC4143 key content carries no `slot_id`); exact for one slot per room.
- The dead-man's-switch delayed leave is a *plain* (non-sticky) delayed event, so
  crash cleanup currently relies on the join sticky's TTL rather than the disconnect
  superseding it — making the delayed leave sticky is a TODO.
