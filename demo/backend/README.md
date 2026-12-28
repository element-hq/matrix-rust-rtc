# Local MatrixRTC backend (Synapse + lk-jwt-service + LiveKit)

A self-contained docker-compose stack providing everything the Rust MatrixRTC
clients need — used by the `e2e_call` integration test on CI and for local
development:

- **Synapse** (`ghcr.io/element-hq/synapse:v1.161.0`) — homeserver with MSC4354
  (sticky events), MSC4140 (delayed events) and MSC4143 (`/rtc/transports`,
  advertising an `m.livekit` and a legacy `livekit` transport) enabled, rate
  limits disabled, open registration for throwaway test users.
- **lk-jwt-service** (`ghcr.io/element-hq/lk-jwt-service:sha-0c75df2`, its `main`
  until a release lets federated users publish) — the
  MatrixRTC authorisation service (MSC4195). One instance serves both: the
  legacy endpoints clients call directly (`/sfu/get`, `/get_token`, which
  every instance serves) and — because this one is registered with Synapse as
  an application service (`synapse/lk-jwt-appservice.yaml`; MSC4512 proxying,
  MSC4502 `is_joined`) — the C-S endpoints Synapse proxies to it:
  `/_matrix/client/unstable/io.element.msc4195/rtc/livekit/{get_token,delegate_delayed_leave}`.
- **LiveKit SFU** (`livekit/livekit-server:v1.10.1`), with webhooks to
  lk-jwt-service's `/sfu_webhook` — delegated delayed leaves are sent when the
  SFU reports a participant gone.

A second SFU pair (`livekit2`, `auth-service2`) comes with a second
homeserver, **`synapse2`** (C-S API on `localhost:8009`), federated with the
first. Synapse proxies `rtc/livekit` to one application service, and one
lk-jwt-service serves one SFU, so in MSC the second SFU's tokens come from
`synapse2`: `auth-service2` is its application service, and a `synapse` user's
request for that SFU is relayed to it over federation. `auth-service2`'s legacy
endpoints keep serving `synapse` users for the room-state runs.

A third homeserver, **`synapse3`** (C-S API on `localhost:8010`), shares the
*first* SFU. Its application service, `auth-service3` (`localhost:6082`), mints
tokens for SFU 1 as `auth-service` does. Prior to https://github.com/element-hq/lk-jwt-service/pull/295
(and after it has been removed again), a `synapse` user and a `synapse3` user
in one call publish on two foci whose tokens are for the same SFU room and
identity, which the shared-SFU e2e runs need.

No nginx, no TLS on the client side — this is the minimal
subset of [Element Call's dev backend](https://github.com/element-hq/element-call)
that the Rust e2e flow needs. Synapse's state (sqlite DB, media, signing key)
lives in a docker **named volume** — a bind mount corrupts sqlite on
macOS/Windows Docker Desktop (`disk I/O error`) — and is wiped by every
`make backend-down` (`docker compose down -v`), so each stack start is a fresh
homeserver. Only the TLS dev cert lives in `./data/tls/` (git-ignored);
`make backend-reset` wipes that too, plus any legacy `./data/synapse` from
older checkouts.

## Usage

```sh
make backend-up      # docker compose up -d --wait + readiness probe
make backend-logs    # follow logs
make backend-down    # tear down (incl. volumes)
```

or directly:

```sh
docker compose -f demo/backend/docker-compose.yml up -d --wait
./demo/backend/wait-ready.sh
```

Endpoints once up (all on `localhost` — do **not** expose these beyond it;
registration is open and the secrets are well-known dev values):

| Purpose                       | URL                     |
| ----------------------------- | ----------------------- |
| Synapse (client-server API)   | `http://localhost:8008` |
| RTC auth service (lk-jwt)     | `http://localhost:6080` |
| LiveKit SFU (WebSocket)       | `ws://localhost:7880`   |
| RTC auth service 2 (lk-jwt)   | `http://localhost:6081` |
| LiveKit SFU 2 (WebSocket)     | `ws://localhost:7890`   |
| Synapse 2 (client-server API) | `http://localhost:8009` |
| Synapse 3 (client-server API) | `http://localhost:8010` |
| RTC auth service 3, for SFU 1 | `http://localhost:6082` |

The second SFU + auth-service pair exists for MSC4195 **multi-SFU** scenarios
(each participant publishing on their own focus, e.g. the two-foci e2e test);
single-focus development can ignore it. The two SFUs are independent — same
dev key/secret, disjoint port ranges (UDP `50100-50200` vs `50300-50400`).

## Running the e2e call test against it

The integration test provisions its own throwaway users and defaults to the
endpoints above, so this is all it takes:

```sh
cargo test -p matrix-rtc-call-sdk --features matrix-sdk,testing --test e2e_call -- --ignored --nocapture
```

See [`crates/matrix-rtc-call-sdk/tests/E2E_CALL.md`](../../crates/matrix-rtc-call-sdk/tests/E2E_CALL.md).

## Why auth-service shares the SFU's network namespace

lk-jwt uses `LIVEKIT_URL` both as the SFU URL it returns to clients in
`/get_token` responses **and** as its own RoomService endpoint for creating the
room on the SFU, so a single URL has to work from the host and from inside the
container. Both join the network namespace of `sfu-net`, a container that
only holds it, which makes `ws://localhost:7880` do both: in-container it loops
back to the SFU directly, on the host it goes through the published port. That
is also why the port mappings, and the `livekit` hostname, live on `sfu-net`.
Holding the namespace apart lets the resilience tests stop the SFU while its
auth-service keeps relaying tokens. (Element Call's dev stack solves the same
problem with an nginx hostname that resolves on both sides — that arrives here
with the future TLS overlay.) `sfu2-net` does the same for the second pair.

## Why Synapse has a TLS listener (and why you never see it)

lk-jwt-service validates client OpenID tokens against Synapse's federation API
(`/_matrix/federation/v1/openid/userinfo`), and its federation client speaks
HTTPS only — `LIVEKIT_INSECURE_SKIP_VERIFY_TLS` skips certificate
*verification*, not TLS. So the one-shot `init-certs` service mints a
self-signed cert (into `./data/tls/`, generated not committed) and Synapse
serves federation over TLS on 8448. `server_name` is `synapse` — the compose
service name — so gomatrixserverlib's discovery fallback (`synapse:8448`)
resolves inside the compose network. `synapse2` does the same with its own
cert; the two homeservers federate without verifying certificates and allow
the compose network's private addresses. The port is not published to the host;
everything client-facing stays plain HTTP.

## Registering users and a room by hand

For the interactive examples (`join_and_record`, `connect` — or curl poking),
either use open registration:

```sh
curl -s -X POST http://localhost:8008/_matrix/client/v3/register \
  -H 'Content-Type: application/json' \
  -d '{"username": "alice", "password": "secret", "auth": {"type": "m.login.dummy"}}'
```

or the Synapse admin CLI (backed by `registration_shared_secret`, which also
keeps `/_synapse/admin/v1/register` available if open registration is ever
turned off):

```sh
docker compose -f demo/backend/docker-compose.yml exec synapse \
  register_new_matrix_user -u alice -p secret -a -c /cfg/homeserver.yaml http://localhost:8008
```

The `join_and_record` example additionally needs a room both users have
joined. With `alice` and `bob` registered as above:

```sh
TOKEN() { curl -s -X POST http://localhost:8008/_matrix/client/v3/login \
  -d "{\"type\": \"m.login.password\", \"user\": \"$1\", \"password\": \"secret\"}" | jq -r .access_token; }
ALICE=$(TOKEN alice); BOB=$(TOKEN bob)

# alice creates the room and invites bob (add "initial_state" for an encrypted room)
ROOM=$(curl -s -X POST "http://localhost:8008/_matrix/client/v3/createRoom?access_token=$ALICE" \
  -d '{"invite": ["@bob:synapse"]}' | jq -r .room_id)

# bob accepts
curl -s -X POST "http://localhost:8008/_matrix/client/v3/join/$ROOM?access_token=$BOB" -d '{}'
echo "ROOM_ID=$ROOM"
```

## Element Web / Element Call + TLS

Browser clients need TLS end to end, so testing against Element Call uses a
compose **overlay** — [`docker-compose.interop.yml`](./docker-compose.interop.yml),
applied with `-f docker-compose.yml -f docker-compose.interop.yml` (or
`make interop-up`). It adds nginx and Element Web (which ships Element Call
embedded), and grows `init-certs` into a local CA. The base file stays
HTTP-only and is not modified, so everything above keeps working unchanged.

See [INTEROP.md](./INTEROP.md).

## Troubleshooting

- **`up --wait` hangs on synapse** — `docker compose logs synapse`; a config
  parse error (e.g. an experimental flag renamed by a Synapse bump) shows up
  there. A Synapse *downgrade* also stops it: the named volume holds a newer
  schema — `make backend-down` first.
- **lk-jwt returns 500 on `/get_token`** — usually the federation hop:
  `docker compose logs auth-service` should show the OpenID lookup failing.
  Check that `./data/tls/` contains `synapse.crt`/`synapse.key` and that
  Synapse came up after `init-certs` completed.
- **Media never flows but signalling works** — ICE. The SFU advertises
  `127.0.0.1` (see `livekit/livekit.yaml`), which host-run clients reach via
  the published UDP range `50100-50200` with TCP `7881` as fallback.
