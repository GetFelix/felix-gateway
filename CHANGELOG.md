# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

felix-gateway is pre-1.0: the scope file format and the library API may change
between minor versions. Version 1 of the browser protocol is frozen. Each
release notes the Felix version it was tested against.

## [Unreleased]

## [0.11.1] - 2026-12-24

### Changed
- Built on and tested against Felix 0.8.1: felix-client and felix-wire 0.8.1, and the dev stack runs the 0.8.1 images.

### Fixed
- A subscribe from an offset delivers a stream's history from Felix 0.8.0 and 0.8.1 brokers again (#89). 0.11.0 is built on a preview of the Felix 0.8 client: with these brokers it accepted such a subscribe and then lost records from the start of the history, or delivered nothing. Use 0.11.1 or later with Felix 0.8.

## [0.11.0] - 2026-12-13

### Changed
- Built on and tested against Felix 0.8.0-preview.3: felix-client and felix-wire 0.8.0-preview.3, and the dev stack runs the 0.8.0-preview.3 images. A 0.8 client and a 0.7 broker refuse each other at the handshake, so this release needs Felix 0.8 brokers and a 0.8 control plane. The browser protocol and the scope file format are unchanged.

## [0.10.1] - 2026-11-19

### Changed
- Built on and tested against Felix 0.7.3: felix-client and felix-wire 0.7.3, and the dev stack runs the 0.7.3 images. Idempotent producers resume about 8.5 s after a leader election without the control plane, instead of 18 to 36 s.

### Fixed
- `dev/up.sh` waits one broker heartbeat after the fleet accepts the `atomic_commit` finalize before it reports ready (#78). The tests no longer start against a broker that still refuses commits.

## [0.10.0] - 2026-11-19

### Added
- One gateway can serve several namespaces of its tenant (#70). List them with
  `namespaces = [...]` at the top of the scope file, and a `join` names one with
  `"namespace"`. The gateway refuses a namespace it does not list, and the
  session's Felix token is narrowed to the scope in that namespace, so Felix
  grants each person only the namespaces their roles reach. A scope file without
  `namespaces` serves `GATEWAY_NAMESPACE` only, as before.
- A publish resent after a reconnect is no longer appended twice (#74). With the
  `idempotent_publish` feature, a `join` names a `session` that the page keeps
  across reconnects and each `publish` carries a `seq`. The gateway publishes
  through Felix's idempotent producer and answers a resent `seq` it already
  acknowledged without sending it. The npm client's `publish` takes the `seq`.

### Changed
- Built on and tested against Felix 0.7.2: felix-client and felix-wire 0.7.2, and the dev stack runs the 0.7.2 images.

### Fixed
- A session that was already signed in can rejoin while the control plane is
  down (#73). The gateway keeps the Felix token the control plane issued for an
  ID token and scope, and reuses it only when the control plane cannot be
  reached (no connection, a timeout, or a 502, 503 or 504) and only until the
  earliest of the Felix token's expiry, the ID token's expiry and
  `GATEWAY_REJOIN_MAX_S` (default 900) after the control plane issued it. Any other join is refused at once instead of waiting for the control
  plane: control-plane requests now time out after 3 seconds to connect and 10
  in all. See "When the control plane is down" in docs/configuration.md.

## [0.9.0] - 2026-11-09

This release uses Felix 0.7.0 and needs a Felix 0.7 broker and control plane. It
builds on the `felix-client` and `felix-wire` 0.7.0 crates, where `Client` is
the cluster client. The browser protocol and the scope file format are
unchanged.

### Changed
- Built on and tested against Felix 0.7.0: felix-client and felix-wire 0.7.0, and the dev stack runs the 0.7.0 images.

### Fixed
- The release workflow now checks `changelog.d` in the tagged commit for leftover fragments, not the one on the branch it runs from.

## [0.8.0] - 2026-11-02

Tested against Felix 0.6.2. Four opt-in additions, each turned on by naming it
in the `features` of `join`:

- `cache_versions` lets a browser write or delete a cache entry only if nobody
  changed it since it read it.
- `past_end` answers a read or subscribe beyond the end of a log with a code
  and the log's tail.
- `principal` has `hello` tell a session who Felix knows it as.
- `time` finds a shard's offset for a wall-clock time.

`state_get` also takes a `shard`, under the `shards` feature from 0.7.0.
Sessions that do not ask for these features see no change.

### Added

- The `cache_versions` feature: `cache_value` carries the entry's version, and `cache_put_if` and `cache_delete_if` write only if the entry is absent or still at the version the browser read, answered with `cache_put_result` and `cache_delete_result`. `cacheGetVersioned`, `cachePutIf` and `cacheDeleteIf` in the browser client and its fake. Cache watches carry no versions yet; that needs a change in Felix (GetFelix/felix#1736) (#46).
- `state_get` takes a `shard` under the `shards` feature, and `state_value` echoes it. A browser no longer has to guess how a stream routes entity keys: the `as_of` and `version` it gets are offsets of the shard it named, which a `read` or `subscribe` on that shard understands (#45).
- The `past_end` feature: a `read` or a `subscribe` from an offset beyond the end of the log is answered with the code `past_end` and the log's `tail`, instead of a message to match (#45).
- The `principal` feature: `hello` names the session's Felix principal, the string `stamp_sender` writes in front of its records, so a page can tell its own records from the rest. The browser client's `Hello` has it as `principal` (#47).
- The `time` feature: `offset_for_time` answers, as an `offset` message, the first offset of a durable stream's shard appended at or after a time, so a browser can seek by wall-clock time in one lookup. It needs `subscribe` on the stream and shares the 4 requests a session may have waiting with `read` (#48).

### Fixed

- The join pattern in the protocol reference could hang a browser against a Felix 0.6.0 cluster: a `live` subscribe reports the raw log tail there, which can sit past a generation-start record that is never delivered. The reference now has a worked example and a runnable `catchUp` function for the join, takes the catch-up target from the replay's `subscribed`, says what `live_offset` promises, and notes that 0.6.1 and later report a tail a browser can wait for (#43).

### Changed

- The protocol reference says that `as_of` and `version` are offsets of the shard that answered, and that a `read` of `as_of` on that shard succeeds at once, barring a leader change (#45).
- Built on and tested against Felix 0.6.2: felix-client and felix-wire 0.6.2, and the dev stack runs the 0.6.2 images.

## [0.7.0] - 2026-10-23

Tested against Felix 0.6.0-preview.9. One opt-in addition: the `shards` feature
lets `subscribe` follow any shard of a stream. Sessions that do not ask for
`shards` see no change.

### Added

- The `shards` feature: `subscribe` takes an optional `shard`, so a browser can follow any shard of a stream, one slot per shard. `subscribed` and errors about the subscription echo it when named. A `subscribe` without it follows shard 0 as before (#34).

## [0.6.0] - 2026-10-17

Tested against Felix 0.6.0-preview.9. One opt-in addition: the `read` feature
reads a range of a durable stream's log without subscribing. Sessions that do
not ask for `read` see no change.

### Added

- The `read` feature: `read` answers one page of a durable stream's records between two offsets, without subscribing, as a `records` message. It needs `subscribe` on the stream (#29).

### Changed

- Built on and tested against Felix 0.6.0-preview.9.

## [0.5.0] - 2026-10-16

Tested against Felix 0.6.0-preview.7. Two opt-in additions: the `state`
feature reads the keys a Felix atomic commit writes, and a scope file resource
can be `shared` by every scope. Sessions that do not ask for `state`, and
scope files that do not say `shared`, see no change.

### Added

- The `state` feature: `state_get` reads a key of a stream's state, the keys a Felix atomic commit writes with its event, and answers its value, the offset of the commit that wrote it and the offset the answer is as of. It needs `subscribe` on the stream (#26).
- `shared = true` on a scope file resource: its name has no `{scope}`, and every scope reaches the same stream, cache or counter (#26).

## [0.4.0] - 2026-10-16

Tested against Felix 0.6.0-preview.7. Two optional protocol features for
game-shaped traffic: `binary_events` sends events as binary frames that carry
the gateway's receive and send times, and `slots` lets one connection hold
several subscriptions on a stream. Sessions that do not ask for them see no
change. A custom `BrowserConnection` must now implement `send_binary`.

### Added

- The `binary_events` feature: events arrive as binary WebSocket frames, a 40-byte header with the subscription, offset and the gateway's receive and send times, then the payload as published. No base64, and no JSON parse per event (#23).
- The `slots` feature: `subscribe` takes an optional `slot`, so one connection can hold a live subscription and a replay of the same stream at once (#23).
- `event_relay` in `GET /metrics`: per stream, the time from an event's arrival from Felix to its write to the WebSocket (#23).

### Changed

- `BrowserConnection` has a `send_binary` method for event frames. A custom transport must implement it (#23).

### Security
- rustls 0.23.46, which fixes RUSTSEC-2026-0346 to 0349 (TLS secrets in `Debug` output, a ServerHello downgrade to classical key exchange, ECH rejection, and unbounded brotli certificate decompression).

## [0.3.3] - 2026-10-11

Tested against Felix 0.6.0-preview.7. Shared connections open with a
connection-only broker token, so the gateway's principal needs only
`token.delegate` and no placeholder broker grant. Shared connections now need
Felix 0.6.0-preview.7 or later; per-session connections are unaffected.

### Changed

- Shared connections open with a connection-only broker token: the gateway
  exchanges for `{"audience": "felix-broker", "requested": [], "permissions":
  []}`, which Felix 0.6.0-preview.7 mints with no permissions for a principal
  holding `token.delegate`. The gateway's principal no longer needs a broker
  grant, and `dev/seed.mjs` no longer grants a placeholder `cache.read`. A
  control plane before preview.7 answers `403` `no permissions`; the gateway
  logs that as a setup error naming the version it needs, and joins answer
  `unavailable`. Upgrade Felix before the gateway, or keep the old grant
  until then (it does no harm). Built against Felix 0.6.0-preview.7, and
  `dev/` runs it.

## [0.3.2] - 2026-10-10

Tested against Felix 0.6.0-preview.5. A browser session whose network drops
without a close is now closed by a heartbeat timeout, which frees its
session-cap slot for a person rejoining.

### Fixed

- A session whose network drops without a close is now closed after 30
  seconds without a word from the browser, pong included, instead of when the
  operating system gives up on the connection minutes later. It no longer
  holds a `sessions_per_principal` slot meanwhile, so a person rejoining is
  not refused. The gateway already pinged every 5 seconds to measure
  `browser_rtt`; `GATEWAY_PING_INTERVAL_S` and `GATEWAY_PING_TIMEOUT_S` set
  both times, and 0 turns either off. `Config` has a new `heartbeat` field
  (#16).

## [0.3.1] - 2026-10-10

Tested against Felix 0.6.0-preview.5. With shared connections the gateway now
sends `actor_token` on the token exchange, which bound delegation needs: use
Felix 0.6.0-preview.5 or later. Against preview.5, gateway 0.3.0 and earlier
with shared connections need `FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS=true`
on the control plane; this release does not. Per-session connections are
unaffected.

### Changed

- With shared connections, the exchange of a browser's sign-in sends the
  gateway's control-plane token as the RFC 8693 `actor_token`, so the scope
  token is minted for the gateway (`may_act`). If the control plane refuses
  that token (403 with code `actor_refused`), the gateway retries once with a fresh one, then logs it as a
  setup error and answers `unavailable`. Felix 0.6.0-preview.4 ignores the
  field. Per-session connections are unchanged (#13).

## [0.3.0] - 2026-10-09

Built on Felix 0.6.0-preview.4, which this release is tested against. Sessions
can share a few Felix connections, each acting as its user with a token
delegated to the gateway; that needs Felix 0.6.0-preview.4, `token.delegate`
for the gateway's principal and a client certificate, and per-session
connections remain the default. Write limits are on by default, so a busy
session can now be refused writes it was allowed before; the defaults are
under "Write limits" in docs/configuration.md. A session that negotiates the
`rate_limited` feature gets that error code, with a retry time, when it is
refused.

### Added

- Shared connections: when `GATEWAY_FELIX_CREDENTIAL_FILE`,
  `GATEWAY_FELIX_CLIENT_CERT` and `GATEWAY_FELIX_CLIENT_KEY` are set, sessions
  share a few Felix connections (`GATEWAY_FELIX_SHARED_CONNECTIONS`, default
  4), each acting as its user with a token delegated to the gateway, and
  re-delegated at each refresh. Needs Felix 0.6.0-preview.4, `token.delegate`
  for the gateway's principal, and a client certificate issued to it. Setting
  only some of the three stops the gateway at startup. Per-session connections
  remain the default (#10).
- `Gateway::attach_shared`, which attaches an identity to a shared connection
  with given tokens (#10).
- `dev/up.sh` starts a second broker on port 5001 that asks for client
  certificates and binds tokens to them, with certificates for it and the
  gateway (#10).
- Write limits, set in the scope file's `[limits]` table: writes and bytes a
  second per session and per principal, each with a burst, a payload size
  limit per stream and cache, session caps per principal and per client
  address, and an optional per-alias write rate. They cover publishes, cache
  writes and deletes, counter adds and the leave beacon. A write over a rate
  is refused at once, never queued. `X-Forwarded-For` is used for the client
  address only with `trusted_proxies` set (#11).
- The `rate_limited` protocol feature: a session that asks for it gets the
  error code `rate_limited` with `retry_after_ms` for a refused write or join.
  Other sessions get the code they already know for that request (#11).
- `limits_refused` in `GET /metrics`, counting refusals by limit (#11).
- `felix-gateway-client`: `GatewayError.retryAfterMs` (#11).

### Changed

- The write limits are on by default: 50 writes and 256 KiB a second per
  session (bursts of 100 and 1 MiB), 100 writes and 512 KiB a second per
  principal (bursts of 200 and 2 MiB), payloads of at most 64 KiB, 8 sessions
  per principal and 32 per client address. A program embedding the library
  serves `Gateway::router()` with `into_make_service_with_connect_info` for
  the address cap to apply (#11).
- Built on felix-client and felix-wire 0.6.0-preview.4, and the dev stack runs
  the 0.6.0-preview.4 images (#10).
- `dev/up.sh` runs on Docker or Podman, and the docs show the Podman form.

## [0.2.0] - 2026-10-04

Moves to Felix 0.6.0-preview.2, which this release is tested against. Browsers
see two changes: a slow browser on a durable stream now gets every record,
late and in order, instead of a gap in offsets, and an expired cache entry
reaches watchers as a delete.

### Changed

- The write limits are on by default: 50 writes and 256 KiB a second per
  session (bursts of 100 and 1 MiB), 100 writes and 512 KiB a second per
  principal (bursts of 200 and 2 MiB), payloads of at most 64 KiB, 8 sessions
  per principal and 32 per client address. A program embedding the library
  serves `Gateway::router()` with `into_make_service_with_connect_info` for
  the address cap to apply (#11).
- Built on felix-client and felix-wire 0.6.0-preview.2, and the dev stack runs
  the `ghcr.io/getfelix` 0.6.0-preview.2 images.
- A browser that falls behind on a durable stream gets every record, late and
  in order, instead of a gap in offsets: Felix reports the drop and the
  gateway's subscription replays it from the log. If retention has passed the
  resume point the browser gets `trimmed`. In-memory streams still drop.
- An expired cache entry reaches watchers as a `cache_change` with a `null`
  payload, within about a second of its TTL, because Felix now writes a delete
  for it. `expires_in_ms` is still sent.

## [0.1.0] - 2026-10-03

The first release, extracted from Felix Canvas with its history. Tested
against Felix 0.6.0-preview.

### Added

- A WebSocket gateway that relays each browser session to Felix over QUIC,
  with a Felix connection per session authenticated by that session's own
  token.
- Sign-in through any OpenID Connect provider. The gateway exchanges each
  browser's ID token for a Felix token narrowed to one scope's resources and
  actions, so the broker refuses anything outside it.
- A scope file that names the scope's field and its streams, caches and
  counters by alias, with `optional` resources and `stamp_sender` streams.
- Stream publish and subscribe from an offset or from live, cache get, put,
  delete and watch with per-cache TTLs, counter adds, a slow-link throttle,
  and a beacon endpoint for a closing tab's cache delete.
- Protocol version 1 with negotiated features.
- Latency metrics for the browser and Felix legs at `/metrics`.
- The `felix-gateway` crate, with the library and the `felix-gateway` binary.
- The `ghcr.io/getfelix/felix-gateway` image for amd64 and arm64.
- The `felix-gateway-client` npm package: the browser client, and an in-memory
  fake of the gateway for tests.
