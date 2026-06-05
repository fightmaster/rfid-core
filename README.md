# rfid-core

Shared RFID ingest primitives for the chrono timing stack — the single source
of truth for reader TCP protocols. Extracted verbatim from rfid-hub's
`internal/tcp`, `internal/ingest` and `internal/telemetry` so that desktop and
server products stop duplicating parsers.

## Packages

- `tcp` — TCP listeners and protocol adapters (Feibot JSON stream with
  heartbeats, MyRace Nano, ChronoEvents board), ACK modes, backpressure-aware
  connection handling. Zero infrastructure dependencies: events go to any
  `ingest.Publisher`.
- `ingest` — the `Event` DTO (cross-system idempotency id
  `md5(board+epc+timeMs+ant)`), bounded `Pipeline`, concurrency limiter.
- `telemetry` — listener counters and Feibot heartbeat registry.

## Consumers

- **chrono-desk** — offline race-day desktop (publishes into SQLite).
- **rfid-hub** — on-site hub (publishes into Redis Streams). Migration:
  replace `internal/tcp|ingest|telemetry` imports with this module; the only
  API difference is that `tcp.NewListenerConfig(config.ListenerConfig, …)`
  stayed in the hub (it depends on the hub's env config).

## Toolchain floor

`go 1.24` — chrono-desk ships to a Big Sur MacBook and Go 1.25+ drops
macOS 11. Do not raise without checking chrono-desk's pin
(its CLAUDE.md, "Go pinned" section).
