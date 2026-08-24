# rfid-core

Shared RFID ingest primitives for the chrono timing stack — the single source
of truth for reader TCP protocols. Extracted verbatim from rfid-hub's
`internal/tcp`, `internal/ingest` and `internal/telemetry` so that desktop and
server products stop duplicating parsers.

Canonical Go module path: `gitlab.com/fightmaster1/rfid-core`. Consumers must
pin an immutable semantic tag; local `replace ../rfid-core` directives are for
unreleased development only and must not be used by release builds.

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

## Observation origin envelope

`ingest.Event` supports additive origin metadata for the cross-project timing
contract:

- `observation_version` — currently `1` (`ObservationVersion1`);
- `capture_source_id` — stable physical/logical capture source;
- `origin_system` — producer family such as `stopwatch`, `rfid-hub` or
  `chrono-desk`;
- `origin_instance_id` — stable installation/device instance;
- `origin_sequence` — optional monotonic local journal sequence.

All fields use `omitempty`. A legacy event therefore keeps its old JSON shape,
and mixed-version consumers may ignore the new keys. Origin metadata never
participates in deterministic observation ID generation: retries and alternate
delivery paths must retain the same `id`.

`origin_sequence` remains optional while direct reader/hub producers migrate.
It is required by higher-level contracts once a producer claims durable outbound
journal semantics.

## Release

`v0.2.0` is the first canonical GitLab module release with observation-origin
v1 and deterministic TCP connection shutdown on context cancellation. The
GitHub-only `v0.1.x` tags remain historical and must not be used by new
consumers because their declared module path names the former host.

Every GitLab push runs formatting, unit, vet, static analysis, vulnerability,
race, SAST and secret-detection checks. A matching semantic tag additionally
publishes a source archive and verified `SHA256SUMS` as immutable CI artifacts.
