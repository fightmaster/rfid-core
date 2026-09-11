# rfid-core

CI checks formatting only for tracked Go sources. Its `.cache` build/module
directories are excluded from Git status and from the formatting input; cached
third-party parser fixtures are not part of this module's quality gate.

Shared RFID ingest primitives for the chrono timing stack — the single source
of truth for reader TCP protocols. Originally extracted from rfid-hub, it now
also owns its bounded JSON framing, connection admission and shutdown/ACK
protections. Desktop and server consumers must not keep private parser copies.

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
- `edge` — owned observation v1 validation, encoding and scoped ACKs, independent
  of vendor reader formats and receiver storage/authorization.

## Consumers

- **chrono-desk** — offline race-day desktop (publishes into SQLite).
- **rfid-hub** — on-site hub (publishes into Redis Streams), with a narrow
  application adapter from environment configuration to `tcp.ListenerConfig`.
- **feibot-sidecar** — durable source capture/fan-out, including direct plate.
- **rfid-sync** — central edge validation/admission from Redis, without duplicating
  the codec. Application-specific source grants and SQL remain in that service.

## Reader transport v1

Task: CHR-ARC-003. Canonical contract:
`chrono-docs/contracts/reader-transport.md`.

- JSON objects/arrays are framed before decoding. Oversized or malformed input
  cannot accumulate an unbounded decoder buffer or nested recovery readers.
  The default frame limit is 10,240 bytes plus at most 65,536 bytes lookahead.
- `ListenerConfig.MaxConnections` defaults to 1,024 when non-positive. Rejected
  connections increment `ConnRejectedTotal`; slots return when handlers exit.
- Cancellation stops admission/reads and allows already admitted publication
  and ACK to drain for one 250 ms window per connection. Only successful
  publication receives a data ACK, in input order. Expiry closes the socket,
  including a blocked ACK write; an unconfirmed read remains retryable.
- The JSON/ID/OK/none and heartbeat wire formats, deterministic observation IDs
  and origin fields remain unchanged. Sink durability is defined by the
  consumer's `Publisher`, not by queue admission.
- `rfidcore.Version` and `ReaderTransportVersion` identify the actual embedded
  library in consumer diagnostics and are checked against release metadata.

## Unreleased raw-frame extension (CHR-SIDE-002)

`tcp.ListenerConfig.FrameHandler` reuses the same connection cap, deadlines and
framing for time-only reader input without fabricating a normalized Event. It
replaces Adapter/pipeline, requires `AckModeNone`, and is synchronous: commit the
raw capture before returning. A handler error stops the connection instead of
skipping failed persistence. The callback must honor cancellation and copy bytes
when retaining them. NDJSON is the default; `FrameJSONStream` enables the bounded
JSON stream framer. Native readers and their ACK contracts are unchanged.

`FrameBatchHandler` is an opt-in NDJSON-only alternative, mutually exclusive
with `FrameHandler`. It groups at most 100 already-buffered complete lines and
flushes before waiting for more bytes, so sparse input has no batching delay.
The callback persists the whole batch before returning; failure closes input
without ACK. Frame-size/connection limits and cancellation still apply. Each
frame counts separately in received/publish counters; publish duration measures
the batch. The transport owns no SQL or clock policy. Raw input still has no
pre-commit replay guarantee; batching does not strengthen that boundary.

The new source API is development-only until a new immutable module is released;
it does not change the installed v0.3.0. Canonical extension contract:
`chrono-docs/contracts/reader-transport.md`.

## Unreleased edge observation v1 (CHR-SIDE-002)

`edge.Encode/Decode/Validate` owns the stable normalized edge protocol, with
explicit event/session/origin and clock evidence. `tcp.EdgeAdapter` uses the
existing pipeline and returns a scoped `edge-v1 EVENT SESSION ID` ACK only after
Publisher success. It is opt-in; never replace native ports with this adapter.
The receiver Publisher must enforce event/session authorization, immutable
duplicate-content checks and metadata persistence. This library does not make
an old receiver automatically ready. Canonical contract is
`chrono-docs/contracts/edge-observation-v1.md`; the shared executable fixture is
`edge/testdata/observation-v1.json`.

The owned envelope bounds `origin_system` to 64 ASCII token bytes, matching the
existing origin-v1 receivers. Other ACK/origin tokens remain bounded to 96 bytes.
Validate this at the shared wire boundary, not after durable receiver acceptance.

`ingest.RFIDReadID` centralizes the unchanged Feibot TCP/CSV formula and is also
used by new antenna-aware plate sessions. `ingest.LegacyPlateReadID` is strictly
for preserving historical plate identity during import. Neither helper changes
existing native MyRace or Board behavior.

## Unreleased shared sender (CHR-SIDE-002)

`tcp.LineClient` provides shared single-owner sending for sidecar and the Desk
edge relay. It writes the caller's already-encoded immutable bytes plus one LF,
allows one in-flight frame, bounds ACK reads to 256 bytes, interrupts blocked
I/O on context cancellation and reconnects once on a stale reused connection.
Caller codecs select native `ok` or the source-scoped edge ACK; no parser or
storage is embedded in the sender. A missing/wrong/oversized ACK is an error,
not durable acceptance. Remote reply bodies are not included in errors.
This additive API is unpublished; native listener ports and limits are unchanged.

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

`0.4.1` is the prepared CHR-SIDE-002 release candidate in this branch. It includes
the existing main-branch CI cache isolation fix. The `v0.4.0` tag was published
to the GitHub mirror before GitLab rejected the divergent main-branch push;
that tag remains immutable and is superseded, not moved. Protocol contracts
are unchanged by this patch release.
It contains edge observation v1, bounded raw-frame/batch capture, shared identity
helpers and the shared line sender described above. Reader transport remains v1;
native formats/ports and the Go 1.24 floor are unchanged. Updating `VERSION`
and the embedded identity does not publish a module or enable field senders.
Receiver-first adoption and immutable dependency verification are required before
deployment. The installed `v0.3.0` release is not changed by these local sources.

`v0.3.0` unifies the Hub reader safeguards and preserves the core's NUL-address
validation and bounded cancellation. Both consumers pin this immutable module
release; no application data migration is required.

`v0.2.0` was the first canonical GitLab module release with observation-origin
v1 and deterministic TCP connection shutdown on context cancellation. The
GitHub-only `v0.1.x` tags remain historical and must not be used by new
consumers because their declared module path names the former host.

Every GitLab push runs formatting, unit, vet, static analysis, vulnerability,
race, SAST and secret-detection checks. A matching semantic tag additionally
publishes a source archive and verified `SHA256SUMS` as immutable CI artifacts.
