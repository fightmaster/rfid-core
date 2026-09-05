# Repository Guidelines

## Scope and structure

`rfid-core` is the shared Go module for reader TCP protocols, ingest event
identity, bounded pipelines and telemetry used by RFID Hub and Chrono Desk.
Packages are `tcp`, `ingest` and `telemetry`. Keep the module independent from
Redis, SQL, desktop UI and application configuration.

The current module is a reader/transport core. Do not place result ranking or
checkpoint projection here merely because a future shared `timing-core` is also
Go; the two modules have different responsibilities.

## Development and tests

- use the Go version declared in `go.mod` and keep the Chrono Desk macOS toolchain
  constraint in mind before raising it;
- format touched files with `gofmt`;
- run `go test ./...` after every change;
- for protocol, concurrency or listener changes also run `go vet ./...`,
  `go test -race ./...` and `go build ./...`;
- keep table-driven protocol/identity tests and add fixtures for payload changes;
- document any check that cannot run instead of silently skipping it.

## Contract discipline

- `ingest.Event` and deterministic IDs are cross-service contracts;
- changes must remain compatible with RFID Hub, Chrono Desk, Feibot sidecar and
  RUN5 deduplication;
- never turn duplicate observation delivery into an update of mutable judge
  state;
- keep exported APIs small and version breaking changes deliberately.

## Cross-project timing documentation

Canonical timing ecosystem architecture and shared contracts live in the sibling
`chrono-docs` repository (`/home/fightmaster/projects/chrono-docs` in the standard
workspace). Before changing observation identity, reader payloads, ingest
semantics, acknowledgement behavior or versioned fixtures:

1. read `chrono-docs/ARCHITECTURE.md`, the applicable ADR and contract;
2. declare `Docs-Impact: NONE|LOCAL|CROSS_PROJECT|OPERATIONAL|SECURITY`;
3. update `chrono-docs/contracts/registry.yaml` and the rollout matrix for a
   versioned cross-project change;
4. update code, tests and local implementation docs in the same commit;
5. keep old/new versions interoperable until all field clients are observed on
   the new contract.

Absence from a payload is never deletion of another producer's timing data.
Raw observations are immutable; correction is an explicit audited command.

## Commits

Use small focused commits with imperative English subjects. Do not commit
secrets, generated binaries or unrelated formatting.

## Central Task Workflow

- Before implementation, read `chrono-docs/CURRENT_STATE.md` and
  `chrono-docs/TODO.md`, then select or create a stable `CHR-<AREA>-NNN` task.
- `chrono-docs/TODO.md` is the only owner of open RUN5/Chrono work, priority,
  scope and acceptance. Local plans/checklists may hold implementation details
  and evidence only when linked to the central task ID.
- Add follow-up work discovered during implementation/review to the central
  TODO in the same change set. Remove completed tasks there and update current
  state/evidence; Git history remains the completion record.
- Commit/MR metadata must include `Task: CHR-...` or a justified
  `Task: NO-TASK`, together with the required `Docs-Impact` marker.
