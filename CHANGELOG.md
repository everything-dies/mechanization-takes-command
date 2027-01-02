# Changelog

All notable releases of **Mechanization Takes Command (`mtc`)** are documented here.
See [COMPATIBILITY.md](COMPATIBILITY.md) for the `v0.x` versioning policy and `v1.0` graduation criteria.

## v0.21.0
*2027-01-02*

- Added single-command zero-dependency local dev loop `go tool mtc dev` (`cmd/mtc/dev.go`, `--dir`, `--interval`, `--once`, `--no-serve`, `--dry-run`) running deterministic `go generate ./...` → `mtc check --fail-on ERROR` → optional `cmd/migrate` → supervised `cmd/host` restart without external file-watcher dependencies.
- Added static AST secret-hygiene gate `UNSCOPED_ENV_ACCESS` (`ERROR` severity, tracked in the Trusted-Base Ledger and suppressible with a mandatory reason via `// mtc:allow unscoped_env <reason>`) banning direct `os.Getenv`, `os.LookupEnv`, `os.Environ`, and `syscall.Getenv` calls inside `features/**` packages (including import aliases).
- Packed unexported hot-path `factory` structs (`featureScope`, `featureMount`, `Consumer`, `trackedInput`) to eliminate interior boolean padding holes (`factory/layout_test.go`), paired with cache-line false-sharing elimination in `mtc-coalesce@v0.3.0` and `mtc-guard@v0.2.0` and flat-slab 4-way ILP `Model2VecEmbedder` + `CosineSimilarity` in `mtc-rag@v0.3.0`.
- Updated [`docs/PRIOR_ART.md`](docs/PRIOR_ART.md) to 30 credited sources across 7 domains.

## v0.20.0
*2027-01-02*

- Hardened `platform/repro/sanitize.go` with linear-time `strings.NewReplacer` rewriting (`slices.SortFunc` longest-first deterministic order) and a `maxWalkDepth` recursion guard, verified by adversarial DoS tests (`platform/repro/sanitize_dos_test.go`).
- Added a `v1.0.0` Graduation Readiness Checklist to [COMPATIBILITY.md](COMPATIBILITY.md), synced the architecture guide (`mtc.everything-dies.org`) to 12 satellites and 12 live blueprints, and published Article 03 (*Formal Assurance in Plain Go*).

## v0.19.4
*2027-01-02*

- Added `mtc_workspace_snapshot` tool and `mtc://workspace/snapshot` resource to `mtc mcp` (byte-deterministic shared architectural blackboard), synced MCP `serverInfo.version` to `cliVersion`, and published [`docs/PRIOR_ART.md`](docs/PRIOR_ART.md).

## v0.19.3
*2027-01-02*

- Added post-body-read `MaxAuthAge` freshness re-check across `Endpoint`, `FlowEndpoint`, and `AskEndpoint` (`factory/access.go`, `factory/auth_fresh_body_test.go`).
- Added pure-Go AST Spec-to-Code Transcription Lock (`specs/tla/transcription.lock`, `factory/transcription_test.go`) covering `DurableFlow.tla` and `OutboxRelay.tla`.
- Parallelized `.github/workflows/ci.yml` into 4 concurrent jobs (`lint`, `external-consumer`, `core-verify`, `parking-verify`), cutting CI wall time from ~21 min to ~11 min.

## v0.19.2
*2027-01-02*

- Added Gate 5 (`test-hygiene`) AST `time.Sleep` detector (`cmd/mtc/check_tests.go`), quantified hard-harness receipts in `mtc check`, and multi-agent `mtc init agent --detect` / `--agent` / `--uninstall` / `--dry-run`.

## v0.19.1
*2027-01-02*

- Added 6 PostgreSQL 17 AST migration lint rules (`VIEW_MISSING_SECURITY_INVOKER`, `DROP_CASCADE_TRAP`, `UNINDEXED_FOREIGN_KEY`, `MISSING_LOCK_TIMEOUT`, `UNIQUE_NULLABLE_WITHOUT_NOT_DISTINCT`, `ON_DELETE_CASCADE_AUDIT_RISK`).
- Added `platform.ErrDeferJob` relay deferral (`factory/relay.go`, `platform/postgres/outbox.go`) closing transient DB exhaustion surfaced by `mtc-sim` seed `12415809975600700580`.

## v0.19.0
*2027-01-01*

- Added first-class `go tool mtc export blood` OpenAPI 3.1 → Blood `0.0.30` client compiler (`cmd/mtc/export_blood.go`) and registered `grpc`, `rag`, and `sim` Circle 2 satellites in `mtc add`.

## v0.18.0
*2027-01-01*

- Added formal `DurableFlow.tla` / `DurableFlow.cfg` specification plus pure-Go exhaustive BFS model checker (60 reachable states, 554 transitions) and live PostgreSQL 17 `FlowEndpoint` trace validation (`factory/flow_model_test.go`) covering guard release, terminal absorption, expiry dominance, corrupt-state containment, and `ErrNewerStateVersion`.
- Added native Go fuzz proofs for zero-PII bug reproduction (`platform/repro/sanitize_fuzz_test.go`, `FuzzSanitizeNoRawPIILeak`) verifying zero raw PII leakage, case-insensitive header stripping, and RFC 4122 v4 UUID referential integrity across bodies, tables, queries, and URL paths.
- Added automated live PostgreSQL 17 zero-downtime expand-and-contract rolling-upgrade soak harness (`platform/postgres/rolling_upgrade_test.go`, `TestRollingUpgradeExpandContractSoak`) verifying concurrent `v1` + `v2` multi-tenant traffic under `FORCE ROW LEVEL SECURITY`, startup RLS catalog checks, and 1:1 outbox atomicity across live schema expansion and drain.
- Added `go tool mtc journey tla [--out <dir>]` (and legacy `-journey-tla`) compiling opt-in Business Journeys into byte-deterministic, TLC-runnable `.tla` and `.cfg` specifications (`internal/journey/tla.go`).
- Added `go tool mtc export fuzz [--out <file>]` (and legacy `-fuzz-harness`) generating deterministic native Go `Fuzz*` contract tests (`Validate` determinism, `Same` reflexivity, non-public `Authorize` fail-closed) from feature ASTs (`cmd/mtc/export_fuzz.go`).
- Registered the ninth official Circle 2 satellite `coalesce` (`github.com/everything-dies/mtc-coalesce@v0.1.0`) in `mtc add` for bounded per-tenant high-frequency write coalescing and atomic PG 17 batch flushes.
- Enhanced the interactive Anatomy X-Ray (`cmd/mtc/anatomy_ui.html`) with measured directional signal-flow pulses on Blast-Radius edges and a 4-phase signal conduit on Lens 5 Trace replay (`prefers-reduced-motion` compliant).

## v0.17.2
*2026-12-31*

- Hardened core bootstrap migration (`internal/migrations/00001_base.sql`) for managed PostgreSQL 17 providers (Neon, AWS RDS, Cloud SQL): non-superuser `CREATEROLE` owners automatically gain `GRANT service_contracts_owner TO current_user WITH SET TRUE` when lacking `SET` membership, avoiding manual pre-bootstrap SQL before `SET LOCAL ROLE service_contracts_owner`.
- Added live PostgreSQL 17 regression test `TestMigrateAsNonSuperuserCreatorRole` proving `postgres.Migrate` succeeds end-to-end as a `NOSUPERUSER CREATEROLE` role with `ADMIN OPTION, SET FALSE`.

## v0.17.1
*2026-12-31*

- Added `host.Settings.RegisterMetrics` (`func(metric.Meter) (func(context.Context) error, error)`) so Circle 2 satellites register OpenTelemetry meters onto the host's Prometheus `/metrics` exporter with clean shutdown unregistration.
- Added `host.Settings.OnPool` (`func(*pgxpool.Pool)`) so consumers can wire live database pool saturation (`pgxpool.Stat()`) into adaptive load-shedders such as `mtc-guard` without adding vendor types to core.
- Updated `cmd/mtc` CLI version reporting and [REFERENCE.md](REFERENCE.md) documentation.

## v0.17.0
*2026-12-31*

- Turned `cmd/mtc` into a discoverable, zero-dependency subcommand CLI (`mtc gen`, `mtc check`, `mtc init`, `mtc add`, `mtc audit`, `mtc lint`, `mtc anatomy`, `mtc export`, `mtc journey`, `mtc repro`, `mtc mcp`, `mtc version`, `mtc help`) with Levenshtein typo suggestions while preserving 100% backward compatibility with bare `go tool mtc` and all legacy flat flags.
- Added `mtc check` to run all four static gates (generated-only imports, architecture & Trusted-Base audit, zero-downtime PostgreSQL 17 migration lint, and opt-in Business Journeys) in one command (`--json`, `--fail-on`).
- Added `mtc add [satellite] [--dry-run]` to list or install any of the eight official Circle 2 satellites (`guard`, `auth`, `approvals`, `realtime`, `graphql`, `blob`, `kafka`, `pubsub`) and print its host wiring snippet.

## v0.16.0
*2026-12-31*

- Fused PostgreSQL `BEGIN` and `SELECT set_config('app.tenant', ..., true)` into a single wire round-trip for strict ASCII tenant IDs (cutting 1 full network RTT per transaction — raising parallel PG 17 read throughput from ~2,085 to ~3,226–3,747 req/s and serial write throughput by ~60%) with automatic 2-RTT parameterized fallback.
- Added a zero-map `platform.RequestLogger` fast path on `SlogLogger` plus pooled `WriteJSON` and `decodeJSONLimit` buffers (`BenchmarkStepsDispatchNoDB` drops to `44 allocs/op`).
- Exposed zero-hot-path-allocation `pgxpool` saturation metrics (`db_pool_acquired_connections`, `db_pool_idle_connections`, `db_pool_total_connections`, `db_pool_max_connections`, `db_pool_empty_acquires_total`, `db_pool_acquire_duration_seconds_total`) on `/metrics` for HPA/KEDA and Grafana.
- Paired with the Circle 2 [`mtc-guard`](https://github.com/everything-dies/mtc-guard) satellite for adaptive AIMD concurrency load-shedding and work-conserving per-tenant bulkheads.

## v0.15.0
*2026-12-31*

- Upgraded Sanitized Repro Bundles (`platform/repro`) with format-preserving RFC 4122 UUID HMAC pseudonymization, URL path-segment synchronization, and deterministic PostgreSQL 17 seed rehydration (`repro.WriteSQL`, `repro.Rehydrate`, `mtc repro sql` / `-repro-sql`) so backend and frontend engineers reproduce failing database and HTTP states from the same zero-PII bundle without production impersonation.
- Added a TLC-checked TLA+ specification and pure-Go exhaustive state-space / trace test for the transactional outbox (`specs/tla/OutboxRelay.tla`, `outbox/model_test.go` — 1,722 reachable states, 5,968 transitions).

## v0.14.0
*2026-12-31*

- Integrated opt-in Business Journeys (`journeys/<id>/<version>/journey.json`) directly into Anatomy (`mtc anatomy json` / `mtc anatomy diff`) and MCP (`mtc_blast_radius` affected journeys, `mtc_journey_diff`), surfacing broken delivery claims (`J004`), inescapable loops (`J003`), and removed recovery paths (`J006`) in PR diffs while keeping non-adopters byte-for-byte unchanged.

## v0.13.1
*2026-12-31*

- Updated the split-test baseline ledger after extracting vendor adapters out of core into standalone Circle 2 satellite modules.

## v0.13.0
*2026-12-31*

- **Breaking (adapter extraction):** Moved cloud blob storage, Kafka, and Pub/Sub adapters out of core into standalone Circle 2 modules (`mtc-blob`, `mtc-kafka`, `mtc-pubsub`), stripping cloud/broker SDKs from `go.mod`.
- Added `host.Settings.OpenFiles`, `OpenQueue`, and `OpenTopicSink` plug-in hooks so deployments install only the adapters they need; HTTP outbox sinks remain built in. See [examples/parking/cmd/host/main.go](examples/parking/cmd/host/main.go) for wiring.

## v0.12.0
*2026-12-31*

- Added a Trusted-Base / Escape-Hatch Ledger and transitive call-graph effect checks for transactional and pure contracts to `mtc audit`.
- Surfaced newly introduced contract effects as high-severity findings in Anatomy diffs.

## v0.11.1
*2026-12-31*

- Hardened output determinism (stable map ordering and scrubbed host paths) across MCP, Anatomy, and migration linting for reliable snapshot diffing and cache stability.

## v0.11.0
*2026-12-31*

- Added declarative step-up MFA contracts (`requireMFA`, `maxAuthAge`) enforced before transactions and idempotency replays, returning structured `403` `step_up_required` problems.
- Populated OIDC strength claims (`sid`, `amr`, `auth_time`) on `platform.Identity` (`SessionID`, `AuthMethods`, `AuthTime`, `HasMFA()`, `AuthFresh()`).
- Added the minimal `host.Settings.WrapHandler` hook for Circle 2 HTTP satellites (`mtc-auth`, `mtc-realtime`, `mtc-graphql`, `mtc-guard`).
- Added cookie-first BFF mode to the generated TypeScript client (`credentials: "include"`, optional `getToken`, and single-retry `onAuthChallenge` for step-up MFA) so frontends never store tokens in `localStorage`.

## v0.10.1
*2026-12-31*

- Preserved `trackedPrincipal` format for `FlowRun.Principal` during tracked flow execution.

## v0.10.0
*2026-12-31*

- Added Four-Eyes dual control (`distinctApprover`, `review.denyAgents`) on flow review gates.
- Added audited read-only delegation recording both human/delegated identities in mandatory access audits, plus opt-out enforcement via `denyDelegated`.
- Added Sanitized Repro Bundles (`platform/repro`) bridging backend captures and frontend debugging via `mtc repro serve` (local mock server) and `mtc repro ts` (zero-DB TypeScript fetch fixture).

## v0.9.1
*2026-12-30*

- Preserved flow feature scope during poll completion so `OnPollDone` can publish declared flow events inside the transition transaction.

## v0.9.0
*2026-12-30*

- Added contextual authorization (`"access": "contextual"` + `CheckAccess`), out-of-transaction durable access auditing (`postgres.NewAccessAuditor`, `accessAuditMandatory`), and `"denyAgents": true`.
- Added consumer-defined field classification (`mtc:"class=..."`, `store/classes.json`, `allowedClasses` / `maxClass`) with static cache-safety enforcement.
- Added opt-in Business Journeys (`journeys/<id>/<version>/journey.json`), diagnostics `J001`–`J006`, journey diffing, and role-filtered operator manuals.
- Added `"protocol": "adapter"` service handles and `SC_AGENT_JWT_ISSUERS` allowlisting.

## v0.8.1
*2026-12-30*

- Fixed consumer code generation with `agent_credentials` and `mtc init` `go:generate` wiring.

## v0.8.0
*2026-12-30*

- Hardened `platform/host` with `/livez`, DB-pinging `/readyz`, graceful `SC_DRAIN_DELAY`, internal `SC_OPS_ADDR`, `pgxpool` tuning knobs, and `postgres.NewAgents`.
- Added production deployment blueprints (`examples/deploy/`) and `mtc init` full-service scaffolding.

## v0.7.0
*2026-12-30*

- Added live-resolved scoped agent credentials (`platform.Agents`, `public.agent_credentials`) with accountable `OwnerID`, feature allowlists, and an instant cross-replica single-agent kill switch (`mtc_agent_revoked_rejections_total`).

## v0.6.0
*2026-12-30*

- Added built-in zero-dependency stdio MCP oracle (`mtc mcp`), consumer harness scaffolder (`mtc init agent`), `llms.txt`, and the installable `skills/mtc/SKILL.md` skill.

## v0.5.1
*2026-12-30*

- Added clickable repository source links (`--repo` / `-anatomy-repo`) to the interactive Anatomy X-Ray.

## v0.5.0
*2026-12-30*

- Added the zero-downtime PostgreSQL 17 migration linter (`mtc lint`) and deterministic zero-dependency TypeScript client generator (`mtc export ts-client`).

## v0.4.1
*2026-12-30*

- Tidied `examples/parking/go.mod` direct requirements for `cmd/loadtest`.

## v0.4.0
*2026-12-30*

- Added Anatomy PR diff gates (`mtc anatomy diff --fail-on HIGH`), live OTLP/Jaeger trace presets, and a real-socket PostgreSQL 17 load test harness (`examples/parking/cmd/loadtest`).

## v0.3.0
*2026-12-29*

- Added the compiler-emitted single-file interactive System Anatomy X-Ray (`mtc anatomy` / `mtc anatomy json`) with WebGL2 constellation, 5-column blast-radius explorer, Schema & FORCE RLS atlas, and static contention/forensic analysis.

## v0.2.0
*2026-12-29*

- Added zero-drift OpenAPI 3.1.0 generation (`mtc export openapi`), end-to-end OpenTelemetry W3C tracing & SDK tests, hot-path allocation reductions, native Go fuzz targets, and `mtc audit` / `mtc export graph`.

## v0.1.3
*2026-12-29*

- Reduced dispatch hot-path allocations, added native Go fuzz targets, and added `tools/verify-claims.sh`.

## v0.1.2
*2026-12-29*

- Fixed regional tracked multipart upload storage tenant scoping.

## v0.1.1
*2026-12-29*

- Added the Go benchmark suite, `testing.TB` support in `platform/storetest`, and the 1983 ZSFM 02 J-card README history.

## v0.1.0
*2026-12-28*

- Initial standalone release of the `mtc` core, compile-time code generator, AST transaction wall, PostgreSQL 17 `FORCE ROW LEVEL SECURITY` verification, and transactional River outbox runtime.
