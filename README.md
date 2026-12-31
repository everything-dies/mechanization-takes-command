# Mechanization Takes Command


**v0.17.0:** Turns `cmd/mtc` into a discoverable, zero-dependency subcommand CLI (`mtc gen`, `mtc check`, `mtc init`, `mtc add`, `mtc audit`, `mtc lint`, `mtc anatomy`, `mtc export`, `mtc journey`, `mtc repro`, `mtc mcp`, `mtc version`) while preserving 100% backward compatibility with every legacy flat flag (`-audit`, `-anatomy-json`, `-repro-sql`, etc.) and `//go:generate go tool mtc`. `mtc check` runs all static gates (generated-only imports, architecture/Trusted-Base audit, zero-downtime PG 17 migration lint, and opt-in journeys) in one command, and `mtc add <satellite>` installs any official Circle 2 satellite (`guard`, `auth`, `approvals`, `realtime`, `graphql`, `blob`, `kafka`, `pubsub`) and prints its wiring snippet.

**v0.16.0:** Fuses PostgreSQL `BEGIN` and `SELECT set_config('app.tenant', ..., true)` into a single wire round-trip for safe tenant IDs (cutting 1 full network RTT per transaction — raising parallel PG 17 read throughput from ~2,085 to ~3,226–3,747 req/s and serial write throughput by ~60%), adds a zero-map `platform.RequestLogger` fast path on `SlogLogger` plus pooled `WriteJSON`/`decodeJSONLimit` buffers (`BenchmarkStepsDispatchNoDB` drops to `44 allocs/op`), and exposes zero-hot-path-allocation `pgxpool` saturation metrics (`db_pool_*`) on `/metrics` for HPA/KEDA and Grafana. Paired with the new Circle 2 [`mtc-guard`](https://github.com/everything-dies/mtc-guard) satellite for adaptive concurrency load-shedding and work-conserving per-tenant bulkheads.

**v0.15.0:** Sanitized Repro Bundles (`platform/repro`) add format-preserving UUID pseudonymization, URL path-segment synchronization, and deterministic PostgreSQL 17 seed rehydration (`repro.WriteSQL`, `repro.Rehydrate`, `go tool mtc -repro-sql`) so backend and frontend engineers reproduce failing database and HTTP states from the same zero-PII bundle without production impersonation. Also adds a TLC-checked TLA+ specification and pure-Go exhaustive state-space / trace test for the transactional outbox (`specs/tla/OutboxRelay.tla`, `outbox/model_test.go` — 1,722 reachable states, 5,968 transitions).

**v0.14.0:** Opt-in Business Journeys (`journeys/<id>/<version>/journey.json`) integrate directly into Anatomy (`-anatomy-json` / `-anatomy-diff`) and MCP (`mtc_blast_radius` affected journeys, `mtc_journey_diff`), surfacing broken delivery claims (`J004`), inescapable loops (`J003`), and removed recovery paths (`J006`) in PR diffs while keeping non-adopters byte-for-byte unchanged.

**v0.13.0:** Core vendor adapters move to standalone modules. Configure `host.Settings.OpenFiles`, `OpenQueue`, and `OpenTopicSink` to install the adapters needed by a deployment; HTTP outbox sinks remain built in. See the [parking host](examples/parking/cmd/host/main.go) for wiring.

**v0.12.0:** Audit reports include a Trusted-Base / Escape-Hatch Ledger and transitive call-graph effect checks for transactional and pure contracts. Anatomy diffs surface new effects as high-severity findings.

**v0.11.0:** Declarative step-up MFA contracts (`requireMFA`, `maxAuthAge`) run before transactions and idempotency replays, returning structured `403` `step_up_required` problems. OIDC strength claims `sid`, `amr`, and `auth_time` populate `platform.Identity` (`SessionID`, `AuthMethods`, `AuthTime`, `HasMFA()`, `AuthFresh()`). The minimal `host.Settings.WrapHandler` hook extends HTTP handling for official satellites. Generated `-ts-client` clients support BFF cookies without `localStorage` through `credentials: "include"`, optional `getToken`, and an `onAuthChallenge` single-retry hook for step-up MFA.

**v0.10.0:** Flow reviews support Four-Eyes `distinctApprover` and `review.denyAgents`. Read-only delegation records both identities in mandatory access audits and can be blocked with `denyDelegated`. Sanitized Repro Bundles in `platform/repro` bridge backend captures and frontend debugging: use `go tool mtc -repro-serve bundle.json` for a local mock server or `go tool mtc -repro-ts bundle.json` for a TypeScript fetch fixture. Review the sanitization policy and output before sharing.
**mtc** is a contract-first Go backend framework. Each feature has a `feature.json` declaration and a `contracts.go` file of ordinary Go functions. Run `go tool mtc` to check their signatures and generate typed wiring in `zz_generated.go`. A missing contract gets a stub. A mismatched signature fails generation. Dispatch uses direct Go calls with zero reflection.

| Kind | Use it for |
| --- | --- |
| `http` | A request, from authorization through a typed response |
| `saga` | A sequence of external steps with compensation |
| `consumer` | Message handling with deduplication and retries |
| `projection` | An ordered read model built from events |
| `schedule` | Recurring work, sweeps and polling |
| `flow` | Durable work that waits for callbacks, events or deadlines |

## Official Satellite Ecosystem

The Three-Circle boundary keeps core lean, places specialized capabilities in independent satellite modules, and lets consumers compose the modules they need.

- [`github.com/everything-dies/mtc-approvals`](https://github.com/everything-dies/mtc-approvals) — dynamic per-tenant, multi-stage approval rules and a parallel-quorum engine, with a `DocumentStore` on `platform.Tx` and an optional PostgreSQL 17 `FORCE RLS` store.
- [`github.com/everything-dies/mtc-auth`](https://github.com/everything-dies/mtc-auth) — OIDC / OAuth 2.1 BFF with `__Host-` `HttpOnly` cookies, zero `localStorage`, single-flight refresh rotation with a reuse-detection family kill switch, step-up MFA, and a local development IdP.
- [`github.com/everything-dies/mtc-realtime`](https://github.com/everything-dies/mtc-realtime) — tenant-isolated WebSockets and SSE via `host.Settings.WrapHandler`, `platform.Tokens`, `Hub.SinkAdapter`, `Last-Event-ID` replay, backpressure eviction, and graceful drain.
- [`github.com/everything-dies/mtc-graphql`](https://github.com/everything-dies/mtc-graphql) — zero-drift GraphQL SDL generator (`-openapi` + `-anatomy-json` Compiler IR, `-check` CI gate) and in-process runtime gateway preserving `mtc` auth, step-up MFA, idempotency, and PostgreSQL 17 RLS.

- [`github.com/everything-dies/mtc-blob`](https://github.com/everything-dies/mtc-blob) — scoped blob storage.
- [`github.com/everything-dies/mtc-kafka`](https://github.com/everything-dies/mtc-kafka) — Kafka outbox sink.
- [`github.com/everything-dies/mtc-pubsub`](https://github.com/everything-dies/mtc-pubsub) — Pub/Sub outbox sink and pull queue.

## Where the transaction starts

Generated service clients live in `app.Services`. Transactional contracts receive a service-free `factory.Env`. Calling a generated client through that environment fails at compile time. For a tracked process that needs a remote result, declare both functions.

```go
func Prepare(ctx context.Context, services app.Services, input Input) (Prepared, error)
func Process(ctx context.Context, env factory.Env, input Input, prepared Prepared) error
```

`Prepare` runs before the transaction and can repeat after a crash. Use a stable idempotency key for remote writes. A consumer can use the same split with `Event` and `Handle`. Use a saga or flow when repeating the call would be unsafe.

The store targets PostgreSQL 17 with PostGIS 3.5. Core and application migrations have separate histories under one advisory lock. At startup the service checks forced row-level security and the policy definitions on tenant tables before serving traffic. Business writes and transactional outbox deliveries commit together. River runs the delivery jobs.

## Scoped Agent Credentials & Instant Kill Switch

Automated callers that authenticate with an `AgentID` on `platform.Identity` are resolved against the live `platform.Agents` registry (`Deps.Agents`) on every request — never trusting stale token claims:

- **Accountable owner & least privilege:** Every active agent credential (`platform.AgentCredentials`) must declare a non-empty `OwnerID` and receives its live `Tenant`, `Roles`, `Grants`, and optional `Features` allowlist from the registry. Requests fail closed (`403`) if `Deps.Agents` is nil, the agent is unregistered, `OwnerID` is empty, or the route's feature is outside `Features`.
- **Single-agent kill switch:** Setting `Active: false` (via `postgres.NewAgents(pool).Revoke(ctx, id)` in production or `fake.Agents.Revoke(id)` in tests) revokes that agent immediately across replicas on the next request (`403` + OpenTelemetry counter `mtc_agent_revoked_rejections_total`) without affecting its human `OwnerID` or sibling agents. `platform/host` wires `postgres.NewAgents(pool)` by default.
- **Audit & idempotency attribution:** Outbox audit records emit `actor: "agent:<id>"`, `agentId`, and `ownerId`, and idempotency keys are scoped to the agent principal (`identity.Principal()`). Human callers (`AgentID == ""`) incur zero additional allocations on the dispatch hot path.

## Authorization, classification and durable flows

- **Contextual access:** Set `"access": "contextual"` to require `CheckAccess` against current state. The runtime checks access again on `Once` replay hits and on flow and tracked status routes. `"denyAgents": true` blocks agent callers. `"accessAudit": true` records decisions; `"accessAuditMandatory": true` fails closed if recording fails. `postgres.NewAccessAuditor(pool)` records outside the business transaction, so denials and decisions survive rollback.
- **Field classification:** Tag fields with `mtc:"class=<name>"` and declare `allowedClasses` or an ordered `maxClass` in `feature.json`; generation checks the tagged fields and rejects shared caching when non-public classes or contextual access are allowed. The default classes are `public`, `internal`, `restricted`, and `secret`; consumers can define their own in `store/classes.json`.
- **Deferred work:** A flow's `Revalidate` checks authority before dispatch; a denial stops transmission. `OnPollDone` runs business writes and the transition in the same transaction, guarded against stale or expired runs.
- **Adapter handles:** A `services/<name>/service.json` with `"protocol": "adapter"` and `"interface"` names a Go interface injected into `app.Services`, without an HTTP or gRPC contract.
- **Agent token issuers:** `SC_AGENT_JWT_ISSUERS` optionally restricts verified agent token issuers. Agent identity requires both `token_use: "agent"` and a non-empty `agent_id`.

## Opt-in business journeys

Declare graphs in `journeys/<id>/<version>/journey.json`. The audit checks bindings against features, delivery sinks and restricted classes (diagnostics `J001`–`J006`). Human steps require an accountable owner; automated steps need no placeholder owners, deadlines or evidence. Confidence ranges from declared to externally confirmed.

```sh
go tool mtc -journeys-json
go tool mtc -journey-audit -fail-on ERROR
go tool mtc -journey-diff -diff-format md -fail-on ERROR base.json head.json
go tool mtc -journey-manual -journey-role operator
```

The read-only MCP tools `mtc_journeys` and `mtc_journey_audit`, and resource `mtc://journeys`, expose journey inspection. Consumers without a `journeys/` directory do not opt in.

## Quick start

From a checkout with Go 1.27.5, a C compiler and a disposable PostgreSQL 17 / PostGIS 3.5 server, run the following. Set `STORETEST_DATABASE_URL` privately to an administrative connection that can create roles and databases. With it unset, the test fixture starts a container through Docker.

```sh
export GOWORK=off GOTOOLCHAIN=local
go mod download
go mod tidy -diff
./tools/verify-consumer.sh
```

The [script](tools/verify-consumer.sh) packages this checkout as `v0.1.0-test` in a temporary file proxy. It uses a fresh module cache and the existing download cache for dependencies. The version is local to this test. The [starter](tools/testdata/minimal/) contains a migration, a sqlc query, one HTTP feature and its test.

Inside the empty application directory, with `repo` pointing to the checkout and the proxy configured, the script runs these commands without a `replace` directive.

```sh
core=github.com/everything-dies/mechanization-takes-command
version=v0.1.0-test
go mod init example.com/minimal-app
go mod edit -require="$core@$version" -tool="$core/cmd/mtc" -tool=github.com/sqlc-dev/sqlc/cmd/sqlc
go mod tidy
cp -R "$repo/tools/testdata/minimal/." .
GOFLAGS="-modcacherw -mod=mod" go generate ./...
go mod tidy
go build ./...
go test -count=1 -v .
```

[`generate.go`](tools/testdata/minimal/generate.go) runs the following stages in order.

```sh
go tool mtc -schema store
go tool sqlc generate -f store/sqlc.yaml
go tool mtc -tables store
go tool mtc
```

The first stage writes the matching core schema to `store/core-schema/`. Ignore that directory in Git. sqlc reads it alongside `store/migrations/`. The last two stages generate typed table handles and mount the feature.

The test applies migrations, starts the generated service and sends `POST /notes` over loopback. The handler inserts and reads a note. After HTTP 201 the test opens fresh transactions to check that the writer's tenant can read the committed row and a second tenant gets `ErrNotFound`.

## CLI, Inspection & Anatomy

Install globally (`go install github.com/everything-dies/mechanization-takes-command/cmd/mtc@latest`) or run pinned via `go tool mtc <command>`. Run `mtc help` for grouped commands and `mtc <command> -h` for command-specific flags; all legacy flat flags (`-audit`, `-anatomy-json`, `-repro-sql`, etc.) and bare `go tool mtc` remain supported:

```sh
go tool mtc check                         # all static gates in one shot (imports, audit, migrations, journeys)
go tool mtc gen                           # generate typed feature wiring (default when run with no args)
go tool mtc init example.com/my-service --dir ./my-service  # scaffold runnable service, Dockerfile, Compose, CI
go tool mtc init agent                    # scaffold consumer AGENTS.md and .mcp.json harness files (--force)
go tool mtc add                           # list official Circle 2 satellites (`mtc add guard` installs + prints wiring)
go tool mtc audit                         # static security, isolation, and Trusted-Base ledger (--json for CI)
go tool mtc lint                          # zero-downtime PostgreSQL 17 migration linter (--json, --fail-on)
go tool mtc export openapi                # OpenAPI 3.1.0 JSON (`ts-client`, `graph`, `slots` also available)
go tool mtc anatomy > anatomy.html        # interactive HTML X-Ray (`anatomy json`, `anatomy diff --fail-on HIGH base.json head.json`)
go tool mtc journey audit --fail-on ERROR # opt-in Business Journeys (`json`, `diff`, `manual --role operator`)
go tool mtc repro sql bundle.json         # PG 17 seed SQL (`repro ts`, `repro serve --addr 127.0.0.1:8089`)
go tool mtc mcp                           # built-in read/inspect/verify stdio MCP oracle (JSON-RPC 2.0)
```

Add `--repo https://github.com/org/repo/blob/main` (or legacy `-anatomy-repo`) to `mtc anatomy` / `mtc anatomy json` to include clickable source links.

The single-file `-anatomy` output embeds a WebGL2 instanced constellation (with Canvas2D fallback), 5-column blast-radius explorer, Schema & FORCE RLS atlas, static contention & forensic heatmap (lock-order deadlock cycles, Tarjan SCC cyclic FKs, SSI contention, unindexed FKs, flow-guard collisions), embedded OpenAPI 3.1 workbench, interactive 4-phase request & OpenTelemetry span waterfall (with OTLP/Jaeger JSON import and optional `-anatomy-trace` presets), and client-side snapshot diffing via deterministic SHA-256 node/edge fingerprints.

## Why Contracts: Empirical Harness Experiment

`mtc` was shaped by a series of benchmark batches testing whether moving service invariants into compile-time contracts helps coding agents across four capability tiers — from small local models up to flagship frontier models — under identical budgets and hidden test suites.

### 1. Counted Repeat — Middle Local Models (20B & 30B, pre-registered `repeat-2026-12-16`)

126 valid runs across two local models (20B and 30B parameters, 3 seeded repeats, 250 steps / 3,600s cap, \$7.56 total GPU cost on rented pods):

| Way | Setup | Full passes (4 shared tasks) | 20B cost / pass | 30B cost / pass |
| --- | --- | ---: | ---: | ---: |
| **Way 0** | Plain Go, team rules, tested policy kit, 4 examples | **4 / 24** (16.7%) | \$0.068 (4/12) | no pass (0/12) |
| **Way B+** | Contracts, generated wiring, reference, compiler checks, repair loop | **23 / 24** (95.8%) | \$0.022 (12/12) | \$0.050 (11/12) |
| **Way H** | Way B+ plus heavy slot-by-slot custom edit tools | **18 / 24** (75.0%) | \$0.019 (8/12) | \$0.022 (10/12) |

Bootstrap 95% CI for `Way B+` minus `Way 0` across the four shared tasks (`sagas-2`, `views-2`, `delivery-2`, `idempotency-2`): **`+0.792` (`[+0.667, +0.917]`)**, run-level permutation **`p = 0.00001`**.

### 2. Across All Four Model Tiers (shared 4 tasks = 46 checks; single-run pilots outside the counted repeat)

| Model tier | Way 0 (Plain Go) | Way B+ (Contracts + Wiring + Loop) | Measured shift (`B+` vs `0`) |
| --- | --- | --- | --- |
| **Small local (14B)** | `0/4` (`0/46` checks) | `0/4` (`2–3/46` checks; `Way H` `14/46`) | Floor — hallucinates symbols outside the framework |
| **Middle local (20B & 30B, counted)** | `4/24` (16.7%) · \$0.068/pass (20B) | `23/24` (95.8%) · \$0.022–\$0.050/pass | **+79.2 pts pass rate** (matches frontier accuracy only with contracts) |
| **Everyday commercial (2 daily-use models)** | `4/4` (`46/46`) · \$0.83–\$0.89 · `803–1,191` lines · `4.3–12.1 min` | `4/4` (`46/46`) · \$0.45–\$0.48 · `213–261` lines · `3.2–6.6 min` | Same pass rate; **42–49% cheaper**, **3.8–4.6× fewer lines to review**, faster *(prose harness Way A dropped to `11/46` and `45/46`)* |
| **Frontier commercial (2 flagship models)** | `4/4` (`46/46`) · `1.49M–2.54M` tokens · `9.6–25.8 min` · up to \$9.77 | `4/4` (`46/46`) · `0.42M–1.06M` tokens · `4.6–5.2 min` · \$0.92–\$2.20 | Same pass rate; **2.4–3.5× fewer tokens**, up to **5× faster**, up to **4.4× cheaper** |

**Honest limits (equally important):**
- **Harder cross-feature / upgrade / crash tasks (`handoffs-1`, `upgrades-1`, `hazards-2`):** No way finished a full pass with local 20B/30B models (`0/54`), though `Way B+` passed **66.7%–77.1%** of hidden checks versus **0.0%–12.6%** for plain Go. On the everyday commercial pilot, both `Way 0` and `Way B+` passed `6/6` within 8% cost (\$0.605 vs \$0.646), with `Way B+` leaving **1.7× fewer lines** (`709–799` vs `1,325–1,346`).
- **Uncounted commercial tiers:** Only the middle local-model repeat (126 runs) was pre-registered and multi-seed; the 14B, everyday, and frontier batches were single-run pilots (one run per cell). Ultra-cheap small commercial tiers (e.g., sub-everyday mini/haiku tiers) were not benchmarked in these batches.
- **Why `go tool mtc -mcp` is read/inspect-only:** `Way H` used ~3× fewer input tokens (`7.0M` vs `24.0M`) on shared tasks but scored *worse* than normal file editing inside `Way B+` (`18/24` vs `23/24`). Heavy custom edit harnesses get in the way; let agents edit ordinary Go files and query the compiler for structure, blast radius, and verification.

## Agent Onboarding, Skill & Built-in MCP Oracle

Everything that made `Way B+` effective is packaged directly into the repository with zero extra daemons:

- **One-URL onboarding (`llms.txt`):** Point any coding agent at `https://everything-dies.github.io/mechanization-takes-command/llms.txt` (or [llms.txt](llms.txt)) for a concise map into [REFERENCE.md](REFERENCE.md), CLI flags, and the 5-step contract loop.
- **Installable agent skill:** [skills/mtc/SKILL.md](skills/mtc/SKILL.md) can be installed via `npx skills add everything-dies/mechanization-takes-command` for progressive-disclosure guidance across all six contract kinds.
- **Consumer harness bootstrapper:** Run `go tool mtc -init-agent` inside any consumer module to scaffold `AGENTS.md` (routing table + repair loop) and `.mcp.json`.
- **Built-in stdio MCP oracle:** `go tool mtc -mcp` runs a zero-dependency JSON-RPC 2.0 server over stdio exposing read/inspect/verify tools (`mtc_audit`, `mtc_lint_migrations`, `mtc_blast_radius`, `mtc_forensics`, `mtc_slots`, `mtc_anatomy_diff`) and live resources (`mtc://audit`, `mtc://forensics`).
- **PR Architecture Gate workflow:** Copy [examples/ci/mtc-pr-gate.yml](examples/ci/mtc-pr-gate.yml) into `.github/workflows/` to automatically post a sticky PR comment with `go tool mtc -anatomy-diff`, `-lint-migrations`, and `-audit`, and fail merges introducing `HIGH`/`CRITICAL` forensic regressions or `ERROR`-level migration hazards.

For a larger external reference consumer built on the published module with zero `replace` directives, see [`fernandocamargo/hotel-twin`](https://github.com/fernandocamargo/hotel-twin) (229 endpoints, 80 PostgreSQL 17 tables) and its [live compiler-emitted WebGL2 System Anatomy X-Ray](https://fernandocamargo.github.io/hotel-twin/) (also serving live [`openapi.json`](https://fernandocamargo.github.io/hotel-twin/openapi.json) and [`client.ts`](https://fernandocamargo.github.io/hotel-twin/client.ts)).

For end-to-end TCP HTTP/1.1 + PostgreSQL 17 + River outbox load testing and live OTLP trace capture against the parking example, or to verify all architectural, forced-RLS, crash-recovery, and dispatch benchmark claims in one script:

```sh
./tools/verify-claims.sh
(cd examples/parking && go run ./cmd/loadtest -duration 5s -concurrency 16 -otlp-out trace.json)
```

## Deployment & Production Host

Every `mtc` service compiles to two minimal static binaries — `/app/host` (`host.Main`) and `/app/migrate` (`host.MigrateMain`) — backed by PostgreSQL 17 + PostGIS 3.5 with River embedded in-process:

- **Probes, drain & metrics:** `platform/host` serves `GET /livez` and DB-pinging `GET /readyz`, honors `SC_DRAIN_DELAY` after flipping `/readyz` to `503` on `SIGTERM` (no shell needed in distroless), wires OpenTelemetry `Meter` and `Tracer` with zero extra dependencies, exposes `/livez`, `/readyz`, and Prometheus `/metrics` on a dedicated internal `SC_OPS_ADDR`, and supports `pgxpool` knobs (`SC_DB_MAX_CONNS`, `SC_DB_MIN_CONNS`, `SC_DB_MAX_CONN_LIFETIME`).
- **One-command local stack:** Run `docker compose -f examples/parking/docker-compose.yml up --build` to boot PostGIS 17, least-privilege RLS role initialization, pre-start migration, a local dev-only JWKS issuer, and the parking host (`:8080` API, `:9090` ops/metrics).
- **Production blueprints & stability contract:** See [examples/deploy/README.md](examples/deploy/README.md) (hardened non-root distroless `Dockerfile`, Kubernetes pre-deploy `migrate` Job, `Deployment`, `PodDisruptionBudget`, and multi-arch SBOM/provenance CI/CD pipeline) and [COMPATIBILITY.md](COMPATIBILITY.md) (`v0.x` policy and `v1.0` graduation criteria).

## Working in this repository

See the [contract reference](REFERENCE.md) for signatures and the [city parking service](examples/parking/) for a complete application. Its module path is `example.com/parking` so Go enforces the same `internal` boundary as for an external consumer. Its local replacement points to this checkout.

```sh
export GOWORK=off GOTOOLCHAIN=local
go mod download
go -C tools/proto tool buf --version
go -C examples/parking mod download
go mod tidy -diff
go -C examples/parking mod tidy -diff
./verify.sh
./examples/parking/verify.sh
./tools/verify-consumer.sh
./lint.sh
```

Each module checks generation, builds, runs vet and tests with the race detector. The [test ledger](tools/split-test-ledger.txt) records the baseline by package. Lint runs across both modules.

## Merzbow — *Mechanization Takes Command*

[![Merzbow — Mechanization Takes Command (1983 ZSF Produkt ZSFM 02 C-90 cassette J-card)](docs/mechanization-takes-command-1983-jcard.jpg)](https://www.youtube.com/watch?v=QXr6IFam7Ec)

The project takes its name from **Merzbow** (Masami Akita)’s 1983 C-90 cassette album ***Mechanization Takes Command*** (`ZSFM 02`, click the J-card above to listen on YouTube), originally released on his Tokyo imprint **ZSF Produkt** and later [reissued as a 2CD edition by Old Europa Cafe (OECD 336, 2024)](https://www.soundohm.com/product/mechanization-takes-comma).

Recorded before Merzbow’s later harsh-noise-wall era, the tape sits in his early industrial period — constructed from mechanical tape loops, scraped metal percussion, processed radio fragments, and churning analog feedback. Akita borrowed the title from architectural historian Sigfried Giedion’s 1948 book *Mechanization Takes Command: A Contribution to Anonymous History*, a study of how standardized machinery quietly took over repetitive craft and assembly work.

That idea is the whole point of `mtc`: hand the anonymous, failure-prone plumbing — routing, tenant isolation, transaction boundaries, outbox delivery, retries, and durable state machines — over to a deterministic machine, so the people writing a service only author the contracts that matter.

The code is licensed under [Apache-2.0](LICENSE). The repository license does not cover the album artwork.
