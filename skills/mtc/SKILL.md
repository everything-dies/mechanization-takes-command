---
name: mtc

**v0.10.0:** Flow reviews support Four-Eyes `distinctApprover` and `review.denyAgents`. Read-only delegation records both identities in mandatory access audits and can be blocked with `denyDelegated`. Sanitized Repro Bundles in `platform/repro` bridge backend captures and frontend debugging: use `go tool mtc -repro-serve bundle.json` for a local mock server or `go tool mtc -repro-ts bundle.json` for a TypeScript fetch fixture. Review the sanitization policy and output before sharing.
description: Build, modify, audit, and verify contract-bound Go + PostgreSQL 17 backend features using Mechanization Takes Command (mtc). Use when authoring feature.json/contracts.go, adding migrations, debugging AST guardrails, or inspecting blast radius and forensics.
---

# Mechanization Takes Command (mtc) Skill

This skill guides coding agents through building, modifying, auditing, and verifying backend features using the contract-first `mtc` framework.

## 1. Core Architecture: You Write Decisions, The Build Writes Plumbing

`mtc` eliminates runtime reflection and boilerplate wiring. Each feature declares what it is in `feature.json`, implements pure Go decision functions in `contracts.go`, and receives deterministic compile-time wiring in `zz_generated.go`.

- **Zero Reflection:** Handlers, routers, database queries, and workers are compiled Go calls.
- **Tenant Isolation:** PostgreSQL 17 forced row-level security (RLS) ensures tenant boundaries at the database engine level.
- **Transactional Outbox:** Business writes and outbox events commit together in the same transaction; River workers process deliveries.
- **Compile-Time AST Guardrails:** The generator inspects author ASTs and stops the build on forbidden imports or unsafe operations.

## 2. The 3-File Feature Contract & Way B+ Workflow

Every feature resides in `features/<name>/`:

| File | Author | Role |
|---|---|---|
| `feature.json` | Team / Spec | Contract declaration: kind, route/topic, roles, invariants, and work mode. |
| `contracts.go` | Agent | Business decision functions and data models (`Input`, `Output`, etc.). |
| `zz_generated.go` | `go tool mtc` | Wiring, parameter extraction, transaction management, and dispatch. **Never edit this file.** |

### The 5-Step Execution Loop

1. **Read `feature.json`:** Identify the contract `kind`, HTTP route or queue topic, authorization roles, and work mode.
2. **Run `go generate ./...`:**
   - If `contracts.go` does not exist, `mtc` stubs it with exact signatures and decision comments.
   - If signatures are wrong, `mtc` reports the exact function names and signatures required.
3. **Author decisions in `contracts.go`:** Declare input/output models and implement pure decision functions.
4. **Build & Test:**
   ```sh
   go generate ./... && go build ./... && go test -race ./features/<name>/
   ```
5. **Audit & Lint:**
   ```sh
   go tool mtc -audit
   go tool mtc -lint-migrations -fail-on ERROR
   ```

## 3. When to Use Each of the 6 Contract Kinds

Consult `REFERENCE.md` for specific function signatures:

| Kind | Use Case | Key Functions |
|---|---|---|
| `http` | Synchronous endpoints (REST / RPC / file transfer) | `Validate`, `Authorize`, `Same` (idempotency), `Steps` / `Apply` / `Claim` / `Process`, `Row` (list) |
| `saga` | Multi-step distributed transactions with compensation | `Begin`, step functions (`Call*`), undo functions (`Undo*`), `Finish` |
| `consumer` | Asynchronous message processing with deduplication | `Event`, `Identify`, `Handle`, dead-letter routing on poison messages |
| `projection` | Ordered, sequenced read models built from domain events | `Order`, `Project` |
| `schedule` | Recurring sweeps, cron jobs, and polling routines | `Sweep`, `Poll` |
| `flow` / custom | Long-running durable state machines with external callbacks | `Trigger`, `HandleCallback`, `Resume`, `Guard` |

### Progressive-Disclosure Routing into `REFERENCE.md`

- **HTTP endpoints:** Read Part 1, then Part 2.
- **Sagas:** Read Part 1, then Part 3.
- **Consumers:** Read Part 1, then Part 4.
- **Projections:** Read Part 1, then Part 5.
- **Custom contracts / flows:** Read Part 1, then Part 6.
- **Schedules & sweeps:** Read Part 1, then Part 7.

## 4. The Compile-Time AST Wall

The `mtc` generator inspects author code in `features/`, `lib/`, and `services/` and immediately rejects forbidden patterns:

- **Forbidden Imports:** Do not import `database/sql`, `github.com/jackc/pgx`, `net/http`, or direct third-party service constructors.
- **Wall Clock:** Do not call `time.Now()` or `time.Sleep()`. Use `env.Clock.Now()` or `services.Clock`.
- **Transactions:** Do not open raw transactions or call `platform.Scoped`. All transactions provided through `env.Tx` are pre-scoped to the caller's tenant.
- **Locking:** Do not call `tx.Lock`. Declare `"work": "claim"` in `feature.json`.
- **Publishing:** Do not call `Queue.Publish`. Use `env.Publish(topic, body)` to stage outbox events within the current transaction.
- **Relational Operations:** Import `store/tables` and interact through typed handles:
  - `tables.<Model>.Get(ctx, tx, id)`
  - `tables.<Model>.Find(ctx, tx, filter, order...)`
  - `tables.<Model>.Put(ctx, tx, row, expected)`
  - `tables.<Model>.Replace(ctx, tx, filter, rows)`
  - `tables.<Model>.Delete(ctx, tx, id)` / `DeleteWhere(ctx, tx, filter)`
- **External Services:** Remote clients are grouped in `app.Services` and accessible to non-transactional phases (`Prepare`, `Ask`, `Optional`, saga steps). Transactional contracts take `factory.Env` with no service handles.

### Contextual authorization and flow completion

- Declare `"access": "contextual"` and implement `CheckAccess(ctx context.Context, env factory.ReadEnv, caller platform.Identity, req factory.AccessRequest) (factory.AccessDecision, error)`. It checks live authority, including `Once` replay hits, flow status/decide, and tracked status.
- Use `"accessAudit": true` to record decisions and `"accessAuditMandatory": true` to fail closed if recording fails. The host supplies `postgres.NewAccessAuditor(pool)`, which writes outside the business transaction. `"denyAgents": true` blocks agent callers.
- Tag fields `mtc:"class=<name>"`; `allowedClasses` or ordered `maxClass` limits what a feature may expose. The defaults are `public`, `internal`, `restricted`, `secret`; optional `store/classes.json` defines `classes`, `defaultAllowed`, `publicClass`, and `restricted`. Shared caching is rejected for contextual access or non-public classes.
- Flow `Revalidate(ctx context.Context, env factory.ReadEnv, state State) (factory.AccessDecision, error)` runs before deferred dispatch. `OnPollDone(ctx context.Context, env factory.Env, state State, result Result) error` commits business writes with the guarded transition and outbox.
- `factory.ProblemError` produces structured problem responses. Set `SC_AGENT_JWT_ISSUERS` to restrict verified agent token issuers.
- For a host-injected interface in `app.Services`, declare `"protocol": "adapter"` and `"interface"` in `services/<name>/service.json`.

### Opt-in journeys

Declare graphs at `journeys/<id>/<version>/journey.json`. Human steps require an accountable owner; automated steps need no placeholder owner, deadline or evidence. Audit bindings, sinks and restricted classes with `go tool mtc -journey-audit -fail-on ERROR`; emit snapshots with `-journeys-json`, compare them with `-journey-diff -diff-format md -fail-on ERROR <base> <head>` (`json` is also supported), and render manuals with `-journey-manual -journey-role <role>`. MCP provides read-only `mtc_journeys`, `mtc_journey_audit` and `mtc://journeys`. See `REFERENCE.md` for diagnostics and confidence levels.

## 5. Zero-Downtime PostgreSQL 17 Migrations (`-lint-migrations`)

Run `go tool mtc -lint-migrations -fail-on ERROR` to ensure all SQL migrations under `store/migrations/` satisfy zero-downtime rules:

- **No Unsafe Columns:** Never add a `NOT NULL` column without a `DEFAULT` to an existing table (triggers an exclusive table rewrite).
- **Indexed Foreign Keys:** Every foreign key column must have a supporting index to avoid table-level locks during cascade operations.
- **Concurrent Indexes:** Never create indexes without `CONCURRENTLY` on populated tables.
- **Forced Row-Level Security:** Every tenant table must include:
  ```sql
  ALTER TABLE <table_name> ENABLE ROW LEVEL SECURITY;
  ALTER TABLE <table_name> FORCE ROW LEVEL SECURITY;
  ```
- **Lock Timeouts:** Always declare short lock timeouts for schema migrations.

## 6. Blast-Radius & Forensic Inspection

Use build-time static inspection tools before making changes:

- **Interactive System X-Ray:**
  ```sh
  go tool mtc -anatomy > anatomy.html
  ```
  Generates a standalone WebGL2/Canvas2D visualization of the entire system topology, schema atlas, and contention heatmap.
- **Snapshot Diffing in CI:**
  ```sh
  go tool mtc -anatomy-diff -fail-on HIGH base.html head.html
  ```
  Gates pull requests on lock contention cycles, Tarjan SCC foreign-key cycles, or unindexed foreign keys.
- **Built-in MCP Oracle (`go tool mtc -mcp`):**
  Agents can call inspection tools directly over stdio:
  - `mtc_blast_radius`: Transitive impact graph for modifying a table or feature across 1 or 2 hops.
  - `mtc_forensics`: Static contention analysis, cyclic locks, and serializable snapshot isolation (SSI) hazards.
  - `mtc_audit`: Full architecture inventory (features, kinds, guards, tenancy, outbox sinks).
  - `mtc_lint_migrations`: Zero-downtime PostgreSQL 17 migration safety checks.
  - `mtc_slots`: Contract vocabulary slots manifest.
  - `mtc_anatomy_diff`: Compare base vs head anatomy models.

## 7. Standard Verification Commands

Run these commands to verify feature and migration correctness:

```sh
# 1. Regenerate schemas, tables, and wiring
go tool mtc -schema store
go tool sqlc generate -f store/sqlc.yaml
go tool mtc -tables store
go tool mtc

# 2. Build and run feature unit tests
go build ./...
go test -race -v ./features/<name>/

# 3. Full suite with isolated database fixture
go test -race -p 1 ./...

# 4. Architecture audit and migration safety checks
go tool mtc -audit
go tool mtc -lint-migrations -fail-on ERROR
```
