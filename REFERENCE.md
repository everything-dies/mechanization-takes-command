# The reference of the contracts

Read Part 1 before writing a feature. Then read only the part for the `kind` in your `feature.json`.

| Your `feature.json` has | Read |
|---|---|
| no `kind`, or `"kind": "http"` | Part 1, then Part 2 |
| `"kind": "saga"` | Part 1, then Part 3 |
| `"kind": "consumer"` | Part 1, then Part 4 |
| `"kind": "projection"` | Part 1, then Part 5 |
| `"kind": "schedule"` | Part 1, then Part 7 |
| a need that no contract covers | Part 6 |

---

## Part 1. What everyone must know

### 1.1 The deal

You write **decisions**. The build writes the **plumbing**.

Each feature is a folder in `features/`. The folder holds:

| File | Who writes it | What it holds |
|---|---|---|
| `feature.json` | the team | what the feature is: its route or topic, its roles, its settings |
| `contracts.go` | **you** | the types and the functions of the feature: one decision in each function |
| `zz_generated.go` | the build | the wiring. **Never edit it.** |
| `feature_test.go` | you, when the task asks | the feature's tests |

The build does these things for every feature. **Do not write them yourself:**

- HTTP: the route, the JSON decoding, the status codes, the answer.
- The token (401), the roles (403), the tenant (404 for another tenant's data).
- The rate limit (429 with `Retry-After`) and the buffer (503).
- The transaction, the version check (412), the lock, the idempotency (the stored answer, 422).
- Retries, backoff with jitter, timeouts, the circuit breaker (503).
- Queue acknowledgements, deduplication, dead letters.
- The saga's order, its parallel steps, its undos, its deadline, its recovery.
- Trace ids and the log line.

**Never do these things in `contracts.go`:**

- Do not call `platform.Scoped`. Every transaction that you get is already scoped to the tenant.
- Do not call `time.Now` or `time.Sleep`. Use `env.Clock.Now()`.
- Do not write a retry loop. Do not write a circuit breaker.
- Do not call `Queue.Publish`. Use `env.Publish`.
- Do not call `tx.Lock`. Use `"work": "claim"`.
- Do not log. Do not use `fmt.Print`, `log` or `slog`.
- Do not put an internal error text, a token or a card number into an error message.
- Do not change a function's signature. Do not edit `feature.json` or `zz_generated.go`.

### 1.2 How to do a task

1. Read `feature.json` and the task.
2. If the folder has no `contracts.go`, run the build once. It writes a `contracts.go` with every type and every function that you must write. Each function has a comment that says its decision.
3. Write the types and the functions.
4. Run the build and the tests:

   ```
   go generate . && go build ./... && go test ./features/<your-feature>/
   ```

5. If the build stops, read its message. It names the function, the decision, and the exact signature to declare. Correct the function and run the build again.

The build runs `go tool mtc -schema store`, `go tool sqlc generate -f store/sqlc.yaml`, `go tool mtc -tables store` and `go tool mtc` from the consumer root. Declare `tool github.com/everything-dies/mechanization-takes-command/cmd/mtc` in the consumer’s `go.mod` alongside the core requirement.

Run database tests with `go test -race -p 1 ./...` so that one package at a time uses the PostgreSQL fixture server.

The [parking features](examples/parking/features/) illustrate the contracts. Paths below are relative to the consumer module.

| Example | It shows |
|---|---|
| `show-tariff` | `Steps` reads a relational tariff within one city. |
| `approve-tariff` | `Same` makes approval idempotent and `Steps` stages one event. |
| `change-daily-cap` | `Apply` changes the cap with a version check. |
| `claim-pilot-capacity` | `Claim` enrolls facilities without overbooking a price pilot. |
| `import-facilities` | `Process` imports the city's facilities with a per-key rate limit and bounded queue. |
| `set-up-city` | A tracked regional `Process` creates a city in the deployment region. |
| `rollback-city-tariffs` | A tracked `Process` restores tariff records from a saved city revision. Enable it with the region switch. |
| `resend-loyalty-rules` | A tracked `Process` resends original loyalty-rule deliveries in the operator's city. Enable it with the region switch. |
| `promotion-events` | `Identify` and `Handle` apply participation events once and route poison to dead letters. |
| `sync-parking-facilities` | `Stamp` and `Handle` keep the latest asset register snapshot for each city parking facility. |
| `import-occupancy-file` | Imports hourly facility occupancy from the city's CSV file once per object. |
| `pilot-history` | `Order` and `Project` maintain a sequenced promotion history. |
| `show-pilot-history` | `Steps` reads the projection and `Optional` adds an active-promotion count. |
| `activate-promotion` | `Begin`, steps, undos and `Finish` prepare, activate and publish a promotion. |

**Imports in feature and helper folders.** The generator checks author `.go` files in features, `lib/` and `services/`, skipping tests and `zz_generated.go`. The generated `services/<name>/client/` directory is reserved: every generation removes and recreates it with `ogen`, so its transport imports are not author imports. The standard-library packages are `bytes`, `cmp`, `context`, `errors`, `fmt`, `iter`, `maps`, `math`, `regexp`, `slices`, `sort`, `strconv`, `strings`, `time`, `unicode`, and `unicode/utf8`. For files and allocation they also include `crypto/sha256`, `encoding/binary`, `encoding/csv`, `encoding/json` and `io`. The core module `github.com/everything-dies/mechanization-takes-command` supplies `platform`, `factory` and `store`. The consumer module supplies `app`, `store/tables`, `flags`, `services/...` and `lib/...`.

### 1.3 Errors, and the answers that they give

Return these errors from your functions. The build turns each error into its answer.

| You return | The caller gets |
|---|---|
| `platform.FieldError{Field: "amount", Message: "must be more than 0"}` | 400, with the field |
| `factory.Forbidden("message")` | 403 |
| `factory.NotFound("message")` | 404 |
| `factory.Conflict("message")` | 409 |
| `factory.Unprocessable("message")` | 422 |
| an error of a service (`platform.ErrUnavailable`, `platform.ErrTimeout`) | 503 |
| `platform.ErrRejected` from a service | 422 |
| `platform.ErrNotFound` from `Tx.Get` | 404 |
| `platform.ErrConflict` from `Tx.Put` | 409 |
| `platform.ErrGuarded` | 409 with "the resource is guarded by an open flow". A stale `If-Match` on an `Apply` route gives 412. A consumer uses its delivery attempts before sending the message to the dead letter queue. A sweep records a failed tick. |
| any other error | 500, with the text "internal error" |

The message of a `factory` error goes to the caller. Write it for the caller. Do not put internal details in it.

When a function returns an error, the transaction rolls back. Nothing that it wrote stays. The build sends no message that it published.

### 1.4 What your functions receive

**`factory.Env`** supplies the following values inside a transaction.

| Field or method | What it is |
|---|---|
| `env.Tx` | the transaction, scoped to the tenant. See below. |
| `env.Caller` | the caller: `UserID`, `AgentID`, `OwnerID`, `Tenant`, `Roles`, `Grants`, `Partner`, and `APIKey`. `env.Caller.IsAgent()` reports an agent caller, `env.Caller.Principal()` returns `"agent:<id>"`, partner, or user id, `env.Caller.Has("support")` checks a role, and `env.Caller.Can("lisbon", "read")` checks a city grant. When `AgentID` is set, the runtime resolves live `platform.AgentCredentials` from `Deps.Agents` (requiring `Active` and `OwnerID`, enforcing any `Features` allowlist, overriding token roles/grants, and incrementing `mtc_agent_revoked_rejections_total` on revoked/unregistered calls). |
| `env.Flags` | the flag values for this unit of work. |
| `env.Clock` | the only clock. `env.Clock.Now()`. |
| `env.NewID()` | a new id |
| `env.Region()` | the deployment region of the current transaction. |
| `env.Publish(topic, body)` | stages an event for delivery after commit. The build adds the id, the trace id and the tenant. An encoding or enqueue error forces a rollback even when the contract ignores the error. |
| `env.Replay(deliveryIDs)` | stages new deliveries of existing events for the city and sink of a declared resend. |

```go
func (env Env) Region() string
```

**`app.Services`** provides outside service handles, the logger and the clock to functions such as `Prepare`, `Ask`, `Optional` and saga steps. Transactional functions receive `factory.Env`, which has no service handles. Use `env.Clock` or `services.Clock` for current time and waits. The generator rejects `time.Now` and `time.Sleep` in feature code.

**`platform.Tx`** (the type of `env.Tx`):

| Method | What it does |
|---|---|
| `Get(table, key, &value) (version, error)` | reads a row. `platform.ErrNotFound` when there is no row. |
| `Put(table, key, value, expected) (version, error)` | writes a row. `expected` is the version that the row must have: `platform.Any` (no check), `platform.Absent` (the row must not exist), or a version from `Get`. Otherwise `platform.ErrConflict`. |
| `Delete(table, key)` | removes a row |
| `Scan(table, prefix, each)` | reads every row whose key starts with `prefix`, in key order, until `each` returns false |

Keys are only the feature's own keys, such as `"o1"`. The build adds the tenant.

**`factory.ReadEnv`** gives snapshots a `platform.ReadTx` with `Get` and `Scan`. PostgreSQL enforces the read-only transaction.

**Relational rows.** Import `store/tables` for the six parking tables. Each handle uses the current transaction. For example, `tables.Tariffs.Find(ctx, env.Tx, tables.Tariffs.C.Status.Is("active"), tables.Tariffs.C.Name.Up())` finds active tariffs in name order. SQL and joins belong in the store schema and query packages.

| Method | What it does |
|---|---|
| `Get(ctx, tx, id)` | Reads one row, with `platform.ErrNotFound` if it is missing. |
| `GetForUpdate(ctx, tx, id)` | Reads and locks a row until the transaction ends. |
| `Put(ctx, tx, row, expected)` | Inserts with `platform.Absent`, upserts with `platform.Any`, or updates an expected version. Returns the stored row with its new version. |
| `Delete(ctx, tx, id)`, `DeleteWhere(ctx, tx, filter)` | Remove matching rows within the transaction scope. |
| `Replace(ctx, tx, filter, rows)` | Replaces the matching rows in one transaction. Each new row must match the filter and the tenant policy. If a matching row is guarded, the entire replacement returns `platform.ErrGuarded` and every original row stays. |
| `Find(ctx, tx, filter, order...)` | Returns matching rows or `store.ErrScanLimit` if the result exceeds the transaction's limit (1000 by default). |
| `Each(ctx, tx, filter, each, order...)` | Visits matches until the callback returns false. The callback runs with the result open. |
| `Count(ctx, tx, filter)` | Counts matching rows. |

Use columns to build `Is`, `Not`, `In`, `Above`, `From`, `Below`, `Until` and `Missing` filters, or `Up` and `Down` sort orders. Text columns also offer literal `Starts` and case-insensitive `Has`. Compose predicates with `store.All`, `store.Either` and `store.Except`. Filters and orders belong to the table that made them. Use `store.All[tables.Tariff]()` for every tariff in scope. PostgreSQL supplies `Tenant` and the stored version, and rejects broken foreign keys with `platform.ErrRejected`.

Use `tables.Zones.C.Boundary.Covers(point)` for a position inside a zone or on its border and `Overlaps(area)` for zones sharing interior surface. `platform.Area` accepts GeoJSON Polygon and MultiPolygon values. PostGIS checks topology when the area is stored. The GiST bounding-box path under forced row-level security requires a PostGIS release that marks the bounding-box overlap operator leakproof.

**Known spatial limit (D-54).** `public.zones` enforces at most 500 rows per city through the `zones_per_city_limit` setting in `public.service_settings`. Under PostgreSQL 17 / PostGIS 3.5, the measured worst of `Covers` and `Overlaps` was 8.037 ms at that limit on the real table as the application role under forced row security (`TestShapeFiltersUseBoundedSequentialScanUnderRLS`). Both plans use a sequential scan.

The race-enabled PostgreSQL fixture replaced 200,000 daily coverage rows in 6.38 to 7.58 seconds, including the transaction commit and a concurrent count of the old rows. Replacements for the same city and table serialize through a guard row.

### 1.5 The types that you declare

Declare the types that the build names, with these exact names. Their fields are yours.

| Type | For | What it is |
|---|---|---|
| `Input` | HTTP, saga, flow | the request: the JSON body, and the path and query parameters |
| `Output` | HTTP (not `process`), saga | the answer, as JSON |
| `File` | HTTP upload | the sanitized filename, media type and bounded upload bytes |
| `Download` | HTTP file response | the filename, media type and bounded response bytes |
| `Row` | HTTP `list` | an alias for the model selected by `list.row` |
| `Resource` | HTTP with a `resource` | the stored row or view that the request acts on |
| `State` | saga, flow | what the work knows and remembers |
| `Callback` | callback flow | the decoded signed JSON body or an alias of `factory.StoredFile` for a file callback |
| `Result` | tracked process, flow | the JSON value returned to status readers |
| `Prepared` | tracked process, consumer | data returned by `Prepare` for one attempt |
| `Event` | consumer, projection | the body of one message |
| `View` | projection | the read model of one key |
| `Tick` | schedule | the invocation's region, optional tenant, scheduled time, start time, stable key and optional cutoff |
| `Item` | schedule sweep | one candidate's current row |
| `Observation` | schedule poll or refresh | one outside answer or source item |
| `PageRequest` | schedule refresh | the configured page limit and opaque continuation |
| `Page[T]` | schedule refresh | a bounded list of items and the next continuation |
| `Status` | tracked process, flow | the public status envelope; it never includes stored input |
| `StatusError` | tracked process, flow | a safe public failure code |

`platform.WriteStatus(writer, status)` writes the envelope as JSON with HTTP 200. Its fields are `id`, `state`, `acceptedAt`, optional `startedAt`, optional `finishedAt`, and optional `error.code`. A succeeded tracked process can include `result`. Flows also support `expiresAt` and `result`.

```go
func WriteStatus(writer http.ResponseWriter, status Status)
```

**Path and query parameters.** Tag a field of `Input` with `path:"name"` or `query:"name"`. The build fills it. Its type must be `string`, `int` or `int64`; query parameters may also be `[]string`, which receives all repeated values and limits the query string to 1 MiB. A path name must be a parameter of the route. For synchronous routes, add `json:"-"` so the body cannot set the field. Tracked bindings must remain JSON-visible.

```go
type Input struct {
	ID     string `json:"-" path:"id"`
	Page   int    `json:"-" query:"page"`
	Hourly int64  `json:"hourly"`
}
```

A body field with the wrong JSON type gives 400 with the field's name. You do not check types in `Validate`.

---

### 1.6 Running the host

The generator writes typed handles and their configuration in `app/zz_services.go`. Each generated `Mount(runtime *factory.Runtime, service *factory.Service, services app.Services)` binds the feature's policies and retry rule before registering its contracts. Handles with matching breaker settings share a circuit breaker across features.

Use `app.Build(deps, mounts...)` for a subset of features or `factory.BuildWithServices(deps, services, mounts...)` to supply handles directly. The host passes the same handles to HTTP sinks and `service.NewServiceWithServices`. Startup checks required services for enabled schedules and for pending ensure intents, including intents for disabled schedules.

The host uses an already migrated PostgreSQL database and an application login that obeys row-level security. Run `go run ./cmd/host` with the deployment settings below. Readiness is available while the service starts. A listener configured with port `0` prints `listening <address:port>` to standard output. SIGTERM and SIGINT withdraw readiness and stop the service with the configured deadline.

| Contract | Behavior |
|---|---|
| `SinkPolicy` | Carries the sink's type, handle, timeout, failure threshold and cooldown. HTTP sinks use the policy from their service folder. |
| `OutboxPolicies` | Returns a fresh map of declared sink policies, keyed by sink name, before the service is built. |
| `ConfiguredServices` | `app.ConfiguredServices` builds the typed HTTP handles for configured service URLs. A configured authenticated service requires client credentials. |
| `host.Main` | Accepts the service constructor, sink policy function, handle constructor and PostgreSQL options. Loads the environment and handles process signals. |
| `host.MigrateMain` | Loads `SC_MIGRATE_DATABASE_URL` (falling back to `SC_DATABASE_URL`), runs core, River, and consumer migrations under the advisory lock, and exits. |
| `host.Run` | Runs the service with explicit settings until cancellation or a component error. Wires OTel `Meter`/`Tracer`, live `postgres.Agents`, `/livez`, DB-ping `/readyz`, optional `SC_DRAIN_DELAY`, and optional `SC_OPS_ADDR` (`/livez`, `/readyz`, Prometheus `/metrics`). |
| `postgres.Migrate(ctx, pool, migrations.Files)` | Applies the core, River and consumer migrations under one advisory lock. Use a privileged session pool. |
| `postgres.WithMigrations(migrations.Files)` | Pass this option to `host.Main`, `host.Run` or `postgres.New` to include consumer migrations in `Pending`. |
| `host.Settings` | Holds the deployment settings and adapter configuration for one instance. |
| `host.FromEnv` | Loads settings from the environment and checks required values. |
| `host.JWTSettings` | Holds the JWKS endpoint, expected issuer and audience. |
| `SlogLogger` | Writes platform events with `log/slog` and their trace ID. |
| `WallClock` | Provides wall time and cancellable waits. |
| `FeatureSwitches` | Enables the feature names mapped to `true`. |
| `PartnerDirectory` | Resolves inbound partner credentials and sends webhooks to configured active partners. |
| `ParsePartners` | Loads a partner directory from a JSON object keyed by partner ID. |
| `GET /readyz` | Returns 503 until the service starts and during shutdown. Returns 200 while serving. |

| Environment variable | Value |
|---|---|
| `SC_HOST_NAME` | Required. Unique process name used as River's client ID. |
| `SC_LISTEN_ADDR` | Required. HTTP listen address, for example `127.0.0.1:8080` or `:0`. |
| `SC_DATABASE_URL` | Required. PostgreSQL application DSN using a direct or session-mode connection. |
| `SC_REGION` | Required. Deployment region. |
| `SC_ENVIRONMENT` | Required. One of `local`, `test`, `staging` or `prod`. |
| `SC_FEATURES` | JSON object mapping feature names to booleans. Missing entries are disabled for region-switched features. |
| `SC_SERVICES` | JSON object mapping service folder names to URLs. Each declared HTTP sink needs its handle configured. |
| `SC_CLIENT_ID` | OAuth client ID, required with the client secret and token URL for authenticated service handles. |
| `SC_CLIENT_SECRET` | OAuth client secret. |
| `SC_TOKEN_URL` | OAuth client credentials token endpoint. |
| `SC_CLIENT_SCOPES` | Optional comma-separated OAuth scopes. |
| `SC_JWKS_URL` | Required. JWKS URL for bearer authentication. |
| `SC_JWT_ISSUER` | Required. Bearer JWT issuer. |
| `SC_JWT_AUDIENCE` | Required. Bearer JWT audience. |
| `SC_PUSH_JWKS_URL` | JWKS URL for CloudEvents push. Set all four push settings together. |
| `SC_PUSH_ISSUER` | CloudEvents push JWT issuer. |
| `SC_PUSH_AUDIENCE` | CloudEvents push JWT audience. |
| `SC_PUSH_ORIGINS` | Comma-separated CloudEvents webhook origins. |
| `SC_BUCKETS` | JSON object mapping bucket names to `{"url":"file:///path","scope":"region"}` or tenant-scoped buckets. Enabled flags require the regional `flags` bucket with `dataset.json`. |
| `SC_PUBSUB_PROJECT` | Pub/Sub project, required with the dead-letter topic when using Pub/Sub. The SDK also uses `PUBSUB_EMULATOR_HOST` when set. |
| `SC_DEAD_LETTER_TOPIC` | Pub/Sub topic for rejected messages. |
| `SC_KAFKA_BROKERS` | Comma-separated Kafka broker addresses, required for broker sinks. |
| `SC_TOPICS` | Optional JSON object mapping logical sink handles to physical topics. An unlisted handle is the topic name. |
| `SC_PARTNERS` | JSON object keyed by partner ID, with each entry containing `tenant`, `active`, `grants`, `secrets` and optional `webhookURL`. Required for enabled partner authentication. |
| `SC_CRON` | JSON object mapping schedule names to cron expressions or `-` to disable a schedule. |
| `SC_INTERVALS` | JSON object mapping interval names to positive Go durations. Outbox upkeep requires `retainSent`, `alertAfter` and `alertEvery`. An active flow requires `<flow>.sweep`, and `<flow>.poll` in poll mode. |
| `SC_JOB_TIMEOUT` | Required positive Go duration for the River job timeout. |
| `SC_SHUTDOWN_TIMEOUT` | Required positive Go duration allowed for shutdown. |

### Vendor adapter hooks

The v0.13.0+ core keeps vendor adapters and optional runtime guards in the official satellites `mtc-approvals`, `mtc-auth`, `mtc-realtime`, `mtc-graphql`, `mtc-guard`, `mtc-blob`, `mtc-kafka`, and `mtc-pubsub`. Set `host.Settings.OpenFiles` for configured buckets, `OpenQueue` for a Pub/Sub project, and `OpenTopicSink` for push or broker sinks. Each opener supplies its cleanup function; queue cleanup uses `Close`. HTTP sinks are provided natively. See `examples/parking/cmd/host/main.go` for the published adapters' wiring.

### Opt-in Business Journeys in Anatomy & MCP (`v0.14.0`)

When a service declares opt-in business journeys under `journeys/<id>/<version>/journey.json`, `go tool mtc -anatomy-json` includes `journeys`, `journeyReport`, per-feature `journeys` bindings, and high-severity journey findings. `-anatomy-diff` compares journeys across snapshots and flags removed recovery paths or handoff erasures (`J006`) as `HIGH` findings for `-fail-on`. Over stdio MCP (`go tool mtc -mcp`), `mtc_blast_radius` includes affected journeys (ID, version, source path, matched bindings, and steps) and `mtc_journey_diff` diffs journey snapshots directly. Services without `journeys/` emit byte-for-byte identical output.

### FK-Preserving Bug Obfuscation & PostgreSQL 17 Rehydration (`v0.15.0`)

`platform/repro` preserves canonical UUID syntax during per-bundle ephemeral HMAC-SHA256 pseudonymization and rewrites matching segments in `Bundle.Path`, keeping parent/child foreign keys, tenant IDs, request payloads, and URL paths referentially aligned across tables while redacting sensitive fields. `repro.WriteSQL`, `repro.Rehydrate`, and `go tool mtc -repro-sql` (`-repro-table-order`, `-repro-on-conflict-nothing`) refuse unsanitized bundles, validate SQL identifiers, and emit deterministic PostgreSQL 17 seed transactions for local backend replay alongside `-repro-serve` and `-repro-ts` for frontend replay. `specs/tla/OutboxRelay.tla` and `outbox/model_test.go` add bounded TLA+/TLC and pure-Go exhaustive model + trace checks for outbox delivery safety and weak-fairness liveness.

### Single-RTT Tenant Begin, Zero-Map Request Logging & Pool Saturation Metrics (`v0.16.0`)

`platform/postgres` fuses `BEGIN <isolation> <access_mode>` with `SELECT set_config('app.tenant', '<tenant>', true)` into one simple-protocol wire round-trip whenever no regional lock is active and the tenant identifier matches the strict safe ASCII set (`[a-zA-Z0-9._:*@/-]`, length 1–128); any other tenant string or locked connection falls back to the parameterized two-statement path while keeping identical `FORCE RLS` semantics and `is_local = true` clearing on commit/rollback. `platform.RequestLogger` provides an optional map-free request logging fast path implemented by `platform.SlogLogger`, while `platform.WriteJSON` and `factory.decodeJSONLimit` pool hot encoding/decoding buffers. `platform/host` registers zero-hot-path-allocation OpenTelemetry observable metrics backed by `pgxpool.Stat()` (`db_pool_acquired_connections`, `db_pool_idle_connections`, `db_pool_total_connections`, `db_pool_max_connections`, `db_pool_empty_acquires_total`, `db_pool_acquire_duration_seconds_total`) on `/metrics`, and exposes optional `host.Settings.RegisterMetrics` and `host.Settings.OnPool` hooks so satellites such as `mtc-guard` can export their metrics and observe live pool saturation without core dependencies.

### Subcommand CLI, All-in-One `check` Gate & Satellite Installer (`v0.17.0`)

`cmd/mtc` organizes its compiler, audit, anatomy, journey, repro, scaffold, and MCP workflows under grouped subcommands using only Go stdlib `flag.FlagSet` (`gen`, `init`, `add`, `check`, `audit`, `lint`, `anatomy`, `export`, `journey`, `repro`, `mcp`, `version`, `help`) while preserving 100% backward compatibility with bare `go tool mtc` and every legacy flat flag (`-audit`, `-anatomy-json`, `-repro-sql`, etc.). `mtc check` runs generated-only import verification, Trusted-Base audit, zero-downtime migration linting (when `store/migrations` exists), and Journey auditing (when `journeys/` exists) in a single command (`--json`, `--fail-on ERROR|HIGH|WARNING|INFO`). `mtc add [satellite] [--dry-run]` lists or installs official Circle 2 satellites (`guard`, `auth`, `approvals`, `realtime`, `graphql`, `blob`, `kafka`, `pubsub`) and prints their host wiring snippet.

## Part 2. HTTP features

### 2.1 `feature.json`

`outbox/sinks.json` names the sinks for outside deliveries. Each entry specifies `type` (`http`, `push` or `broker`), a `handle`, and positive integers for `attempts` and `workers`. An HTTP handle names an HTTP service folder under `services/`. Push and broker handles name logical topics that deployment resolves to physical topics.

Push and broker entries require the three policy settings below. The host passes them to `Settings.OpenTopicSink` when constructing the sink. HTTP entries use the policy from their service's `calls` and must omit these fields.

| Sink setting | Meaning |
|---|---|
| `sinks.timeout` | `timeout` is a positive Go duration string for one send. |
| `sinks.failures` | `failures` is the positive number of transient failures that opens the breaker. |
| `sinks.cooldown` | `cooldown` is a positive Go duration string before the breaker permits a trial send. |

| HTTP sink operation | Contract |
|---|---|
| `PublishEvent` | Accepts the immutable event bytes as `application/octet-stream` and requires an `Idempotency-Key` header. The service contract defines the path and acknowledgment status. The folder's generated handle sends once with its authentication, timeout and breaker. |

The outside delivery key combines the event ID and the sink name. It stays the same on retry and replay. HTTP sends it as `Idempotency-Key` and forwards `X-Trace-Id`. Push and broker sends carry the event ID, sink name and trace as metadata, with the delivery key in push metadata and the Kafka record key.

A feature may publish only the events named in its `publish` object. This applies even to events whose names are unclaimed. Each event maps to a nonempty list of sink names, or to `null` for an internal event, as in `"publish": {"price-pilot.changed": null}`. Event names start with a letter and may contain dot- or hyphen-separated segments, as in `tariff.approved`. Each event is declared once per service and each sink appears at most once per event. The build reserves the `audit` topic and routes it to the catalogue’s `audit` sink.

```go
func (env Env) Publish(topic string, body any) error
```

`Publish` stores the event ID, region, city, topic, encoded bytes and trace in the business transaction. Each mapped sink gets a pending delivery at replay number zero and a River job in the sink's queue with its configured attempt limit. The job carries only the delivery ID. The event, deliveries and jobs become visible when the business transaction commits. A publish error rolls back the transaction even when the caller ignores it. Internal events commit without deliveries.

```go
func (env Env) Replay(deliveryIDs []string) error
```

`Replay` is available to an audited, idempotent tracked process with city write permission. It locks and verifies each original delivery in the caller's city and declared sink. Unknown, out-of-scope, expired and duplicate IDs, and batches exceeding `replay.maxItems`, fail the operation. Each new delivery and its job commit with the operation. The original delivery, event bytes and outside delivery key remain the same. The `Audit` contract supplies a reason in `Change.Detail["reason"]`. The runtime records the initiating actor, original delivery ID and `replayNumber` for each resend. A duplicate accepted command returns the first operation.

| Relay contract | Behavior |
|---|---|
| `OutboxWorkers` | Generated from the catalogue's `workers` setting. A deployment that supplies sinks and a job adapter uses it when starting the relay. |
| `RelayJobs` | Registers one queue per sink. River retries transient failures within the job's attempt limit and cancels permanent refusals. Persisting a send result gets a fresh timeout from River's configured job timeout. An unset or unlimited job timeout uses River's default for persistence. |
| `RelayTx` | Resolves the job's city, loads its event in that city's scope and records the outcome. The sink call runs outside the transaction. A successful send and job completion commit together. A sent delivery completes without repeating the call. |
| `ReplayTx` | Locks each original delivery in its city and assigns the next replay number for its event and sink. When `replay.maxAge` is set, the transaction must also implement `LockReplaySince(context.Context, string, string, string, time.Time) (platform.Delivery, error)`, applying the supplied cutoff to the original delivery creation time. |
| `outbox_deliveries.error_code` | Stores `refused` or `exhausted` for terminal failures. Outside error details stay out of the delivery and job records. |
| `outbox_deliveries.attempts` | Records the attempt that committed a terminal outcome. For deliveries without a recorded count, status reads the River count when the job is available. |
| `outbox_deliveries.updated_at` | Records when the delivery was staged or its terminal outcome was written. Deliveries predating this field use the event creation time. |
| `Deliveries.Status` | Returns the delivery ID, state, attempts, last recorded delivery change and safe error code within the caller's city. A pending delivery whose job was discarded, cancelled or lost reports `failed` with code `discarded`, `cancelled` or `failed`, respectively. A recorded `sent` remains visible while the flow awaits an outside answer. |

A deployment that starts the outbox relay must set all three upkeep durations in `Deployment.Intervals`. Service start fails if any duration is missing or nonpositive.

| Outbox upkeep contract | Behavior |
|---|---|
| `retainSent` | Retains each event at least this long after creation. An older event is eligible only when it has deliveries and all are sent. A pending or failed delivery, including a replay, keeps the event. |
| `alertAfter` | Alerts on an unsent delivery older than this duration. |
| `alertEvery` | Sets the minimum time between alerts for one delivery and the River periodic job's interval. |
| `OutboxUpkeepJobs` | Registers the upkeep worker and schedules the regional job through River, including a run when the leader starts. |
| `OutboxUpkeepStore` | Processes bounded pages with city-scoped writes and reports alert claims after their transaction commits. |
| `OutboxAlert` | Carries the city, event, delivery, sink, state, safe error code, trace ID and age for each claimed alert. |
| `outbox_deliveries.created_at` | Records when the delivery was staged, including each new replay. Older rows use their event's creation time. |
| `outbox_deliveries.alerted_at` | Persists the most recent alert claim for a delivery across workers and restarts. |
| `outbox.stalled` | Logs each claimed alert with its age, state, safe error code and identifiers. |
| `outbox_stalled_deliveries_total` | Counts alerts by sink and state through OpenTelemetry. Alerts bypass the outbox. |

```json
{
  "route": "POST /tariff-approvals/{id}",
  "roles": ["pricing-officer"],
  "permission": "write",
  "resource": {"table": "tariff_approvals", "param": "id"},
  "idempotent": true,
  "publish": {"tariff.approved": ["tariff-changes"]},
  "status": 201
}
```

A facility import declares a per-caller rate and a bounded worker queue.

```json
{
  "route": "POST /facility-imports",
  "roles": ["registry-importer"],
  "permission": "write",
  "work": "process",
  "allowance": {"rate": 1, "burst": 5},
  "capacity": {"waiting": 8, "workers": 1},
  "calls": {}
}
```

| Field | Meaning |
|---|---|
| `kind` | `http` (the default), `saga`, `consumer`, `projection`, `schedule` or `flow`. |
| `route` | the method and the path. `{name}` is a path parameter. |
| `ingress.kind` | For consumers and projections, `queue` (default) or `push`. |
| `ingress.route` | Required POST route for push ingress. The build reserves both POST and OPTIONS at that path. |
| `ingress.protocol` | Registered push protocol name. Defaults to `cloudevents`. |
| `roles` | the roles that may call. Empty permits any authenticated caller. |
| `tenant` | declares the tenant source, for example `"tenant": {"from": "path", "param": "city"}`. |
| `tenant.from` | HTTP and sagas use `token` by default, or select `path`, `partner` or `none`. A partner route requires `auth.kind: hmac` and uses the authenticated partner's registered city. A regional route uses `none` and requires a global role in `"roles"`. Consumers and projections use `envelope` by default, or select `payload` and declare `Tenant`. |
| `auth.kind` | HTTP, sagas and flows use `bearer` by default, or `hmac` for RFC 9421 signed partner requests. Sign `@method`, `@path`, `@query`, `content-digest`, and `idempotency-key` when present. Include `created` and use the registered partner ID as `keyid`. |
| `auth.maxSkew` | Positive duration before and after server time allowed for a signature's creation time. Defaults to `5m`. An accepted signature can be used once. Sign each retry again and reuse its idempotency key. |
| `auth` | Authentication settings for an HTTP, saga or flow feature. |
| `tenant.param` | the route path parameter that carries the city when `tenant.from` is `path`. |
| `permission` | `read` or `write` for the resolved city. Required for a path tenant. The `write` grant includes `read`. A route declared with `read` runs in a read-only transaction. Writing routes require `write` when they declare a permission. |
| `shared` | lists the shared tables the feature writes, for example `"shared": ["tenants"]`. Table names come from `store/shared.json`. Read methods and column filters can be used without declaring write access. Writes to `tenants` require both the existing and incoming rows, where present, to belong to the deployment region. |
| `environments` | limits HTTP features and sagas to a nonempty list drawn from `local`, `test`, `staging` and `prod`, for example `"environments": ["local", "test"]`. Omit to allow every environment. An empty deployment environment means `prod`. |
| `regionSwitch` | set `"regionSwitch": true` to require `Config.FeatureEnabled(featureName)` at start-up. Applies to every kind. An absent configuration leaves switched features disabled. |
| `audit` | Required for writing features. Use `"audit": {"action": "tariff.changed", "hide": ["event_surcharge"]}` or explicitly opt out with `"audit": false`. Read-only work and `ask` are exempt. A GET is read-only by default and requires an audit declaration when it sets `readonly` to `false`. |
| `audit.action` | The nonempty action written to the audit record. |
| `audit.hide` | Column names omitted from both row snapshots and matching top-level keys omitted from custom detail. |
| `publish` | maps events to sinks in `outbox/sinks.json`, for example `"publish": {"tariff.approved": ["tariff-changes"]}`. |
| `status` | the status of a success. Default 200. |
| `resource` | the row (`table`) or the view (`view`) that the request acts on. `param` is the path parameter that holds its key. |
| `work` | `steps` (the default), `apply`, `claim`, `process`, `list` or `ask`. It selects the contracts that do the work. |
| `list` | selects the table, sort orders, page sizes and optional count for `work: list`. |
| `list.row` | a relational table in `store/tables`. Declare its model as `Row`. |
| `list.sorts` | named lists of columns. A leading `-` means descending. Each order uses one direction and non-null columns, with `id` last. The runtime appends `id` when omitted. |
| `list.sort` | the default name from `list.sorts`. |
| `list.size` | the default positive page size. |
| `list.max` | the maximum permitted page size. |
| `list.count` | set to true to include the total number of rows matching the filter. |
| `cache` | reuses read-only HTTP `steps` or `list` answers, for example `"cache": {"ttl": "30s", "entries": 2000}`. Each request still checks identity, grants, rate limits, `Validate`, `Restrict` and `Authorize`. The answer must be safe to share across callers with the same city and input. A cached list's `Filter` must leave its caller parameter unused. A cached `steps` route gets an `env` whose `Caller` holds the city and nothing else of the caller, so every caller of the city gets the same answer. The build refuses a cached `steps` route whose `Steps` reads `env.Caller` or passes `env` on,; the key includes the escaped path and normalized query, and includes request headers for a `steps` route with a binding. Resource-backed routes load and authorize the resource on every request. `Authorize` still runs for each request, on a cache hit too. `Optional` and `Format` run on every request. The runtime reads from the store if it cannot restore the output those contracts receive from JSON. |
| `cache.ttl` | a positive Go duration from the time an answer is stored. Read hits leave its expiry intact. |
| `cache.entries` | the positive whole number of answers the feature can keep on each replica. |
| `Runtime.Caches.Clear(feature)` | clears one feature's answers on the current replica in tests. |
| `isolation` | set to `serializable` to retry the HTTP or worker transaction on SQLSTATE `40001`. Incompatible with `calls`, `optional`, `ask` and `list`. |
| `retries` | the number of retries after the first serializable attempt. Defaults to 3. Set to 0 for one attempt. |
| `idempotent` | the request takes an `Idempotency-Key` header. Adds `Same`. |
| `optional` | parts of the answer can be left out. Adds `Optional`. |
| `allowance` | the rate limit for each feature, city and caller on one replica. The regional limit is the configured limit times the number of replicas. |
| `capacity` | for `process`: how many items may wait, and how many workers do them. |
| `tracked` | opts `process` into durable admission and generates a GET status route in the same city or region. |
| `tracked.route` | a GET route in the submit route's tenant scope, containing `{operation}`. |
| `tracked.attempts` | the positive total execution attempt budget for the durable job. |
| `tracked.timeout` | a positive timeout for one attempt. |
| `tracked.retain` | a positive status and result retention duration. |
| `replay` | enables resend for an audited, idempotent tracked process in a city. |
| `replay.sink` | the allowed sink name from `outbox/sinks.json`. |
| `replay.maxItems` | the positive limit on original deliveries per operation. |
| `replay.maxAge` | optional positive duration limiting the age of original deliveries eligible for replay, measured by the runtime clock. |
| `calls` | the policy of each service. A service that is not named gets the default policy. |
| `resource.table` | the document table holding the resource. |
| `resource.row` | a relational table in `store/tables`. Declare its model as an alias, for example `type Resource = tables.Tariff`. |
| `readonly` | PostgreSQL enforces a read-only transaction. Defaults to true for GET. |
| `files` | For read-only HTTP `steps`, a nonempty list of tenant buckets declared in `buckets.json`. Requires `ReadFiles`. |
| `scan` | the maximum matching rows from one `Find`. Defaults to 1000. |
| `flags` | the names, from `flags/flags.json`, that this feature reads. |
| `restrict` | set `"restrict": true` to add `Restrict`. |
| `resource.view` | the projection holding the read model. |
| `resource.param` | the path parameter that supplies the key. |
| `allowance.rate` | the number of requests per second that replenish the caller's allowance. |
| `allowance.burst` | the integer maximum number of requests a caller can make at once. An idle limiter expires after the bucket has had enough time to refill. |
| `capacity.waiting` | the maximum number of queued work items. |
| `capacity.workers` | the number of workers that process items. |
| `fanout` | `"tenants"` runs a regional tracked process once per enabled city in the deployment region. |
| `tracked.route` | the generated GET route; its path must use the same city parameter as the submit route. |
| `tracked.attempts` | the positive attempt budget written to the River job. |
| `tracked.timeout` | the positive per attempt timeout. |
| `tracked.retain` | the positive period for retaining terminal status. |
| `calls.<service>.attempts` | the maximum number of call attempts. |
| `calls.<service>.base` | the initial retry delay. |
| `calls.<service>.max` | the maximum retry delay. |
| `calls.<service>.timeout` | the timeout for a call attempt. |
| `calls.<service>.failures` | the consecutive failures that open the circuit breaker. |
| `calls.<service>.cooldown` | how long the breaker stays open before it attempts a test call. |
| `request` | configures JSON, multipart or raw request decoding. |
| `request.format` | `json` (default), `multipart` or `raw`; non-JSON formats require `Parse`. |
| `request.bucket` | required for tracked multipart uploads. Declare a bucket in `buckets.json` with scope `tenant` for city routes or `region` for regional routes. |
| `request.fileField` | the multipart file field; defaults to `file`. |
| `request.maxBytes` | maximum request bytes; defaults to 1 MiB for JSON and is required for multipart or raw uploads. |
| `request.accept` | optional list of accepted media types for uploads. |
| `response` | configures JSON (default) or file output. |
| `response.format` | `json` (default) or `file`; file output requires `Format`. |
| `response.maxBytes` | maximum buffered bytes for a file response. |

### Contextual access, classification and adapters

| `feature.json` field | Behavior |
|---|---|
| `access` | `"contextual"` requires `CheckAccess` to evaluate current authority. |
| `accessAudit` | Records access decisions using `Dependencies.AccessAuditor`. |
| `accessAuditMandatory` | Fails the request if the access decision cannot be recorded. |
| `denyAgents` | Rejects agent callers. |
| `denyDelegated` | Rejects delegated callers. |
| `requireMFA` | Requires an MFA authentication method for HTTP or flow features. |
| `maxAuthAge` | Requires recent authentication for HTTP or flow features; a positive Go duration string such as `"15m"`. |
| `allowedClasses` | Explicitly allowed field classifications. |
| `maxClass` | Highest allowed classification in the compiler's ordered taxonomy. |

`CheckAccess(ctx context.Context, env factory.ReadEnv, caller platform.Identity, req factory.AccessRequest) (factory.AccessDecision, error)` runs in a read-only transaction. Checks cover requests and idempotent `Once` replay hits, as well as flow status/decide and tracked status routes. Configure `postgres.NewAccessAuditor(pool)` as `Dependencies.AccessAuditor`; it writes append-only decisions to `public.access_audit` outside the business transaction. The production host supplies it by default. `factory.ProblemError` carries structured details rendered as a JSON error response.

A struct field tagged `mtc:"class=<name>"` is checked against the feature's `allowedClasses` or `maxClass`. The compiler rejects `"cache": {"scope": "shared", ...}` when contextual access or non-public classes are allowed. The default ordered classes are `public`, `internal`, `restricted`, and `secret`, with `public` and `internal` allowed by default. An optional `store/classes.json` replaces this policy: `classes` is the ordered list, `defaultAllowed` is the default list, `publicClass` names the public class (defaulting to the first), and `restricted` identifies restricted classes for journey auditing.

For a flow, `Revalidate(ctx context.Context, env factory.ReadEnv, state State) (factory.AccessDecision, error)` checks authority immediately before deferred dispatch. A denial stops transmission. `OnPollDone(ctx context.Context, env factory.Env, state State, result Result) error` runs domain writes with the completion transition and outbox in one transaction; stale versions and expired deadlines prevent completion.

```go
func CheckAccess(ctx context.Context, env factory.ReadEnv, caller platform.Identity, req factory.AccessRequest) (factory.AccessDecision, error)
func Revalidate(ctx context.Context, env factory.ReadEnv, state State) (factory.AccessDecision, error)
func OnPollDone(ctx context.Context, env factory.Env, state State, result Result) error
```

For an injected Go service, declare `"protocol": "adapter"` and `"interface": "InterfaceName"` in `services/<name>/service.json`. The interface is exposed through `app.Services` and supplied by the host. Normal service call policy fields remain required.

Agent JWTs require matching `token_use: "agent"` and non-empty `agent_id` claims. The optional comma-separated `SC_AGENT_JWT_ISSUERS` restricts agent issuers after ordinary JWT verification; `Tokens.SetAgentIssuers` sets the allowlist programmatically.

The OpenAPI generator includes a `Problem` schema. The generated TypeScript client's `withMeta` methods return `MTCResponse<T>`; it exports `MTCProblem` and throws `MTCError` with an `unknown` body.

### Opt-in business journeys

Place each declaration at `journeys/<id>/<version>/journey.json`. The graph binds steps to features, describes exits and terminals, and may declare owners, deadlines, evidence, delivery claims and scenarios. Human steps (`"human": true`) require a declared accountable owner; automated steps do not require placeholder owners, deadlines or evidence. The audit checks graph structure, feature bindings, delivery sinks and restricted classes with diagnostics `J001`–`J006`. Confidence levels are `declared`, `structurally_checked`, `observed_in_test` and `externally_confirmed`; structural checks do not establish external confirmation.

- `go tool mtc -journeys-json` emits declarations and audit JSON.
- `go tool mtc -journey-audit -fail-on ERROR` audits declarations.
- `go tool mtc -journey-diff -diff-format md -fail-on ERROR <base> <head>` compares snapshots or directories; `-diff-format json` emits JSON.
- `go tool mtc -journey-manual -journey-role <role>` renders manuals filtered by owner; omit the role for all steps.
- The read-only MCP server exposes `mtc_journeys`, `mtc_journey_audit` and `mtc://journeys`.

Consumers without `journeys/` do not opt in.

### 2.2 The order of the pipeline

`Start` evaluates the environment and region gates before publishing routes. A skipped feature has no route, including any associated status route. Each skipped feature logs `feature.skipped` with its name, region, environment and reason.

For each request, the build does these steps in this order:

1. It reads the trace id from `X-Trace-Id`, or makes a new one. It sends the trace id back.
2. It authenticates the request. Bearer verification returns 401 for an invalid token and 503 when verification is unavailable. Partner authentication reads the body within the route limit (413), verifies the digest and signature, and claims the signature before passing the authenticated partner to the pipeline. Invalid or repeated signatures get the same 401 response.
3. It checks the roles (403).
4. It resolves the tenant.
5. It checks the required grant (403).
6. It checks the replica rate limit (429 with `Retry-After` rounded up to whole seconds). For an idempotent request, a read-only lookup rejects a key owned by another principal with 409 before the feature contracts run.
7. It decodes the bounded JSON body for POST, PUT, PATCH and DELETE (400), accepting an empty body, and fills the path and query parameters.
8. It calls **`Validate`** (400).
9. It calls **`Restrict`** with the city's flag values, when declared (400).
10. Without a resource, it calls **`Authorize`** (403). With `process`, it gives the item to a worker and answers 202 `{"accepted": true}`, or 503 when the buffer is full. The request stops here for `process`.
11. With `idempotent`, it uses the `Idempotency-Key` (400 when missing) and calls **`Same`**.
12. It opens the work transaction, scoped to the resolved city or to regional work. Under the idempotency lock, a matching repeat by the same principal returns the stored answer, a changed request gets 422, and a principal mismatch gets 409. With a resource, it locks the row (for `claim`), loads it (404 when missing or in another tenant), and calls **`Authorize`** (403).
13. It calls the work: **`Steps`**, **`Apply`** or **`Claim`**. For `apply` and `claim`, it writes the resource that the function returns.
14. It stages the audit record and outbox entries in the work transaction. An enqueue failure forces a rollback.
15. It commits the work and outbox entries together.
16. With `files`, it calls **`ReadFiles`**. With `optional`, it then calls **`Optional`**.
17. It answers with `status` and the `Output` as JSON. With a document or row resource, it sends the version in `ETag`.
18. It writes one log line.

For enabled HMAC routes, configure `Dependencies.Partners`, `postgres.New(pool)` for the store and `postgres.NewWorkerJobs(pool, river.Config{})` for jobs; `Start` fails before recovery, start-up tasks and job workers if the partner provider, signature replay store or signature cleanup job adapter is missing. The service registers the River worker that removes expired replay claims. An idempotent retry uses a fresh signature and the original idempotency key.

### Audit

A successful business transaction stages one `audit` event when an action is configured. The event includes its ID, timestamp, tenant, region, actor, action, subject, feature and trace ID. The actor is the initiating user or partner. Queue handlers and jobs use `system:<feature>`. An idempotent HTTP repeat returns its stored answer without staging another event. An audit insert or delivery enqueue error rolls back the transaction.

For `apply` and `claim` on a relational row, the build records the row before work and the stored row after the write, using database column names. Other writes supply a `factory.Change` with the subject and optional detail. Keep secrets out of the detail. For `process`, declare `type Output = struct{}` and the worker audits the completed work using the submitted input.

```go
func Audit(input Input, output Output) factory.Change
```

A saga uses its persisted state at `Finish`. A consumer or projection uses the decoded event. A transactional schedule uses the tick and any item or observation available to its work contract.

```go
func Audit(state State, output Output) factory.Change
func Audit(state State, result Result) factory.Change
func Audit(event Event) factory.Change
func Audit(tick factory.Tick) factory.Change
func Audit(item Item, tick factory.Tick) factory.Change
func Audit(item Item, observation Observation, tick factory.Tick) factory.Change
func Audit(observation Observation, tick factory.Tick) factory.Change
```

A flow appends `.submitted` or the new state to its configured action. Submission and transitions to `ready`, `completed`, `applied`, `discarded`, `failed` and `timed_out` each stage one record in the same transaction. The flow calls `Audit` with the decoded state and result for `ready`, `completed`, `applied` and `discarded`. Submission, `failed` and `timed_out` use the run ID as subject without calling `Audit`. Failure detail includes the code when available. `hide` removes its named keys from the detail. A move to `running` and ignored or repeated work stage no record.

The flow records the run's city. Submission and decisions use the route caller, callbacks use the authenticated partner, and dispatch, polls, sweeps, event completions and the relay use `system:<feature>` with the flow's name.

An audited startup `ensure` saves an intent for the region and, on tenant schedules, the city before calling the outside service. Its audit subject is the SHA-256 hash of the feature name and canonical desired JSON. A timeout or unavailable service leaves the intent open. A retry reopens a refused or unconfirmed intent before the outside call and keeps its earlier audit records. Repeating an accepted, matching or reconciled definition still calls the outside service and publishes no second record.

| Contract | Meaning |
|---|---|
| `platform.EnsureIntentStore` | The store adapter saves the definition and exposes open intents for the deployment region. |
| `audit.detail.outcome` | `accepted`, `same` or `refused` for the startup call. `reconciled` or `unconfirmed` for recovery. |

At startup, even when the regional switch is off, the runtime reads the stored definition from each open intent and checks it against the outside service. An equal definition records `reconciled`, a different one records `unconfirmed`, and an absent definition deletes the intent without a record. If the read fails or the handle is missing, startup logs the error and keeps the intent open. Intent closure, the audit event and its configured deliveries commit together.

### 2.3 `Validate`

```go
func Validate(input Input) error
```

**Decide:** which arguments, or combinations of arguments, are wrong.

**The build:** calls it before it reads or writes anything. It answers 400 with the field that you name.

```go
func Validate(input Input) error {
	if input.Amount <= 0 {
		return platform.FieldError{Field: "amount", Message: "must be more than 0"}
	}
	return nil
}
```

**Mistakes to avoid:**
- Do not read the store. `Validate` checks only the request.
- Return the first wrong field. Use the field's JSON name.
- Return `nil` when there is nothing to check. Do not remove the function.

### `Restrict` (with `"restrict": true`)

```go
func Restrict(flags factory.Flags, input Input) error
```

Return a `platform.FieldError` when the resolved city's flags disallow an argument.
The build calls this contract after `Validate` and before authorization, idempotency
and the transaction. Use a parameter name such as `flagValues` to keep the generated
`flags` package visible.

Read generated names with `On`, `Text` or `Number`, matching the registry types
`bool`, `text` and `number`. List every flag you read in the feature declaration.
`Restrict` and `env.Flags` share the values captured for the unit. The build evaluates
with the city and region and records provider errors in `flag_defaults_total` when a
meter is configured. A provider error uses the registry default.

A service with an active flag-reading feature starts only after the provider is
ready. With platform files, the in-process provider takes its first dataset from
`flags/dataset.json` and reloads at the deployment's `Intervals["flags"]` interval.

### 2.4 `Authorize`

```go
func Authorize(caller platform.Identity, input Input) error                     // without a resource
func Authorize(caller platform.Identity, resource Resource, input Input) error  // with a resource
```

**Decide:** whether this caller may do this, to this resource.

**The build:** has already checked the token and the roles in `feature.json`. A resource of another tenant is never found: the caller gets 404 before `Authorize` runs.

```go
func Authorize(caller platform.Identity, proposal Resource, _ Input) error {
	if caller.UserID != proposal.Officer {
		return factory.Forbidden("this approval is assigned to another pricing officer")
	}
	return nil
}
```

**Mistakes to avoid:**
- Do not check the tenant. The build does it.
- Do not repeat the roles of `feature.json`. Check only what the roles cannot: the owner, the state of the resource.
- Return `factory.Forbidden`, not `factory.NotFound`, for a caller of the same tenant.

### 2.5 `Same` (with `"idempotent": true`)

```go
func Same(input Input) any
```

**Decide:** what makes two requests the same operation.

**The build:** stores the first answer with the key and the value of `Same`, in the same transaction as the work. It returns the stored answer, with its status, for a repeat. The same key with a different value gives 422. Requests with the same key at the same moment wait for each other, so the work runs once.

```go
func Same(input Input) any {
	return Output(input)
}
```

**Mistakes to avoid:**
- Do not include a value that changes between retries of the same operation, such as a time.
- The key is per tenant. Do not add the tenant.

### 2.6 `Steps` (`"work": "steps"`, the default)

```go
func Steps(ctx context.Context, env factory.Env, input Input) (Output, error)                     // without a resource
func Steps(ctx context.Context, env factory.Env, resource Resource, input Input) (Output, error)  // with a resource
```

**Decide:** what the operation reads and writes, and what it answers.

**The build:** runs it in one transaction. Everything that it writes commits together, or nothing does. The events that it publishes go out only after the commit.

```go
func Steps(_ context.Context, _ factory.Env, tariff Resource, _ Input) (Output, error) {
	return Output{ID: tariff.ID, Name: tariff.Name}, nil
}
```

**Mistakes to avoid:**
- Return the error of a service as it is. The build gives the right answer (503 or 422).
- Do not catch an error and continue. An error must roll back the transaction.
- A read-only route (`GET`) also uses `Steps`. It reads and answers.

#### Reading files after Steps

Declare `{"reports":{"scope":"tenant"}}` in `buckets.json` and configure the same scope in `SC_BUCKETS` or `Dependencies.Files`. The route can then declare the buckets it reads.

```json
{"kind":"http","route":"GET /reports/{id}","permission":"read","work":"steps","readonly":true,"files":["reports"]}
```

```go
func ReadFiles(ctx context.Context, files platform.ReadFiles, input Input, output *Output) error
```

Use `Steps` to look up and authorize an object name. Carry it in `Output`, using a field tagged `json:"-"` to keep it private. For a file-only answer, `Steps` can return an empty `Output`. Once the read-only transaction closes, the runtime calls `ReadFiles` on every request, including cache hits. An error fails the request. The answer cache stores only the result of `Steps`, so a new link can be issued on every request. Regional and idempotent routes cannot declare this hook.

`platform.ReadFiles` exposes `Open`, `Info` and `SignedURL` for the request's tenant and listed buckets. Close every reader returned by `Open`. For example, a hook can set a link with the following code.

```go
link, err := files.SignedURL(ctx, "reports", output.Name, time.Minute)
if err != nil {
	return err
}
output.URL = link
return nil
```

### 2.7 `Apply` (`"work": "apply"`)

```go
func Apply(ctx context.Context, env factory.Env, resource Resource, input Input) (Resource, Output, error)
```

**Decide:** how the change turns the current resource into the next one.

**The build:** reads `If-Match` (428 when missing). It answers 412 when the version is not the current one, also when another request changes the resource at the same moment. It writes the resource that you return, with the version check. It sends the new version in `ETag`.

```go
func Apply(_ context.Context, env factory.Env, tariff Resource, input Input) (Resource, Output, error) {
	tariff.DailyCap.Int64, tariff.DailyCap.Valid = input.DailyCap, true
	tariff.UpdatedAt.Time = env.Clock.Now()
	return tariff, Output{ID: tariff.ID, DailyCap: input.DailyCap}, nil
}
```

**Mistakes to avoid:**
- Do not write the resource with `env.Tx.Put`. Return it. The build writes it.
- Do not compare versions. The build does it.

### 2.8 `Claim` (`"work": "claim"`)

```go
func Claim(ctx context.Context, env factory.Env, resource Resource, input Input) (Resource, Output, error)
```

**Decide:** whether a facility can take a place in a price pilot.

**The build:** locks the resource's row before it reads it. Two requests cannot claim the last place in the same pilot. It writes the resource that you return.

```go
func Claim(_ context.Context, _ factory.Env, pilot Resource, input Input) (Resource, Output, error) {
	if len(pilot.Facilities) >= pilot.Capacity || slices.Contains(pilot.Facilities, input.FacilityID) {
		return pilot, Output{}, factory.Conflict("this facility cannot claim a place in the pilot")
	}
	pilot.Facilities = append(pilot.Facilities, input.FacilityID)
	return pilot, Output(input), nil
}
```

**Mistakes to avoid:**
- Do not call `tx.Lock`. Do not write the resource with `env.Tx.Put`.
- Keep everything that is limited in the resource. The build locks only the resource's row, not a count in another row.

### 2.9 `Process` (`"work": "process"`)

```go
func Process(ctx context.Context, env factory.Env, input Input) error
```

**Decide:** what one accepted item of work does.

**The build:** answers 202 `{"accepted": true}` when it accepts the item, and 503 when the buffer is full. A worker runs `Process` later, in one transaction, with the caller and the trace id of the request. When the service stops, it does every accepted item first. Nothing accepted is lost.

```go
func Process(ctx context.Context, env factory.Env, input Input) error {
	facility := tables.Facility{ID: input.ID, ZoneID: input.Zone, Name: input.Name, Kind: input.Kind}
	facility.UpdatedAt.Time, facility.UpdatedAt.Valid = env.Clock.Now(), true
	_, err := tables.Facilities.Put(ctx, env.Tx, facility, platform.Any)
	return err
}
```

Tracked work uses durable admission and generates a status route:

```json
{
  "route": "POST /cities/{city}/tariff-rollbacks",
  "tenant": {"from": "path", "param": "city"},
  "permission": "write",
  "work": "process",
  "capacity": {"waiting": 10, "workers": 2},
  "tracked": {
    "route": "GET /cities/{city}/tariff-rollbacks/{operation}",
    "attempts": 3,
    "timeout": "10m",
    "retain": "720h"
  },
  "idempotent": true
}
```

An idempotent declaration also requires `Same`. Admission commits the operation, regional capacity, River job and principal bound accepted answer before returning 202 with `Location`. A matching repeat during retention gets the first answer. Any caller with the city's current read grant can read its operation status. Regional status reads require a declared global role on the route and are scoped to the deployment region. Both return only the shared `Status` envelope. Omit `tracked` to keep the existing in process queue behavior.

At `finishedAt + tracked.retain`, a terminal status and its acceptance stop being served. A River cleanup job runs at leader startup and hourly, deleting expired terminal operation records and their keyed acceptances in the same city transaction.

The worker restores the principal, trace and city scope from the acceptance record. `func OperationID(ctx context.Context) string` returns the operation's stable identity to `Prepare` and `Process`. By default the business writes, optional result, `succeeded` status and River completion commit together. Redelivery can finish an already committed operation without repeating its writes.

Tracked inputs must survive JSON encoding. City selection still uses the tenant declaration. Tracked inputs reject query bindings. Regional routes also support a `path:"revision" json:"revision"` field for a submit parameter such as `{revision}`. Use exported, JSON-visible fields for all bindings. A repeated parameter in the status route is copied into `Location`. Authorization and lookup use the city or deployment region, feature and operation ID. A path parameter never grants city access.

A tracked process that needs an outside service declares `Prepared` and both functions in `contracts.go`.

```go
func Prepare(ctx context.Context, services app.Services, input Input) (Prepared, error)
func Process(ctx context.Context, env factory.Env, input Input, prepared Prepared) error
```

The worker claims the attempt, runs `Prepare` outside the transaction, then checks the attempt again before calling `Process`. A crash can repeat `Prepare`. Pass `factory.OperationID(ctx)` as the stable key for each outside write. Use a saga or flow for work that cannot safely repeat. Omit `Prepare` to keep the three-argument `Process`.

Both tracked and in-process workers support `"isolation": "serializable"` with optional `"retries": 3`. Only SQLSTATE `40001` retries the transaction. A tracked job runs `Prepare` once per job attempt, outside every transaction retry. Treat input and prepared values as immutable. The default tracked transaction uses repeatable read. Admission keeps its own transaction.

#### Returning a result

Declare a JSON-encodable `Result` in the feature package and use either signature.

```go
type Result []struct {
    ID string `json:"id"`
    Saved bool `json:"saved"`
}

func Process(ctx context.Context, env factory.Env, input Input) (Result, error)
func Process(ctx context.Context, env factory.Env, input Input, prepared Prepared) (Result, error)
```

The generated status route includes the returned value under `result` only after success, for example `"result":[{"id":"north","saved":true}]`. Encoding errors abort the transaction. All status readers can see that value, so return only public fields. An audited process with this signature uses `func Audit(input Input, result Result) factory.Change`. Existing error-only signatures omit `result` and keep their audit contract.

#### Regional fan-out

```json
{
  "route": "POST /revisions/{revision}/work",
  "roles": ["admin"],
  "tenant": {"from": "none"},
  "work": "process",
  "fanout": "tenants",
  "capacity": {"waiting": 10, "workers": 1},
  "tracked": {"route": "GET /revisions/{revision}/work/{operation}", "attempts": 3, "timeout": "10m", "retain": "720h"},
  "audit": false
}
```

Both routes require one of the declared global roles. Omit city `permission`. Without `fanout`, regional work can write only declared shared tables. With `fanout`, configure `Dependencies.Tenants` using `postgres.NewTenants(pool, deployment)`. After any regional `Prepare`, the worker lists enabled cities in that region in ID order for the attempt. Each invocation of `Process` receives the initiating principal, the current city in `env.Caller.Tenant` and a separate transaction under that city's forced row-level security. The author cannot choose another scope.

Each city commits independently with a completion record. An error stops the pass and earlier commits remain. A job retry lists enabled cities again and reuses committed results. Regional status becomes `succeeded` after the pass completes. A typed result is an object keyed by city ID, or `{}` for an empty pass. Expiration removes the city completion records along with the regional status.

#### Tracked multipart uploads

Add `"request": {"format":"multipart","bucket":"imports","fileField":"file","maxBytes":1048576,"accept":["text/csv"]}` to a tracked city process. Configure `Dependencies.Files` and declare `"imports":{"scope":"tenant"}` in `buckets.json`. Bind metadata with fields such as ``Revision string `form:"revision" json:"revision"` `` and use `Parse` to populate rows. Multipart form fields accept `string`, `int` or `int64`. A parsed rows field can use `json:"-"`.

The request checks the upload bounds and media type, binds metadata and runs `Parse`, validation and authorization. Admission saves immutable file bytes before the database transaction. The operation stores the fields bound before parsing, a scoped object reference, filename, media type, size and checksum. The worker reopens the bounded object, verifies its size and SHA-256 and repeats `Parse` before `Prepare` or `Process`. Keep `Parse` deterministic and free of side effects. Idempotency includes the filename, media type and checksum alongside `Same`. Configure a bucket lifecycle for `tracked-` objects that outlasts the job retry window. Object writes can survive rejected admission, and database retention does not delete objects.

#### Worker lifecycle

Tracked work requires a writable transaction. Transient errors use the job's attempt budget, and delayed retries count toward waiting capacity. Refusals end the operation immediately. A terminal status contains a fixed `error.code` of `refused`, `failed`, `discarded` or `cancelled`. Status reads reconcile discarded and cancelled jobs with River after a worker crash.

Configure `platform.Dependencies.Jobs` with `postgres.NewWorkerJobs(pool, river.Config{})` and `Operations` with `postgres.Operations{}`. The service registers each enabled tracked feature's queue and worker limit before it starts River.

The rollback example reads a city-scoped document in `tariff-revisions`, keyed by the requested `revision`. The document contains the saved tariff rows. The worker restores those rows and stages a rollback event in one transaction.

**Mistakes to avoid:**
- The submit response only confirms admission. Check everything you can in `Validate` and `Authorize`.
- Do not start a goroutine. The workers are the build's.

### `Ask` (`"work": "ask"`)

```go
func Ask(ctx context.Context, services app.Services, input Input) (Output, error)
```

`Ask` forwards the validated and authorized request to an outside service. The outside call runs outside a store transaction and holds no database connection while waiting. Calls use the service policy and its circuit breaker; an unavailable service answers 503 and a refusal answers 422. `ask` takes no resource, idempotency, optional answer or isolation setting.

### 2.10 `Optional` (`"optional": true`)

```go
func Optional(ctx context.Context, services app.Services, input Input, output *Output) error                     // without a resource
func Optional(ctx context.Context, services app.Services, resource Resource, input Input, output *Output) error  // with a resource
```

**Decide:** which parts of the answer the feature can live without, and how to get them.

**The build:** calls it after the commit. When it returns an error, the build answers without those parts, with `"degraded": true` in the JSON. A failure in `Steps` still fails the request: the feature needs what `Steps` gets.

```go
func Optional(_ context.Context, _ app.Services, history Resource, _ Input, output *Output) error {
	active := 0
	for _, promotion := range history.Promotions {
		if promotion.Status == "active" {
			active++
		}
	}
	output.ActiveCount = &active
	return nil
}
```

**Mistakes to avoid:**
- Get the required parts in `Steps`, and only the optional parts here.
- Change `output` only when everything succeeded.
- `Output` must be a struct. An idempotent feature cannot be optional: the build stores its answer.

### 2.11 `Transient` (optional)

```go
func Transient(err error) bool
```

**Decide:** which failures of another service may be retried.

**The build:** without `Transient`, it retries only `platform.ErrUnavailable` and `platform.ErrTimeout`. It never retries `platform.ErrRejected` by default. Each retry waits longer, with jitter. After `failures` failures in a row, the circuit breaker opens: calls fail at once with 503, until a test call after `cooldown` succeeds. The whole service shares the breaker.

```go
func Transient(err error) bool {
	return errors.Is(err, platform.ErrUnavailable) || errors.Is(err, platform.ErrTimeout)
}
```

**Mistakes to avoid:**
- Never return true for `platform.ErrRejected`: a refusal does not pass.
- Write `Transient` only when the default does not fit.

---

### 2.12 `Filter` and `Show` (`"work": "list"`)

```go
func Filter(caller platform.Identity, input Input) store.Filter[Row]
func Show(row Row) Output
```

`Filter` selects which rows the caller sees within the resolved city. `Show` projects one row into an item without reading data. The list answer contains `items`, plus `next` when another page exists and `total` when `list.count` is enabled.

The query accepts `sort`, `size` and `after`. Pass the opaque `next` value as `after` with the same sort. Invalid values return 400. Each page uses a read-only repeatable-read transaction so the items and total share a snapshot. Later pages read a new snapshot and continue strictly after the last key. The total counts the filter before the cursor.

### 2.13 Serializable writes

Each retry reruns the transactional work in a fresh transaction. Failed attempts roll back their writes and staged events. An exhausted synchronous request returns 409. A process has already returned 202 and reports its outcome through the worker. The `store_retries_total` counter increases for each retry. Keep external effects out of the transactional work.

### 2.14 Uploads and downloads

```go
func Parse(file factory.File, input *Input) error
func Format(output Output) (factory.Download, error)
```

`Parse` runs before validation and before any transaction. Multipart requests need exactly one file under `request.fileField`; raw requests use their body as the file. The runtime enforces `request.maxBytes`, checks `request.accept`, strips directory components from the filename and returns 400 for a missing or invalid file and 415 for an unaccepted media type. JSON decoding reads the configured bound plus one byte, so a valid prefix followed by excess bytes returns 413.

`Format` runs after the transaction commits. The runtime checks the media type and `response.maxBytes`, then writes `Content-Disposition` with RFC 6266 formatting, `Content-Type`, `Content-Length` and `X-Content-Type-Options: nosniff`. A formatting error returns the normal safe JSON 500 before any response headers are sent. Optional and process work cannot return a file.

`factory.DecodeTable(reader, maxBytes, maxRows)` recognizes gzip input and bounds the decompressed bytes and row count. File-backed imports receive the decompressed stream directly from the file adapter and apply the same CSV bounds.

`platform.Files` is backed by `gocloud.dev/blob`. `buckets.json` declares whether each bucket is tenant or region scoped. Tenant objects are stored below their city name. Saves verify the SHA-256 of stored bytes, write atomically, and may use `platform.SaveOptions{IfAbsent: true}`. Names ending in `.gz` are compressed on save and decompressed on open. The transactional `factory.Env` has no file handle. Use `factory.NewFiles` for bounded preparation outside a write transaction.

`platform.Files` embeds `platform.ReadFiles` and adds `Save`. Storage adapters implement the following method.

```go
SignedURL(ctx context.Context, bucket, name string, ttl time.Duration) (string, error)
```

The URL grants GET access to a single tenant object. Treat it as a bearer credential. The TTL must be positive and at most `platform.MaxSignedURLTTL` (one hour). Supply a single filename without directory components. Signing does not check existence. Use `Info` first when that matters. Go Cloud signs the scoped key. For offline tests, `mem://`, `file://` and `fake.NewFiles("reports")` provide signed links on `files.invalid` without hosting a download server. For reproducible tests set the satellite `mtcblob.Config.LocalSigner` to a Go Cloud `fileblob.URLSigner` with a fixed test key and control time with `testing/synctest`. A configured driver signer takes precedence.

## Part 3. Sagas (`"kind": "saga"`)

A saga coordinates steps and can compensate completed steps if a later step fails. The promotion example plans capacity and funding, then checks the garage’s consent before activating the offer.

### 3.1 `feature.json`

```json
{
  "kind": "saga",
  "route": "POST /price-pilots/{id}/promotions",
  "permission": "write",
  "deadline": "10s",
  "status": 201,
  "steps": [
    {"name": "plan-capacity", "undo": true},
    {"name": "plan-funding", "after": ["plan-capacity"], "undo": true},
    {"name": "check-consent", "after": ["plan-funding"]}
  ]
}
```

| Field | Meaning |
|---|---|
| `deadline` | one deadline for the whole saga |
| `steps` | the steps of the saga and their dependencies. |
| `steps[].name` | the step's name. The step `reserve` needs the functions `StepReserve` and, with `undo`, `UndoReserve`. |
| `steps[].after` | the steps that must finish first. Steps that wait for nothing start together. |
| `steps[].calls` | the service that the step calls. Its policy (and its breaker) applies to the step. |
| `steps[].undo` | the step has an undo |

### 3.2 What the build guarantees

- A saga always takes an `Idempotency-Key` (400 when missing). A matching repeat by the same principal returns the first answer. A changed request gets 422, and a principal mismatch gets 409.
- A step starts when the steps in its `after` finish. Independent steps run in parallel.
- When a step fails, no new step starts. Every finished step is undone in the reverse order of finishing, once each. The caller gets the failure's answer.
- The deadline covers the whole saga. Each call gets only the time that is left. After the deadline, no step starts, and the build undoes the finished steps. The undos run even after the deadline.
- The build stores the state after each step and each undo. After a crash, the service finishes or undoes every saga that it did not complete when it starts again.
- The build retries a step that fails with a transient error, with its service's policy.
- A step can run again after a retry or a crash. **So each step must give `key` to the service, as the call's idempotency key.**

### 3.3 The functions

```go
func Validate(input Input) error
func Authorize(caller platform.Identity, input Input) error
func Same(input Input) any
func Begin(caller platform.Identity, input Input) State
func Begin(ctx context.Context, env factory.Env, input Input) (State, error) // alternative with a lookup
func StepReserve(ctx context.Context, services app.Services, key string, state *State) error
func UndoReserve(ctx context.Context, services app.Services, key string, state State) error
func Finish(ctx context.Context, env factory.Env, id string, state State) (Output, error)
func Transient(err error) bool // optional
```

`Validate`, `Authorize`, `Same` and `Transient` are as in Part 2. `Authorize` gets no resource.

**`Begin`.** Decide what the saga starts with. Copy what the steps need from the caller and the input, such as `caller.UserID`. The steps do not get the caller.

Choose one `Begin` signature. The generator wires the second to `SagaEndpoint.BeginRead`. It checks the stored principal and fingerprint under the saga key lock. Only a new run calls the lookup, in a short PostgreSQL read-only transaction under the resolved tenant's forced row-level security. A lookup error leaves the key free for a retry. The PostgreSQL store holds the document lock across the read and the separate insert of the initial state, then releases the connection before any step runs.

Store the previous value or version in `State`. When the input already matches, return `nil` from the step before making its outside call. Guard its undo the same way. Check the version in `Finish` if a concurrent update would invalidate the decision. A failed `Finish` triggers compensation. Replays of completed or compensated runs return the stored outcome. An interrupted run resumes from the saved state. Neither replay nor recovery calls `Begin` again.

**`Step<Name>`.** Decide what the step does. Call one service, with `key`. Write what later steps need into `state`.

```go
func StepPlanFunding(_ context.Context, _ app.Services, _ string, state *State) error {
	state.Contribution = state.Capacity * state.Request.ContributionPerSpace
	return nil
}
```

**`Undo<Name>`.** Decide how to undo the step. It gets the state after the last step that succeeded. The promotion example stages its funding in saga state, so the undo acknowledges discarding the plan.

```go
func UndoPlanFunding(_ context.Context, _ app.Services, _ string, _ State) error { return nil }
```

**`Finish`.** Decide what the saga writes when every step succeeded, and what it answers. `id` is the saga's id: use it as the new resource's id. It runs in one transaction, like `Steps`. An error undoes every step.

```go
func Finish(_ context.Context, env factory.Env, id string, state State) (Output, error) {
	promotion := Output{ID: id, Status: "active", Contribution: state.Contribution}
	if _, err := env.Tx.Put("promotions", id, promotion, platform.Absent); err != nil {
		return Output{}, err
	}
	event := parking.HistoryEvent{PilotID: state.PilotID, Sequence: state.Request.Sequence, Officer: state.Officer, Promotion: promotion}
	return promotion, env.Publish("pilot.promotion-history", event)
}
```

**Mistakes to avoid:**
- Always give `key` to the service. The receiving service uses the key to deduplicate a repeated operation after a crash.
- Two steps that run at the same time must write **different fields** of `State`. When both write the same field, the saga fails with an error.
- Do not retry in a step. Do not write a timeout. The build does both.
- An undo must succeed when the thing is already undone, or was never done.
- Do not write to the store in a step. Steps call services. `Finish` writes.
- `Undo` gets the state by value. A change to it is not kept.

---

## Part 4. Consumers (`"kind": "consumer"`)

A consumer handles the messages of one topic. The queue delivers each message **at least once**: the same message can arrive again.

### 4.1 `feature.json`

```json
{
  "kind": "consumer",
  "topic": "promotion.events",
  "mode": "once",
  "concurrency": 0,
  "attempts": 3
}
```

| Field | Meaning |
|---|---|
| `topic` | the topic. One consumer for each topic. |
| `ingress` | Consumer or projection delivery settings. `kind` is `queue` by default or `push`; push requires a POST `route`. `protocol` defaults to `cloudevents`. Push cannot use `skipMissingQueue`. |
| `attempts` | the deliveries before a message that keeps failing goes to the dead letter queue |
| `mode` | `once` by default, using `Identify`. Use `latest` with `Stamp` to apply only strictly newer snapshots. |
| `concurrency` | Maximum in-flight deliveries per replica for a consumer or projection. A nonnegative whole number. Zero uses the platform default. For pull ingress the subscription carries the limit to the queue. |
| `file` | CSV import settings for a queue consumer in `once` mode. Requires `exclusive`. |
| `file.bucket` | Bucket containing the object. Requires a read grant in `files`. |
| `file.name` | Name of the string JSON field of `Event` that contains the object key. |
| `file.format` | Use `csv` for plain or gzip-compressed CSV. |
| `file.maxBytes` | Positive maximum number of decompressed bytes, at most the import bucket's grant limit. |
| `file.maxRows` | Positive maximum number of CSV rows, including a header when present. |
| `exclusive` | Set to `"region"` for a file consumer. Only one replica in the region can prepare or commit a delivery for the feature at a time. |
| `files` | Bucket grants for the file consumer. |
| `files.<bucket>.mode` | The mode of each bucket grant. The import bucket requires `read`. |
| `files.<bucket>.limit` | Positive read or write size limit in bytes for each granted bucket. |
| `flags` | the flags that `Handle` reads for the message's city. |
| `calls` | the policy of each service, as in Part 2 |
| `skipMissingQueue` | for consumers and projections, set `"skipMissingQueue": true` to skip a missing topic at start-up. A missing required topic or a broker inspection error fails `Start`. |

For example, the parking search-time forecast consumer declares
`"ingress": {"kind": "push", "route": "POST /push/data-platform/zone-search-time", "protocol": "cloudevents"}`.
Register the protocol in `Dependencies.PushProtocols` with a verifier scoped to
the push audience. Enable the example with the `receive-zone-search-time` region
switch and provide the PostgreSQL store, River workers, and a dead-letter broker.
CloudEvents carries the event body as data, and accepts a
`tenant` extension for envelope tenancy and a positive `attempt` extension for
sender-supplied delivery counts. The runtime acknowledges completed or
dead-lettered deliveries with HTTP 200 and asks the sender to retry with HTTP 503.
When the attempt is omitted, PostgreSQL records failures by resolved city, topic,
and the delivery ID derived from the CloudEvents source and ID. Unresolved
deliveries have a separate empty city scope. PostgreSQL row security enforces
the scope. A River job deletes counts that have seen no failures for seven days.

| Pull queue contract | Meaning |
|---|---|
| `mtcpubsub.Queue.Run` | Serves the subscriptions enabled by service `Start` until the host cancels its context or a receive fails. Close the queue after `Run` returns. |

For Google Pub/Sub pull ingress, each topic names a subscription. The adapter
reads the tenant and trace ID from the `tenant` and `trace-id` attributes.
Grant publish access only to publishers trusted to supply the city tenant.
When Pub/Sub omits the delivery attempt, the PostgreSQL store counts failures by
resolved city, topic and Pub/Sub message ID. A dead-letter publish carries the safe `reason`
attribute, and the original delivery is acknowledged after that publish succeeds.
Enabled push or pull consumers that use the PostgreSQL fallback counter require
a job adapter. The service registers the shared attempt cleanup job at startup.

### 4.2 What the build guarantees

For each delivery, in this order:

1. It takes the trace id from the message, or makes one.
2. With `envelope`, it checks the message tenant. With `payload`, it decodes `Event` first and calls **`Tenant`**. Missing and reserved tenants, malformed bodies and tenant `FieldError` results go to dead letters at once.
3. In `once` mode it calls **`Identify`**. It acknowledges a message with an id it already handled and records each new id in the transaction that runs **`Handle`**.
4. In `latest` mode it calls **`Stamp`**. An empty key or zero timestamp goes straight to dead letters. The runtime truncates the timestamp to microseconds and advances the watermark with a conditional upsert in the city's transaction. An older or equal timestamp is acknowledged as `stale`. A newer timestamp advances the watermark and calls **`Handle`** in the same transaction. Watermarks have no age limit.
5. On success, it acknowledges the message.
6. A latest-mode write conflict consumes an attempt and asks for redelivery until `attempts`, then goes to dead letters. **`Poison`** can send other failures to dead letters at once, with a safe reason. Remaining failures use the same attempt limit.
7. It writes one log line.

With a positive `concurrency`, the runtime waits for a slot before processing the delivery. If the context ends during the wait, a pull delivery is retried and a push delivery receives HTTP 503.

A file consumer requires `Dependencies.Region` at start-up. After resolving the city and identity, the runtime acquires the PostgreSQL session lock for the region and feature. It opens, decodes and closes the city's file before opening the write transaction on the lock's connection. The runtime verifies lock ownership during the read, after decoding, and as the first statement inside the transaction. Contention or loss of the lock asks for redelivery even at the attempt limit.

Ending preparation closes the file stream. Invalid gzip headers, bad checksums
and truncated data in a complete object are file field errors. Interrupted
source reads follow the delivery attempt policy.

### 4.3 The functions

```go
func Tenant(event Event) (string, error) // required for tenant.from payload
func Identify(event Event) string // required in once mode
func Stamp(event Event) (string, time.Time) // required in latest mode
func Handle(ctx context.Context, env factory.Env, event Event) error
func Poison(err error) bool      // optional
func Transient(err error) bool   // optional
```

A consumer in `once` or `latest` mode can declare `Prepared` and these two functions to use an outside service.

```go
func Prepare(ctx context.Context, services app.Services, event Event) (Prepared, error)
func Handle(ctx context.Context, env factory.Env, event Event, prepared Prepared) error
```

The runtime calls `Prepare` after resolving the tenant and identity or stamp, before opening the transaction that checks the marker or watermark. Duplicate and stale deliveries can therefore repeat `Prepare`. Use `Identify(event)` as the stable key for an outside write in `once` mode. In `latest` mode use a stable event identity and account for out-of-order deliveries. Use a saga or flow if the call cannot safely repeat. A preparation error follows the delivery failure policy and leaves the marker or watermark unchanged.

For a file consumer, use this signature for `Handle`. It receives the decoded rows in file order.

```go
func Handle(ctx context.Context, env factory.Env, event Event, rows [][]string) error
```

**`Tenant`.** Return the city from the decoded event. Consumers and projections use this city for their transaction and log. A transient resolution failure follows the feature’s retry policy.

**`Identify`.** Decide the id that recognises a message that arrives again. Use the id that the sender gives the event, not a value that changes between deliveries.

**`Stamp`.** Return the entity's key and the timestamp from the producer. Declare only the contract for the chosen mode. For example, `sync-parking-facilities` uses each facility's id and the asset register's update time.

**`Handle`.** Decide what one message changes. `env.Caller` holds only the tenant.

```go
func Handle(_ context.Context, env factory.Env, event Event) error {
	if event.ID == "" || event.PromotionID == "" {
		return platform.FieldError{Field: "event", Message: "must identify the event and the promotion"}
	}
	var status string
	switch event.Type {
	case "promotion.joined":
		status = "joined"
	case "promotion.withdrawn":
		status = "withdrawn"
	default:
		return platform.FieldError{Field: "type", Message: "is not a participation event"}
	}
	var promotion parking.Promotion
	version, err := env.Tx.Get("promotions", event.PromotionID, &promotion)
	if err != nil {
		return err
	}
	promotion.Status = status
	_, err = env.Tx.Put("promotions", event.PromotionID, promotion, version)
	return err
}
```

**`Poison`.** Decide which failures will never succeed. Without `Poison`, these go to the dead letter queue at once: a `platform.FieldError`, `platform.ErrRejected`, and a `factory` error with a 4xx status (`factory.NotFound` included).

**`Transient`.** Override the retry decision for outside service calls made by `Handle`, as in Part 2.

**Mistakes to avoid:**
- Return every error. Do not acknowledge a message that failed.
- Let the runtime deduplicate by `Identify` or order snapshots by `Stamp`.
- A row that is missing now can arrive later. Return `platform.ErrNotFound` as it is: the build retries it. Return `factory.NotFound` only when the row can never arrive.

---

## Part 5. Projections (`"kind": "projection"`)

A projection keeps a read model (a **view**) from the events of one topic. A route reads the view with `"resource": {"view": ..., "param": ...}`.

### 5.1 `feature.json`

```json
{
  "kind": "projection",
  "topic": "pilot.promotion-history",
  "view": "pilot_history",
  "attempts": 3
}
```

| Field | Meaning |
|---|---|
| `view` | the view's table. |

`topic`, `attempts` and `concurrency` are as in Part 4.

### 5.2 What the build guarantees

The build applies each event to the view of its key **once, and in the order of its sequence**. An event that arrives early waits in the view until the events before it arrive. The build skips an event that it already applied. A replay of every event gives the same view. Dead letters work as in Part 4.

### 5.3 The functions

```go
func Order(event Event) (string, int64)
func Project(view View, event Event) (View, error)
func Poison(err error) bool // optional
```

**`Order`.** Return the key of the view that the event changes, and the event's sequence for that key. Sequences start at 1 and have no gaps. An event without a key or a sequence goes to the dead letter queue.

**`Project`.** Return the view after one event. The first event gets an empty view.

```go
func Project(view View, event Event) (View, error) {
	view.Officer = event.Officer
	index := slices.IndexFunc(view.Promotions, func(promotion parking.Promotion) bool {
		return promotion.ID == event.Promotion.ID
	})
	if index < 0 {
		view.Promotions = append(view.Promotions, event.Promotion)
	} else {
		view.Promotions[index] = event.Promotion
	}
	return view, nil
}
```

**Mistakes to avoid:**
- `Project` reads nothing and calls nothing. It uses only the view and the event. Otherwise a replay can give a different view.
- Do not use the clock in `Project`. Put the time in the event.

**The route that reads the view.** The route's `Resource` type has the fields of the `View`. Its `Steps` answers from the resource. See `show-pilot-history`.

---

## Part 6. When no contract fits

The contracts are a closed vocabulary. The team adds a contract when a need is new. **You do not add contracts, and you do not write plumbing.**

When the task needs something that no contract in this reference covers, do these steps:

1. Stop. Do not write the plumbing in `contracts.go`. Examples: a goroutine, a timer, an HTTP client, a signature, a loop that retries.
2. Write `REQUEST.md` in the feature's folder, with these sections:

   ```markdown
   # Request for a contract

   ## The need
   What the feature must do that no contract covers. Quote the task.

   ## Why no contract fits
   The contracts you checked, and why each one does not fit.

   ## The decision the contract asks for
   The one decision that the feature makes. The build does everything else.

   ## The proposed signature
   func Name(...) ...

   ## What the build must guarantee around it
   The plumbing that the team writes once: timing, retries, storage, order.
   ```

3. Write the parts of the feature that the contracts already cover.
4. Stop and report that the feature waits for the contract.

A human reads the request, adds the contract to the build and to this reference, and gives the task back to you.

### Flow storage

Declare a flow with `"kind": "flow"`. The submission requires a city write grant and an
`Idempotency-Key`. `Begin`, the initial run, the configured submission audit and its stored 202 answer share a transaction.
The `Location` header is present only when the flow declares a status route and points to that run. An equivalent submission by the same
principal replays the original answer. A different principal gets 409, a different `Same`
value gets 422 and a missing key gets 400.

| Field | Meaning |
|---|---|
| `routes` | The submission route and the routes enabled for this flow. |
| `routes.submit` | A `POST`, `PUT`, `PATCH` or `DELETE` route. Path parameters can bind to `Input`. |
| `routes.status` | Optional. A `GET` route with `{runId}` in the same city scope. Its other parameters must appear in `routes.submit`. |
| `routes.callback` | Required in callback mode only. A `POST` route with one `{runId}` or a path without it when `CallbackRunID` is defined. It can also have the path parameter of the city, and that city must match the run. |
| `routes.apply` | Required with review. A `POST` route with `{runId}` and the city parameter when the city comes from the path. |
| `routes.discard` | Optional with review. A `POST` route with `{runId}` and the city parameter when the city comes from the path. |
| `completion` | Required completion settings. |
| `completion.mode` | In `poll` the runtime asks the outside service for the outcome. In `callback` the partner sends a signed body. In `event` a topic carries the completion. |
| `completion.topic` | Required in event mode only. A single consumer, projection or flow can consume the topic. |
| `attempts` | Required and positive in event mode only. The number of deliveries before a failing completion goes to the dead letter queue. |
| `callbackAuth` | Required in callback mode only. Configures the partner signature check. |
| `callbackAuth.kind` | Must be `hmac`. |
| `callbackAuth.partner` | The nonempty ID of the partner allowed to complete the run. |
| `callbackAuth.maxSkew` | Required positive duration for the signature time window. |
| `callbackFile` | Optional in callback mode. The signed request body is a raw file and `Callback` must be an alias of `factory.StoredFile`. |
| `callbackFile.bucket` | Required bucket declared in `buckets.json`. |
| `callbackFile.maxBytes` | Required positive limit on the raw body in bytes. |
| `callbackFile.types` | Required list of accepted media types from the request's `Content-Type`. |
| `maxAge` | Positive duration that determines `expiresAt` at submission. |
| `dispatch` | Required in poll mode and optional in callback mode. If present, supply all three settings. |
| `dispatch.attempts` | The maximum job attempts, at least 1. |
| `dispatch.timeout` | Positive attempt timeout shorter than `maxAge`. |
| `dispatch.workers` | The worker count, at least 1. |
| `retain` | Positive duration measured from the end of the run. |
| `stateVersion` | The saved state version, at least 1. |
| `guard` | Optional protection for one row while the run is open. |
| `guard.row` | A city table in `store/tables`. Use hyphens in the declaration, as in `price-pilots`. |
| `guard.param` | The path parameter in `routes.submit` containing the row ID. Choose exactly one of `param` and `from`. |
| `guard.from` | Set to `"contract"` to get the guarded ID from `GuardKey(input)`. |
| `guard.columns` | A nonempty list of distinct columns registered for the table in `store/tables/zz_guards.json`. |
| `review` | Optional settings for a caller to review a successful result before it is applied. |
| `review.maxAge` | Required positive duration measured from the transition to `ready`. |

Flows also accept `roles`, `allowance`, `calls`, `auth`, `tenant`, `permission`, `shared`,
`environments`, `regionSwitch`, `flags`, `publish` and `audit`. The `permission` must be
`write` and `tenant.from` may be `token`, `path` or `partner`. The `calls` setting requires `dispatch`.
The status route accepts any caller with a read grant for that city and returns 404 for a missing
run or a run in another city. It returns 503 for a newer saved state version. Its envelope includes
`expiresAt` and any saved `result`. Only the public envelope is serialized.

```go
func Validate(input Input) error
func Authorize(caller platform.Identity, input Input) error
func Same(input Input) any
func Begin(ctx context.Context, env factory.Env, id string, input Input) (State, error)
func GuardKey(input Input) string // required for guard.from "contract"
func OnTerminal(ctx context.Context, env factory.Env, run platform.FlowRunSummary, state State) error // optional
func Dispatch(ctx context.Context, services app.Services, key string, state *State) error // required with dispatch
func Poll(ctx context.Context, services app.Services, state State) (factory.PollOutcome[Result], error) // mode poll
func CallbackRunID(body []byte) (string, error) // required for a callback route without {runId}
func Complete(ctx context.Context, env factory.Env, state State, callback Callback) (Result, error) // mode callback
func Correlate(event Event) string // mode event
func Complete(ctx context.Context, env factory.Env, state State, event Event) (Result, error) // mode event
func Apply(ctx context.Context, env factory.Env, state State, result Result) error // required with review
func Discard(ctx context.Context, env factory.Env, state State, result Result) error // optional with routes.discard
func Transient(err error) bool // optional with dispatch
```

`Begin` returns the initial `State` to save. It runs in the submission's transaction
with access to `env.Clock`. With `dispatch`, the run starts in `pending` and `Dispatch` sends one
outside attempt per job using the supplied key. Declare the start operation without `repeatable` in the service
catalogue. Submission commits the run and its tracked job together. The queue is named for the
flow and `Dispatch` receives `<runId>/dispatch`. `Poll` observes pending, successful or failed
outside work. All flows require `Dependencies.Flows`. Dispatch also requires `platform.TrackedJobs` at startup.

Omit `dispatch`, `Dispatch`, `Transient` and `calls` to wait directly for a callback. The 202 response
contains the run ID and state `running`, with `startedAt` equal to `acceptedAt`. The runtime registers
no dispatch worker and inserts no job for this run. The sweep still enforces `maxAge`.

A flow with the mode `callback` has `Complete` and no `Poll`. At startup it requires `Dependencies.Partners`, a store
for used signatures and the cleanup job of that store.
The partner must sign each attempt again. An invalid, stale or previously used signature gets 401.
For a route such as `POST /reviews/complete`, the runtime verifies the signature and claims it
against replay before calling `CallbackRunID` with a copy of the signed body. Extract the ID
from the payload and return a `platform.FieldError` for malformed input. A blank ID gets 400.
The runtime uses the original bytes for decoding, storage and repeat detection. A route with
`{runId}` takes the ID from the path and skips this contract.
A valid signature must identify the partner saved at submission and carry a write grant for the run's city.
Runs with an empty saved partner use the current declaration.
A mismatched partner, feature, region or city gets the same 404 as an unknown run.
The default callback body is JSON up to 1 MiB. An oversized body gets 413 and invalid JSON gets 400.
A file callback requires `Dependencies.Files`. Its body uses raw upload format and an unlisted media type gets 415.
The runtime checks the run in a read-only city transaction, then conditionally creates `<runId>-<sha256>` outside
the completion transaction. It can reuse an existing object when its checksum and size match. `factory.StoredFile`
carries the bucket, object name, content type, size and SHA-256 checksum. `Complete` gets this reference when the
runtime locks the run and commits the result, completion hash and any notification together.
`Complete` runs in the city transaction with the saved state.
An error of `Complete` rolls back the transaction. The partner can sign a retry to reuse any saved file.
A callback can complete a pending run before dispatch finishes. A successful callback saves the result and moves the run to `completed`, or to `ready` with review.
The same body bytes with a fresh signature return the current stored status for a completed or reviewed run.
A different body, a failed run or a timed-out run gets 409. At expiry a pending or running run times out and releases its guard.
A newer saved state version gets 503.

An event flow requires `Dependencies.Flows`, `Dependencies.Deliveries` and a pull subscription for `completion.topic`.
Declare at least one `publish` event routed to exactly one sink. `Begin` must stage exactly one delivery.
The run and its request delivery ID commit together. A submission audit delivery is separate from the `Begin` count.
The relay records the delivery and moves a pending run to
`running` on acceptance or `failed` on refusal or exhaustion, in one transaction. Completion can arrive
while the run is pending.

`Correlate` extracts the run ID from the decoded `Event`. The run supplies the city for `env.Caller.Tenant`.
Malformed events, empty run IDs and city mismatches go straight to the dead letter queue. An unknown
run uses its attempts. A run with a newer saved state is retried without counting an attempt. A completion
for an open run after expiry commits `timed_out` and is acknowledged. A run in `ready` or an ended state
acknowledges repeats. The result of `Complete` and any publications
commit together, or roll back on error.

With review, a successful completion saves the result and moves the run to `ready`.
Without `routes.discard`, the only decision is apply. An unapplied run expires at the review deadline.
The decision routes
require the declared roles and a city write grant. They return 404 for an unknown run in that
city and 503 for a newer saved state version. The first valid decision ends the run. Repeating
that decision returns 200 with the saved status. The opposite decision and decisions on other
ineligible states return 409. A decision after `expiresAt` ends the run as `timed_out` and
returns 409. `Apply` or `Discard` runs in the city transaction with the saved
state and result after guard removal. A contract
error rolls back the decision, the guard removal and any business writes.

A flow with a `guard` protects one row while its run is open. For example, a submission to
`POST /cities/{city}/reviews` can declare
`"guard":{"row":"price-pilots","from":"contract","columns":["starts_at"]}` and
return `input.PilotID` from `GuardKey`. The contract receives the decoded, bound, validated
and authorized input. A blank key gets 400. Include the row ID in `Same` so a changed ID cannot
replay an earlier acceptance. Both sources use the same lock. The submission first saves the
guard. Then it updates the row without a change of its values, so `Begin` reads the current row. A missing row gives 404.
A second run for the same row gets 409. PostgreSQL refuses to delete the row and to change its
key or its guarded columns, on each write path. One open run also refuses the full bulk
replacement of the table for its city, and all old rows stay. Each terminal state removes the
protection.

### Flow access in a contract

`env.Flows()` uses `env.Tx` and its city under forced row-level security. A regional transaction
or a caller whose city differs from the transaction gets `platform.ErrRejected`. Flow tables remain
closed to author SQL. A contract exposing these operations must authorize its caller.

| Method | Behavior |
|---|---|
| `Lookup(ctx, flowName, runID)` | Returns a `platform.FlowRunSummary` and an error. A missing run or a different city or flow gives `platform.ErrNotFound`. |
| `List(ctx, flowName, filter)` | Returns a page of summaries and an error. Use `platform.FlowRunFilter{}` for the first page. |
| `IsGuarded(ctx, table, rowID)` | Returns a boolean and an error. Accepts the declared table name or its SQL spelling. This check observes the current guard and acquires no lock. |
| `Retire(ctx, flowName, runID)` | Removes a terminal run, its city mapping and matching stored 202 answer. Status then returns 404 and the submission key can be reused. Open runs give `platform.ErrConflict` (409), missing runs give `platform.ErrNotFound` and read-only transactions give `platform.ErrRejected`. |

`OnTerminal` runs only on a transition to `failed` or `timed_out`. The runtime saves the new
state and releases the guard before the hook, within the same transaction. Use `run.ID` to update
a mirror row through `env.Tx`. If saved data cannot be decoded, the hook receives the zero value
of `State`. Returning an error rolls back the transition, guard removal and mirror writes together.
Ignored triggers and repeated completions skip the hook.

| Runtime contract | Behavior |
|---|---|
| `StoredFile` | The bucket, object name, content type, size and SHA-256 checksum of an uploaded callback file. |
| `FlowRun` | Records a city's run identity, request, principal, trace, job, state, result, delivery and lifecycle timestamps. The states are `pending`, `running`, `ready`, `completed`, `applied`, `discarded`, `failed` and `timed_out`. |
| `FlowRunSummary` | Contains only ID, feature, state, failure code and acceptance, start, finish and expiry times. It excludes payloads, results, principal, trace, job and delivery details. |
| `FlowRunFilter` | Optional exact `State`, exclusive `AfterID` and `Limit`. Pages use ascending ID order. Zero uses the transaction scan limit (default 1000). Negative or higher limits are rejected. |
| `FlowHistory.List` | The PostgreSQL adapter selects only summary columns for the current city and feature. |
| `FlowHistory.Retire` | The adapter deletes only terminal runs. Custom stores implement `platform.FlowHistory` for listing and retirement. Without it these operations return `platform.ErrUnavailable`. |
| `FlowGuard` | Gives the city, table and ID of a protected row, the run holding it and the acquisition time. |
| `Dependencies.Flows` | Supplies the internal `platform.Flows` store. Flow tables have no author handles and cannot be named by author SQL queries. |
| `flow_runs.state_version` | A build that changes state data or writes a completion result saves its own version. Poll and timeout scans skip rows written by a higher version. |
| `flow_runs.completion_hash` | Stores the SHA-256 of the callback body that completed the run. |
| `Flows.Insert` | Inserts a run and its city mapping together. |
| `Flows.Lookup` | Loads a run for a feature in the current city. |
| `Flows.Lock` | Loads and locks the run by ID in the current city. |
| `Flows.LockByDelivery` | Loads and locks a feature's run by its nonempty delivery ID in the current city. |
| `Flows.Save` | Saves mutable run data and increments its row version. |
| `Flows.FindTenant` | Resolves a run's city by feature, region and run ID. A regional read can resolve any city. |
| `Flows.LockGuardRow` | Locks the protected row in the current city by writing a new PostgreSQL row version with the same values. |
| `Flows.InsertGuard` | Claims a row for a run. A second claim returns `platform.ErrConflict`. |
| `Flows.GuardRun` | Finds the run holding a row in the current city. |
| `Flows.RemoveGuard` | Removes the guard of a run by run ID and returns the number of rows removed. A run without a guard gives zero. |
| `Flows.ListOpen` | Pages through `pending`, `running` and `ready` runs in state, expiry and ID order. |
| `Flows.ListExpired` | Pages through open runs whose expiry is at or before the cutoff, in the same order. |
| `Flows.PruneEnded` | Deletes the runs that ended at or before the cutoff in one city transaction, with their city mappings and stored 202 answers. It keeps the runs of a higher state version. |
| `public.guard_columns` | A table migration calls `SELECT public.guard_columns('public.<table>', ARRAY['<column>']);` to attach the `guard_columns` trigger. A later call for the same table replaces its list of columns. |
| `public.enforce_guarded_columns` | Runs with the writer's privileges. Raises SQLSTATE `SC409` when a guarded row is deleted or its tenant, ID or a named column changes. |
| `store/tables/zz_guards.json` | Maps SQL table names to the column names named in their migrations. |

### Flow state transitions

Each destination names the next state. `ignore` keeps the row and its result. `conflict` returns `platform.ErrConflict` (HTTP 409). The five terminal states keep their saved result.

| State | `dispatched` | `dispatch_failed` | `completed` | `completed_for_review` | `outside_failure` | `expired` | `applied` | `discarded` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `pending` | `running` | `failed` | `completed` | `ready` | `failed` | `timed_out` | `conflict` | `conflict` |
| `running` | `ignore` | `ignore` | `completed` | `ready` | `failed` | `timed_out` | `conflict` | `conflict` |
| `ready` | `ignore` | `ignore` | `ignore` | `ignore` | `ignore` or `failed` on decode error | `timed_out` | `applied` | `discarded` |
| `completed` | `ignore` | `ignore` | `ignore` | `ignore` | `ignore` | `conflict` | `conflict` | `conflict` |
| `applied` | `ignore` | `ignore` | `ignore` | `ignore` | `ignore` | `conflict` | `conflict` | `conflict` |
| `discarded` | `ignore` | `ignore` | `ignore` | `ignore` | `ignore` | `conflict` | `conflict` | `conflict` |
| `failed` | `ignore` | `ignore` | `ignore` | `ignore` | `ignore` | `conflict` | `conflict` | `conflict` |
| `timed_out` | `ignore` | `ignore` | `ignore` | `ignore` | `ignore` | `conflict` | `conflict` | `conflict` |

The runtime checks expiry under the run lock. Completions and outside failures at or after expiry fire `expired` on open runs. A dispatch result does the same on a `pending` run. A run entering `ready` gets a new expiry based on `review.maxAge` and keeps its guard. Apply and discard at or after the review expiry commit `timed_out` before returning HTTP 409. Apply and discard on a run whose saved state cannot be decoded commit `failed` before returning HTTP 409. Every transition into a terminal state removes the guard in the same transaction.

| Runtime contract | Meaning |
| --- | --- |
| `ErrNewerStateVersion` | The build returns HTTP 503 and leaves a run written by a higher state version untouched. |
| `ErrDeferJob` | The worker returns a job for newer flow state to the queue for 10 seconds without consuming an attempt. |
| `invalid_state_data` | When a transition cannot decode saved state, the run moves to `failed` with this safe code. |
| `flow_transitions_total` | Counts each committed state transition with `feature`, `from` and `to`. A state decode failure adds `reason=invalid_state_data`. Submissions, ignored triggers and rollbacks do not count. |

### Flow schedules

An active flow runs these tasks once for each city. `Deployment.Intervals` must give each interval, or the service does not start. A flow that its environments or its regional switch turns off needs no interval.

| Interval | Work |
| --- | --- |
| `<flow>.poll` | Only for `completion.mode` `poll`. Calls `Poll` for each `running` run, outside a transaction and with the trace of the submission. `PollPending` changes nothing. `PollDone` saves the result. An error from `Poll` leaves the run for the next tick. |
| `<flow>.sweep` | Ends each open run at or after its expiry as `timed_out`. Ends a `pending` run whose dispatch job was discarded, cancelled or removed as `failed`. For an event flow, reconciles failed and sent deliveries to `failed` and `running`, respectively. A missing delivery leaves the run pending until expiry. Deletes the runs that ended before the `retain` period. |

A tick has a deadline of one minute, or of one interval when the interval is shorter. The next tick continues where the last one stopped. An answer from `Poll` is ignored when the run changed during the call.

`PollFailed` saves its `Reason` as the public failure code when it has at most 64 characters, starts with a lowercase letter, and holds only lowercase letters, digits and underscores. Any other reason becomes `failed`.

| Runtime contract | Meaning |
| --- | --- |
| `Jobs.RetainDiscarded` | Required for active flows with dispatch or event completion. River keeps discarded and cancelled jobs for the longest active `maxAge` plus one day, and for at least seven days. |

## Part 7. Schedules (`"kind": "schedule"`)

Schedules declare a recurring city or regional task, or a startup task. A cron and interval value names an entry in deployment configuration. Cron expressions have five fields and use UTC; `-` disables a configured cron. Fixed intervals use one shared UTC bucket across replicas.

```json
{"kind":"schedule","trigger":"cron","cron":"refresh-tariff-summary","scope":"tenant","task":"run","lock":{"min":"10s","max":"4m"},"deadline":"3m"}
{"kind":"schedule","trigger":"interval","interval":"flow-poll","scope":"region","task":"run","lock":{"min":"0s","max":"30s"},"deadline":"10s"}
{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"2m"}
{"kind":"schedule","trigger":"cron","cron":"review-tariffs","scope":"tenant","task":"sweep","source":{"row":"tariffs"},"pageSize":100,"age":"24h","lock":{"min":"1s","max":"55s"},"deadline":"45s"}
{"kind":"schedule","trigger":"cron","cron":"check-driver-groups","scope":"tenant","task":"poll","source":{"row":"driver-groups"},"pageSize":100,"lock":{"min":"5s","max":"4m"},"deadline":"3m"}
{"kind":"schedule","trigger":"cron","cron":"refresh-driver-groups","scope":"tenant","task":"refresh","pageSize":100,"lock":{"min":"5s","max":"4m"},"deadline":"3m"}
```

| Field | Meaning |
|---|---|
| `trigger` | `cron`, `interval` or `startup`. |
| `cron` | The deployment cron entry name for a cron trigger. |
| `interval` | The deployment interval entry name for an interval trigger. |
| `scope` | `tenant` runs once for each city; `region` runs once for the region. |
| `task` | `run`, `ensure`, `sweep`, `poll` or `refresh`. `ensure` is startup only; the other table tasks are recurring only. |
| `source` | The table scanned by a sweep or poll. |
| `pageSize` | The number of candidates or outside observations per page, from 1 through 1,000. |
| `source.row` | The selected city table for a sweep or poll. Refresh does not accept a source. |
| `age` | An optional positive sweep duration. Subtract it from the lease acquisition time to get `Tick.Cutoff`. |
| `lock` | Lease bounds for a recurring trigger. Startup tasks have no lock. |
| `lock.min` | The minimum time a recurring occurrence remains held. For a fixed interval, it must be shorter than the interval configured at startup. |
| `lock.max` | The maximum lease lifetime; it cannot be renewed. |
| `deadline` | The positive time limit for one scoped invocation. |
| `calls` | The existing retry and breaker policies for outside services. |
| `flags` | The feature flags read by this task. |
| `shared` | Shared tables the task writes. |
| `regionSwitch` | The deployment's regional switch for this feature. |

| Type | Meaning |
|---|---|
| `Tick` | The invocation's region, optional tenant, scheduled time, start time, stable key and optional cutoff. |

`Run` performs one scheduled unit of work. `Ensure` creates or verifies an outside definition and must be safe to repeat.

```go
func Run(ctx context.Context, env factory.Env, tick factory.Tick) error
func Ensure(ctx context.Context, services app.Services, tick factory.Tick) error
func Select(tick factory.Tick) store.Filter[Item]
func Reconcile(ctx context.Context, env factory.Env, item Item, tick factory.Tick) error
func Observe(ctx context.Context, services app.Services, item Item, tick factory.Tick) (Observation, error)
func Reconcile(ctx context.Context, env factory.Env, item Item, observation Observation, tick factory.Tick) error
func Fetch(ctx context.Context, services app.Services, tick factory.Tick, page factory.PageRequest) (factory.Page[Observation], error)
func Reconcile(ctx context.Context, env factory.Env, observation Observation, tick factory.Tick) error
func Transient(err error) bool // optional
```

Use the runtime helper inside the feature's `Ensure` contract. The read derives its lookup key from the definition it receives.

```go
func Ensure[T any](ctx context.Context, desired T, create func(context.Context, T) error, read func(context.Context, T) (T, error), same func(T, T) bool) error
```

A sweep aliases the source row as `Item`, for example `type Item = tables.Tariff`. It evaluates `Select` once per invocation. It reads a page of matching keys in a short read transaction, then rereads each candidate under a row lock using the same predicate. Each item commits independently after the lease check. A failed item rolls back its changes and outbox writes.

A poll aliases the source row as `Item`. The source table requires a `generation` column that identifies each insertion. The poll reads the row, closes the transaction, calls `Observe` through resilient service handles, then locks and rereads the row. It discards the observation if the row is absent, no longer matches the filter, or has a different generation or version. Each current observation commits independently. An isolated outside failure does not stop later items.

A paged refresh calls `Fetch` with the configured limit and continuation. A page larger than the limit or a repeated nonempty continuation fails the invocation. Each item reconciles in its own scoped transaction; one item error does not roll back its neighbors. A lost lease stops the refresh immediately. The source must not infer deletion from a partial response. Remove absent items only after a complete, identified source snapshot.

The continuation key lives in `schedule_state` for each job and city. The dispatcher saves progress under the current lease and wraps at the end of the range. Failed items and rows inserted before the cursor are eligible on the next pass.

`factory.Tick` carries the region, optional tenant, scheduled time, start time and stable key. The fixed-interval occurrence is `t.Truncate(interval).UTC()`. A late dispatcher coalesces missed intervals to the latest due occurrence.

| Schedule outcome contract | Meaning |
|---|---|
| `schedule_ticks_total` | Four points per job and region, with the `outcome` attribute set to `ran`, `idle`, `skipped` or `failed`. The `feature` attribute is the job name. |
| `ScheduleTicks.Ran` | Acquired occurrences that finished successfully with work. |
| `ScheduleTicks.Idle` | Acquired occurrences that finished with no work. |
| `ScheduleTicks.Skipped` | Occurrences skipped because a lease was held at the scheduled time. |
| `ScheduleTicks.Failed` | Acquired occurrences that finished with an error or were abandoned before the next acquisition. |
| `schedule_state.ran_total` | Durable ran count for a schedule scope. |
| `schedule_state.idle_total` | Durable idle count for a schedule scope. |
| `schedule_state.skipped_total` | Durable skipped count for a schedule scope. |
| `schedule_state.failed_total` | Durable failed count for a schedule scope. |

The outcome counters start at zero on migration. The service registers the observable counter at start and unregisters it at stop. Tenant tick counts are summed within their region. Each replica exposes the same durable counts, so scrape one replica or take the maximum across replicas for each outcome.

### Step-up MFA, OIDC strength claims, and host middleware (v0.11.0)

`jwtauth` parses OIDC `sid`, `amr`, and `auth_time` into `platform.Identity.SessionID`, `AuthMethods`, and `AuthTime`. `HasMFA()` checks the authentication methods; `AuthFresh(now, maxAge)` checks their age.

HTTP and flow features can declare `requireMFA` and `maxAuthAge`. The runtime checks them before business transactions and on idempotency replays. A failed check returns a `403` `factory.ProblemError` with `code: "step_up_required"` and `nextAction: "step_up_mfa"`. The denial is sent to the access auditor for `access_audit`; recording failures fail the request when auditing is mandatory.

`host.Settings.WrapHandler` optionally wraps the service HTTP handler for extensions. Generated `-ts-client` clients accept `credentials: "include"` for BFF cookies and an optional `getToken`. `onAuthChallenge` receives the problem and response for a `401` or a `403` with `step_up_required`; returning true retries once.

### Review, delegation and reproduction bundles (v0.10.0)

A flow may declare `"review": {"distinctApprover": true, "denyAgents": true}`.  `"distinctApprover"` requires a reviewer distinct from the initiator and the initiator’s agent; `"denyAgents"` rejects agents on review decisions. The required allow audit is recorded before the transition commits; because the auditor writes outside the transaction, an audit may remain if the transaction later fails.

| Field | Behavior |
|---|---|
| `review.distinctApprover` | Requires a distinct reviewer. |
| `review.denyAgents` | Rejects agent review decisions. |

`Identity.IsDelegated()` identifies a caller with an impersonator in `Identity.Delegation`, a `*platform.Delegation` containing `ImpersonatorID`, optional `Ticket`, and optional `Reason`. `Identity.Principal()` includes both the impersonator and represented user. Delegated access is read-only and requires an access audit; `"denyDelegated"` blocks it entirely.

`platform/repro` captures bundles, sanitizes them with a caller-provided policy, and provides `LoadBundle`, `SaveBundle`, `NewMockHandler`, and `WriteTSFixture`. Review the policy and sanitized output before sharing. `go tool mtc -repro-serve [-repro-addr 127.0.0.1:8089] bundle.json` serves sanitized bundles with an inventory at `/__mtc_repro`; `go tool mtc -repro-ts bundle.json` emits a TypeScript `createReproFetch()` fixture. Both accept multiple bundle files.

### Transitive effects and trusted base (v0.12.0)

`mtc -audit` inventories public routes, no-op authorization, adapter boundaries, lint suppressions, and ambient effects reachable from transactional and pure contracts. Findings include workspace-relative locations and call chains. Anatomy snapshots include the ledger; `-anatomy-diff -fail-on HIGH` reports newly introduced transitive effects. Outside-transaction hooks are excluded from effect analysis. The syntactic call graph resolves named functions and explicitly typed concrete receivers; calls through function values, interfaces, or inferred receiver types may be missed.
