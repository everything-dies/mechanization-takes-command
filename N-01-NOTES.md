# N-01 shared service surface

| File | Surface | Source |
|---|---|---|
| `platform/identity.go` | `Identity`, `Tokens` | Part 2 §2.1, spec §6 and D-31 for write including read |
| `platform/deployment.go` | `Clock`, `Deployment`, `Tenants` | Part 1 §2.5 and D-26 for configuration of fixed intervals |
| `platform/deployment.go` | `Environment`, `RegionConfig` | Part 2 §2.2, D-03 and D-07 |
| `platform/store.go` | `Store`, `TxOptions`, `Isolation`, `EveryTenant`, `Tx`, `ReadTx`, `Rows` | Part 3 §2.1, spec §4.1 and D-21 |
| `platform/store.go` | `Point`, `Area` | Part 3 §2.4 and D-16, with plain Go types for N-01 |
| `platform/schedule.go` | `ScheduleKey`, `Lease`, `TickDecision`, `ScheduleStore`, `Occurrences` | Part 1 §3.4, D-34 to D-36 and D-45 |
| `platform/schedule.go` | `DatasetKey`, `Publication`, `Publications` | Part 1 §6.3, D-10 and D-35 |
| `platform/work.go` | `JobRef`, `JobSpec`, `JobState`, `Jobs`, `Operation`, `Operations` | Part 1 §8.4, D-21 and D-41 |
| `platform/work.go` | `Status`, `StatusError` | Spec §3.5, D-28 and D-29 |
| `platform/outbox.go` | `Outbound`, `Delivery`, `Sink`, `Sinks`, `DeliveryState`, `Deliveries` | Part 1 §7.3, D-20, D-21 and D-32 |
| `platform/edges.go` | `Partners`, `PartnerCredentials`, `Webhook` | Part 2 §2.4 and D-39, with way B's outbound webhook value |
| `platform/edges.go` | `PushProtocol`, `PushHandshake`, `PushEnvelope` | Part 2 §2.5 and spec §6 |
| `platform/edges.go` | `QueueInspector`, `Queue`, `Message`, `Handler`, `Subscription` | Part 2 §§2.2, 2.5, 2.6 and D-07, with way B's queue operations |
| `platform/files.go` | `Files`, `FileInfo`, `SaveOptions` | Part 3 §2.10, spec §4.3 and D-10 |
| `platform/credentials.go` | `Credentials` | Part 3 §2.9 and B-17 |
| `platform/dependencies.go` | `Dependencies` | Part 1 §2.5, part 2 §§2.2, 2.4, 2.5, part 3 §§2.7–2.10, spec §§4.2, 4.5 and D-07 |
| `platform/platform.go` | `Logger`, errors, tracing and HTTP helpers | Way B and part 1 §2.5. Part 2 §2.5 supplies the push errors. |
| `factory/lifecycle.go` | `Service`, `Mount`, `Build`, generated `NewService` | Part 1 §2.5, spec §2 and D-07 |
| `factory/services.go` | `Env`, `ReadEnv`, `Services` | Spec §3.2, part 1 §7.3, part 3 §§2.2, 2.7–2.8, 2.10 and D-21 |
| `factory/contracts.go` | `Tick`, `PageRequest`, `Page[T]` | Spec §3.2 and extract §3 from part 1 §§3.1, 4.1, 5.1 |
| `factory/contracts.go` | `File`, `Download`, `PollStatus`, `PollOutcome[R]` | Spec §3.2 and part 2 §§2.3, 2.7 |
| `factory/contracts.go` | `Flags`, `BoolFlag`, `TextFlag`, `NumberFlag`, `Change` | Spec §3.2 and part 3 §§2.7, 2.11 |
| `store/filter.go` | `Filter` | Spec §4.1, part 3 §2.2, D-12 and D-46 |

## Choices for the surface

- Put `Environment` on `Deployment` and use `Deployment.Intervals` to map configuration names to durations. `Dependencies.Config` supplies the regional switches for the same deployment.
- Embed `QueueInspector` in `Queue` so start-up can check the same queue that delivers messages.
- Use `platform/fake.Queue` for the ported consumer tests' outside broker and dead letters. The PostgreSQL store owns the consumer writes and deduplication records, and the saga tests read staged events from the committed outbox.
- Represent isolation levels with readable strings. A zero value selects read committed. Use `"*"` for `EveryTenant` as in part 3's example policy and reserve it for regional reads.
- Route `Env.Publish` through `Tx.Publish` and remove the disconnected `OutboxTx` interface. The M5 adapter stages the event and its deliveries on the same native transaction as the business write. The runtime returns the first enqueue error to the store to force a rollback.
- Give `Area` plain polygon, ring and point coordinates. The spatial milestone owns GeoJSON encoding and geometric validation.
- Use `FileInfo` in `Publication.Object`. The dataset configuration identifies its bucket.
- Pass `SaveOptions` after `FileInfo`. A supplied `FileInfo.Checksum` is the expected hex SHA-256. A successful save returns the checksum it computed.
- Represent status results with `json.RawMessage`. Omit absent timestamps, error and result while always emitting `acceptedAt`.
- Expose the service mux as `Service.HTTP`. The existing mount API still registers on the internal mux. Carry recovery through `Start` and use the host's context to bound draining of the existing background workers.
- Keep the clock on `Services` for current contracts. Use the same `platform.Files` interface for the future scoped file handle on `Env`. `ReadEnv` gives a snapshot only its transaction, opened read-only by the runtime. `Flags` is a read interface with three distinct string key types.
- Keep `Env.Tx` on `platform.Tx` and remove its raw SQL accessor (M0-04). Generated table handles will use the store's internal relational surface. `ReadEnv.Tx` uses `platform.ReadTx`, which exposes `Get` and `Scan` (M0-05). PostgreSQL enforces read-only access for transactions opened with `ReadOnly` or `EveryTenant`.
- On start, the PostgreSQL store checks backend affinity while a second connection holds a transaction. The connection must be direct or use a pooler in session mode (D-42).
- Use an empty, concrete `store.Filter` as the typed signature placeholder. D-12 assigns sweep enumeration and row locking to generated table handles.
- Reject named outside-service calls during generation until the M3 service catalogue exists. This keeps validation closed with an empty catalogue.

N-01 declares the adapter boundaries. The copied runtime passes tenant scope through `TxOptions`, verifies tokens through `Tokens.Verify`, and runs existing saga recovery and worker startup through `Start`. The later milestones supply deployment gates, adapter checks, the durable outbox and the other capability implementations.
