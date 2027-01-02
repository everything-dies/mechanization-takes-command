# Prior Art, Influences & Credits

*Ubuntu: "I am because we are."* Software does not emerge from a vacuum, and engineering stops being honest the moment we erase the humans behind the ideas. [Putting the human back at the center](https://fernandocamargo.github.io/framework-demo/manifesto/) means naming the engineers, researchers, standards authors, and artists whose work shaped every boundary in this repository — and, let's be honest, many of these people had to **dislike** fragile defaults first so I could **hate** them properly.

`mechanization-takes-command` (`mtc`) did not invent its invariants from scratch. Every major mechanism in the compiler, runtime, PostgreSQL 17 boundary, and satellite ecosystem stands on specific papers, engineering blogs, specifications, and open-source systems.

This ledger records where each idea came from, where our implementation lives, and what we deliberately adapted or left out to keep the core small and Go-native. When a new feature draws on outside work, its attribution belongs here in the same commit.

---

## Quick Index

| Area | Primary Influences |
| --- | --- |
| [1. Philosophy, Naming & Lineage](#1-philosophy-naming--lineage) | Sigfried Giedion (*Mechanization Takes Command*), Merzbow, `death-by-a-thousand-cuts` (`@everything-dies/dbatc`), Gergely Orosz (*Exact / Contract*) |
| [2. Formal Methods & Verification](#2-formal-methods--verification) | Leslie Lamport (TLA+), Daniel Lemire (`simdutf`), Nil Mamano (`Isomux`), Nick Ethier (`vergo`), `mirendev/proof`, Kashiwa et al. (`Unute`) |
| [3. Deterministic Simulation & CI Discipline](#3-deterministic-simulation--ci-discipline) | TigerBeetle (`VOPR`), Alex Groce et al. (*Swarm Testing*), Max Desalle |
| [4. PostgreSQL 17, Multi-Tenancy & Migration Safety](#4-postgresql-17-multi-tenancy--migration-safety) | Ollie Read, `dbdeslop`, PostgreSQL 17, PostGIS, River, `sqlc` |
| [5. Load Shedding, Write Coalescing & Memory Hierarchy](#5-load-shedding-write-coalescing--memory-hierarchy) | Little's Law & Netflix `concurrency-limits` (AIMD), Karthik (SRAM/HBM tiling & decode physics), Sergey Slotin (*Algorithms for Modern Hardware*), 9 Classic System-Design Patterns |
| [6. Protocols, Auth, Polyglot & Companion Engines](#6-protocols-auth-polyglot--companion-engines) | IETF RFC 9457 / 9421 / OAuth 2.1 BFF, ConnectRPC, Blood, Mubarak Marafa (`vessel`), Heyang Zhou (`BEAM Islands`), Anomaly (`SST` / `deadbolt`), `wazero`, RustFS, Meilisearch, FFmpeg |
| [7. Retrieval, Multi-Agent Coordination & Harness Engineering](#7-retrieval-multi-agent-coordination--harness-engineering) | MinishLab (`Model2Vec` / `semble`), Letta (*Studying Swarm Architectures*), KAIST (*Cast*), Miodrag Vilotijevic (*Request Builder*), Google Research (`Harness²`), JAX *Scaling Book*, Prompt-Caching & Agent Onboarding (`LLMLingua`, Neon) |

---

## 1. Philosophy, Naming & Lineage

- **Sigfried Giedion — *Mechanization Takes Command: A Contribution to Anonymous History* (1948)**
  - **Idea borrowed:** Shifting reliability out of fragile, artisan, per-developer discipline and into repeatable mechanical structure.
  - **Where it lives:** Framework thesis and name across `mechanization-takes-command`: `feature.json` + `contracts.go` → compile-time AST enforcement and generated wiring (`zz_generated.go`).
  - **What we adapted:** Kept every business rule in plain Go functions with zero reflection rather than inventing a custom programming language.

- **Merzbow (Masami Akita) — [*Mechanization Takes Command* (1983)](https://www.discogs.com/master/772350-Merzbow-Mechanization-Takes-Command) & [*Pulse Demon*](https://www.youtube.com/watch?v=QXr6IFam7Ec)**
  - **Idea borrowed:** Naming resonance, raw anti-ornamental industrial aesthetic, and explicit animal-liberation ethos (*"Until every cage is empty"*).
  - **Where it lives:** [`docs/site/index.html`](../docs/site/index.html) (hero SVG rack illustration + Sheet 10 *Merzbow & the Animals*), [`docs/site/og.png`](../docs/site/og.png), and [`README.md`](../README.md).
  - **What we adapted:** Used as cultural lineage and visual identity without interfering with technical clarity or accessibility.

- **Direct Architectural Sibling & Predecessor — [`everything-dies/death-by-a-thousand-cuts`](https://github.com/everything-dies/death-by-a-thousand-cuts) ([`@everything-dies/dbatc`](https://www.npmjs.com/package/@everything-dies/dbatc), [explainer](https://fernandocamargo.github.io/framework-demo/explainer/))**
  - **Idea borrowed:** Treating the feature folder as a compile-time contract with named slots (`async.ts`, `state.ts`, `props.ts`, `render.tsx`), mechanically rejecting misplaced side effects through AST checks, compiling typed bindings instead of relying on runtime glue, and documenting the mental model through a sheet-by-sheet interactive explainer.
  - **Where it lives:** Directly shaped `mtc`'s 3-file feature contract (`feature.json` + `contracts.go` → `zz_generated.go`), the compile-time transaction wall (`app.Services` vs. `factory.Env`), and the interactive Architecture Guide ([`docs/site/index.html`](../docs/site/index.html)).
  - **What we adapted:** Translated the frontend folder-as-contract discipline into Go 1.27+ and PostgreSQL 17 `FORCE ROW LEVEL SECURITY` backend services.

- **Gergely Orosz (*The Pragmatic Engineer*) — [*Exact & Contract Deep Dive*](https://newsletter.pragmaticengineer.com/p/exact-deepdive)**
  - **Idea borrowed:** Sharp architectural framing comparing custom agent-oriented languages (*Contract*) against hardening an existing mainstream language and runtime.
  - **Where it lives:** Framework positioning across the Architecture Guide and Articles 01–02: deliberately betting on ordinary Go 1.27+ and commodity PostgreSQL 17 with a strict contract compiler instead of introducing a proprietary language ecosystem.

---

## 2. Formal Methods & Verification

- **Leslie Lamport — [*Specifying Concurrent Systems with TLA+*](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/12/Specifying-Concurrent-Systems-with-TLA.pdf)**
  - **Idea borrowed:** Safety invariants (`□Inv`), stuttering-invariant next-state relations (`Init ∧ □[Next]_vars`), and weak-fairness liveness checks (`WF`) for state machines and crash recovery.
  - **Where it lives:** [`specs/tla/DurableFlow.tla`](../specs/tla/DurableFlow.tla), [`specs/tla/OutboxRelay.tla`](../specs/tla/OutboxRelay.tla), `mtc journey tla` (`internal/journey/`), and satellite TLA+ models in `mtc-auth` (`RefreshFamily.tla`) and `mtc-approvals` (`ApprovalQuorum.tla`).
  - **What we left out:** Zero TLA+ or JVM runtime dependencies in `go.mod`; model checking stays an optional verification gate outside production binaries.

- **Daniel Lemire & contributors — [`simdutf`](https://github.com/simdutf/simdutf) ([X post](https://x.com/lemire/status/2139025062795812958), `formal/check_transcription.py`, and linear-time bounds)**
  - **Idea borrowed:** Two complementary safeguards: (1) fingerprinting the exact AST/tokens of production functions (and transitive callees, invariant to comments and line shifts) so formal specs cannot silently drift from real code, and (2) explicit worst-case linear-time $O(N)$ bounds against algorithmic DoS on untrusted input.
  - **Where it lives:** [`specs/tla/transcription.lock`](../specs/tla/transcription.lock) + [`factory/transcription_test.go`](../factory/transcription_test.go) (pure Go `go/parser` + `go/printer` lock covering both `DurableFlow.tla` and `OutboxRelay.tla`, plus TLA+ constant cross-checking), `mtc-rag@v0.2.2`'s capped-prefix $O(N)$ WordPiece tokenizer (`model2vec.go`), and `mtc@v0.20.0`'s linear-time `strings.NewReplacer` + `maxWalkDepth = 128` hardening in [`platform/repro/sanitize.go`](../platform/repro/sanitize.go).
  - **What we adapted:** Built purely on Go's standard library (`go/parser`, `go/ast`, `go/printer`) with zero Python or external tooling dependencies.

- **Nil Mamano — [*TypeScript-Native Formal Verification* (`Isomux`)](https://nilmamano.com/blog/typescript-native-formal-verification) ([X post](https://x.com/Nil053/status/2139122288138314196))**
  - **Idea borrowed:** Running bounded state-space exploration directly against real production code with in-memory I/O stand-ins, testing mid-operation wait boundaries ("missing waits" where auth or clocks expire while reading a request body or waiting on I/O), and **planted-bug mutation tests** to prove invariant checkers cannot go silently vacuous.
  - **Where it lives:**
    - [`factory/access.go`](../factory/access.go), [`factory/endpoint.go`](../factory/endpoint.go), [`factory/flow.go`](../factory/flow.go), [`factory/ask.go`](../factory/ask.go), and [`factory/auth_fresh_body_test.go`](../factory/auth_fresh_body_test.go) (`recheckAuthFreshness` after request body decode).
    - `everything-dies/mtc-sim@v0.2.0`: mid-I/O yield hooks (`FaultStore.SetBeforeTxHook`, `SetAfterCommitHook`, `FaultSink.SetMidSendHook`), real-code bounded BFS explorer (`sim.Explore`), and 5/5 planted-bug mutation verification (`suites/mutation_test.go`).
  - **What we adapted:** Because `mtc` already routes all I/O through `platform.Dependencies`, `mtc-sim` runs directly on real Go code with zero import-rewriting hacks.

- **Nick Ethier — [`nickethier/vergo`](https://github.com/nickethier/vergo) (`RuleXxx` Go Proofs & Lean 4)**
  - **Idea borrowed:** Expressing algebraic single-step invariants as plain Go `RuleXxx` functions in `_test.go` files verified exhaustively rather than relying solely on hand-picked example inputs.
  - **Where it lives:** Verification pilots on [`everything-dies/mtc-auth`](https://github.com/everything-dies/mtc-auth) and [`everything-dies/mtc-approvals`](https://github.com/everything-dies/mtc-approvals) — directly surfaced a real refresh-rotation expiry edge case in `mtc-auth`.
  - **What we left out:** Zero runtime or `go.mod` dependency in `mtc` core; remains an optional `_test.go` / CI verification layer alongside TLA+ and `mtc-sim`.

- **Miren — [`mirendev/proof`](https://github.com/mirendev/proof) (`proofvet` & `proofreport`)**
  - **Idea borrowed:** Transitive call-graph effect checking (blocking hidden network/clock/env calls inside helper packages invoked from pure or transactional contracts) and an explicit **Trusted-Base / Escape-Hatch Ledger** so weakened guarantees surface visibly in review and CI.
  - **Where it lives:** `cmd/mtc` static analyzer (`mtc audit`, `mtc check`), enforcing the compile-time transaction wall (`factory.Env` without service clients) and tracking escape hatches.
  - **What we left out:** Implemented natively in `cmd/mtc` using Go's `go/ast` / `go/types` rather than pulling external prototype dependencies into `go.mod`.

- **Shun Kashiwa, Sierra Rowley, Daniel Bonkowsky, Vivien Rindisbacher, Shravan Narayan, Deian Stefan — [*Unute* (`arXiv:2612.42643`)](https://arxiv.org/abs/2612.42643)**
  - **Idea borrowed:** Keeping declarative specifications small, explicit, and human-audited rather than letting large auto-generated specs mask wrong invariants, plus treating WebAssembly JIT sandboxes honestly as defense-in-depth rather than a hardware-VM substitute against hostile tenants.
  - **Where it lives:** Minimal declarative contract files (`feature.json`, `store/classes.json`, `specs/tla/*.tla`, Trusted-Base Ledger) and documented threat-model boundaries for Wasm compute kernels in `everything-dies/mtc-blueprints`.

---

## 3. Deterministic Simulation & CI Discipline

- **TigerBeetle — [VOPR (Viewstamped Operation Replication Simulator)](https://github.com/tigerbeetle/tigerbeetle) & Alex Groce, Chaoqiang Zhang, Eric Eide, Yang Chen, John Regehr — *Swarm Testing* (ISSTA 2012)**
  - **Idea borrowed:** Single-seed deterministic simulation testing (PRNG + virtual clock + fault-injecting storage/network with commit ambiguity and ack loss + trace-hash replay) combined with per-seed randomized fault-feature subsets (Swarm Testing) to explore deep multi-fault schedules in milliseconds.
  - **Where it lives:** [`everything-dies/mtc-sim`](https://github.com/everything-dies/mtc-sim) (5 VOPR suites covering `Saga`, `FlowEndpoint`, `Outbox`, `mtc-coalesce`, and `mtc-auth`; surfaced a real transient store exhaustion edge case on seed `12415809975600700580`, fixed via `platform.ErrDeferJob` in `mtc@v0.19.1`).
  - **What we adapted:** Built as an opt-in Circle 2 Go library wrapping real `platform.Store`, `platform.Sink`, and `factory` services rather than requiring a custom event loop in core.

- **Max Desalle — [Hyper-Fast CI Discipline](https://x.com/maxdesalle/status/2138683141564825685)**
  - **Idea borrowed:** Hard wall-time ceilings per CI job, banning raw `time.Sleep` in test suites in favor of deterministic virtual clocks, parallelizing independent CI stages, and separating fast PR checks from nightly deep soaks.
  - **Where it lives:** Gate 5 `test-hygiene` AST `time.Sleep` detector (`cmd/mtc/check_tests.go`), 4-job parallel [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) (cutting wall time from ~21 min to ~11 min), and `mtc-sim`'s `.github/workflows/nightly-soak.yml` (daily 1,000-seed soak).

---

## 4. PostgreSQL 17, Multi-Tenancy & Migration Safety

- **Ollie Read — [*You Probably Don't Need a Database Per Tenant*](https://ollieread.com/articles/you-probably-dont-need-a-database-per-tenant)**
  - **Idea borrowed:** Shared-database multi-tenancy backed by strict PostgreSQL Row-Level Security (`FORCE ROW LEVEL SECURITY` + `NOBYPASSRLS`) and explicit guards against empty `current_setting('app.tenant', true)` on pooled connections.
  - **Where it lives:** `platform/postgres` startup RLS verifier, `CHECK (tenant <> '')` + `current_setting('app.tenant', true) <> ''` policies across `everything-dies/mtc-rag@v0.1.1` and `everything-dies/mtc-blueprints`.

- **[`dbdeslop`](https://dbdeslop.com/) & PostgreSQL Zero-Downtime Migration Literature**
  - **Idea borrowed:** Static SQL AST rules catching dangerous production DDL anti-patterns before they ever reach a migration run.
  - **Where it lives:** `cmd/mtc/lint_migrations.go` (`pg_query_go/v6` PostgreSQL 17 AST parser): `VIEW_MISSING_SECURITY_INVOKER`, `DROP_CASCADE_TRAP`, `UNINDEXED_FOREIGN_KEY`, `MISSING_LOCK_TIMEOUT`, `UNIQUE_NULLABLE_WITHOUT_NOT_DISTINCT`, `ON_DELETE_CASCADE_AUDIT_RISK`, alongside existing `CONCURRENTLY` and RLS checks.
  - **What we adapted:** Implemented natively in Go with `pg_query_go/v6` and inline suppression support (`-- mtc:allow <RULE>`), zero external CLI or runtime dependency.

- **PostgreSQL 17, [PostGIS](https://postgis.net/), [River](https://riverqueue.com/), and [`sqlc`](https://sqlc.dev/)**
  - **Idea borrowed:** Transactional outbox + durable job execution inside the same ACID database transaction (`platform/postgres`), native spatial indexing (`PostGIS 3.5`), compile-time typed SQL queries (`sqlc`), and GiST exclusion constraints (`EXCLUDE USING gist`) + `40001`/`40P01` retry mapping for contention-heavy bookings.
  - **Where it lives:** `platform/postgres/`, `cmd/mtc` generation pipeline (`mtc -schema` → `sqlc` → `mtc -tables` → `mtc`), `everything-dies/mtc-starter`, and `everything-dies/mtc-blueprints`.

---

## 5. Load Shedding, Write Coalescing & Memory Hierarchy

- **Little's Law & Netflix [`concurrency-limits`](https://github.com/Netflix/concurrency-limits) (AIMD)**
  - **Idea borrowed:** Adaptive Additive-Increase / Multiplicative-Decrease concurrency control driven by observed queue/latency pressure rather than static per-pod thread guesses.
  - **Where it lives:** [`everything-dies/mtc-guard`](https://github.com/everything-dies/mtc-guard) — AIMD concurrency controller fed by EWMA latency and live `pgxpool.Stat()` saturation plus work-conserving per-tenant fair bulkheads.

- **Karthik — [GPU & FlashAttention Memory Hierarchy Tiling & Decode Physics](https://x.com/karmakarthik/status/2139039051185582472)**
  - **Idea borrowed:** Two systems principles: (1) treating hot-data locality as an explicit hierarchy problem—tiling high-frequency mutations in fast local memory and flushing batched deltas to durable storage in a single round trip instead of hammering hot rows per request—and (2) bounding long-lived sequential streaming connections separately from short REST QPS limits.
  - **Where it lives:** [`everything-dies/mtc-coalesce`](https://github.com/everything-dies/mtc-coalesce) (`v0.2.0` hot-key bucket striping + atomic PG 17 `UNNEST` batch flushes under `FORCE RLS`, benchmarked at 23.4× throughput and 4,306× fewer PG transactions on `C=32` contention in `mtc-blueprints`) and [`everything-dies/mtc-realtime`](https://github.com/everything-dies/mtc-realtime) (`v0.3.0` per-tenant & global concurrent stream caps + `IdleTimeout` / `MaxStreamDuration` fences).

- **Sergey Slotin — [*Algorithms for Modern Hardware* (`en.algorithmica.org/hpc/`)](https://en.algorithmica.org/hpc/)**
  - **Idea borrowed:** Hardware-sympathetic data layout in ordinary Go without assembly or CGo: 64-byte L1 cache-line padding to eliminate false sharing across concurrent shards and atomic counters, contiguous flat-slab memory layouts eliminating per-row pointer chasing, 4-way instruction-level parallelism (ILP) unrolled floating-point accumulators breaking FMA dependency chains, and trailing-bool struct packing to shrink padding holes.
  - **Where it lives:** [`everything-dies/mtc-coalesce@v0.3.0`](https://github.com/everything-dies/mtc-coalesce) (per-shard 64-byte padded locks and counters), [`everything-dies/mtc-guard@v0.2.0`](https://github.com/everything-dies/mtc-guard) (64-byte padded AIMD & bulkhead atomics), [`everything-dies/mtc-rag@v0.3.0`](https://github.com/everything-dies/mtc-rag) (flat `[]float32` embedding matrix slab, pre-stripped subword table cutting allocations by 97.5%, and 4-way ILP `CosineSimilarity`), and `factory` struct packing (`factory/layout_test.go`).
  - **What we left out:** Zero `unsafe` in production code, zero hand-written assembly, and zero CGo — all optimizations remain portable, race-tested pure Go.

- **Classic 9 System-Design Patterns Corpus ([`wuyichen24/system-design-interview`](https://github.com/wuyichen24/system-design-interview) & distributed-systems case studies)**
  - **Idea borrowed:** Stress-testing the Three-Circle boundary against nine canonical scale problems (read cursors, continue-watching checkpoints, live geospatial state, overlap-free reservations, viral counters, prefix autocomplete, chunked object sync, ABR video control planes, and cross-pod LLM stream cancellation) to separate framework primitives from dedicated companion engines.
  - **Where it lives:** [`everything-dies/mtc-blueprints`](https://github.com/everything-dies/mtc-blueprints) (Blueprints 1–9 + `BENCHMARKS.md`), `mtc-coalesce@v0.2.0`, `mtc-realtime@v0.2.0` (`pgbus` cross-replica `CancelBus`), and [Article 02 (*Whiteboard Theater vs. Real Backends*)](https://mtc.everything-dies.org/articles/whiteboard-theater/).

---

## 6. Protocols, Auth, Polyglot & Companion Engines

- **IETF Standards — [RFC 9457 (Problem Details for HTTP APIs)](https://www.rfc-editor.org/rfc/rfc9457), [RFC 9421 (HTTP Message Signatures)](https://www.rfc-editor.org/rfc/rfc9421), and [OAuth 2.1 Browser-Based Apps BFF](https://datatracker.ietf.org/doc/html/draft-ietf-oauth-browser-based-apps)**
  - **Idea borrowed:** Machine-readable structured errors (`step_up_required`), cryptographic partner callback signatures (`httpsign`), and `__Host-` `HttpOnly` cookie BFF sessions with single-flight refresh rotation and token-reuse family revocation (eliminating `localStorage` tokens).
  - **Where it lives:** `factory/access.go`, `factory/partner.go`, and [`everything-dies/mtc-auth`](https://github.com/everything-dies/mtc-auth).

- **[ConnectRPC](https://connectrpc.com/), [Blood](https://blood-lang.org/), [Heyang Zhou — *BEAM Islands*](https://x.com/heyang_zhou/status/2138968239120200046), and [`wazero`](https://wazero.io/)**
  - **Idea borrowed:** Serving Connect Protobuf, HTTP/2 gRPC, and JSON from one contract IR (`mtc-grpc`); capability-checked freestanding `wasm32` compute kernels (`caps: []`, zero host imports, bounded memory pages, and context-deadline CPU preemption via `WithCloseOnContextDone(true)`) executed in-process from pure Go with zero CGo.
  - **Where it lives:** [`everything-dies/mtc-grpc`](https://github.com/everything-dies/mtc-grpc), `cmd/mtc/export_blood.go` (`go tool mtc export blood`), and `everything-dies/mtc-blueprints` (Blueprints 10 & 11).

- **Mubarak Marafa — [`mubarakmarafa/vessel`](https://github.com/mubarakmarafa/vessel)**
  - **Idea borrowed:** Tactile node-graph UX (measured directional signal-flow pulses along traversed edges) and practical proof of shipping real native tooling in the Blood language paired with bundled MCP tools and companion agent skills.
  - **Where it lives:** Directional signal-flow trace pulses in [`cmd/mtc/anatomy_ui.html`](../cmd/mtc/anatomy_ui.html) (`v0.18.0`, `prefers-reduced-motion` compliant), and the discovery path that led directly to our Blood `0.0.30` `wasm32` kernel & `go tool mtc export blood` (`v0.19.0`).

- **Anomaly — [`@SST_dev`](https://sst.dev/) & `deadbolt` (ecosystem DX thresholds via [`@championswimmer`](https://x.com/championswimmer/status/2137918079036272997))**
  - **Idea borrowed:** Two developer-experience and security bars: (1) a single-command zero-config local dev loop (`sst dev` style) that automatically regenerates, verifies, migrates, and restarts the server on contract edits, and (2) strict secret-hygiene isolation so business features and coding agents never read raw environment secrets directly.
  - **Where it lives:** `go tool mtc dev` (`cmd/mtc/dev.go`, pure-stdlib file-fingerprint watcher with zero `fsnotify` dependency) and the `UNSCOPED_ENV_ACCESS` AST gate in `mtc audit` / `mtc check` (`cmd/mtc/trusted_base.go`, banning direct `os.Getenv`/`LookupEnv`/`Environ`/`syscall.Getenv` inside `features/**`).
  - **What we left out:** Kept `mtc` strictly cloud-agnostic with zero IaC/Pulumi/CDK provider lock-in and zero external secret-broker runtime dependency.

- **Companion Open-Source Engines — [RustFS](https://github.com/rustfs/rustfs), [Meilisearch](https://github.com/meilisearch/meilisearch), and [FFmpeg](https://ffmpeg.org/)**
  - **Idea borrowed:** Keeping each specialized workload in its own purpose-built open-source engine (S3 SigV4 presigned object storage, typo-tolerant prefix search fed via transactional outbox, and HLS media transcoding) rather than turning the Go backend framework into a bloated monolith.
  - **Where it lives:** [`everything-dies/mtc-blueprints`](https://github.com/everything-dies/mtc-blueprints) (Blueprints 6, 7, and 8 running live in CI) and [`everything-dies/mtc-blob`](https://github.com/everything-dies/mtc-blob).

---

## 7. Retrieval, Multi-Agent Coordination & Harness Engineering

- **MinishLab — [`Model2Vec`](https://github.com/MinishLab/model2vec) & [`semble`](https://github.com/MinishLab/semble)**
  - **Idea borrowed:** Static subword-table embeddings (microsecond CPU inference with zero GPU/Python/API calls), adaptive lexical-vs-semantic Reciprocal Rank Fusion weighting for exact identifiers (`NR-12`, `S-2220`, `camelCase`), auto-detecting local agent harness installation, and quantified value receipts.
  - **Where it lives:** [`everything-dies/mtc-rag`](https://github.com/everything-dies/mtc-rag) (`v0.2.1`–`v0.2.2` pure-Go `Model2VecEmbedder` + `ClassifyQuery` / `FuseRRFWeighted`) and `cmd/mtc/init_agent.go` + `cmd/mtc/cli.go` (`mtc init agent --detect`, `mtc check` receipt).
  - **What we adapted:** Zero-CGo pure-Go `safetensors` (`F32`/`F16`/`I8`) + `tokenizer.json` loader scoped via `os.OpenRoot`, paired with PG 17 `FORCE RLS` transactions.

- **Letta — [*Studying Swarm Architectures*](https://www.letta.com/blog/studying-swarm-architectures/)**
  - **Idea borrowed:** Empirical evidence that peer-to-peer message boards and structured fan-out workflows outperform isolated hierarchical relays—paired with concrete fixes for their failure modes (runaway chat/context bloat, silent dropped fan-out items, and offline trajectory consolidation into queryable memory).
  - **Where it lives:** `everything-dies/mtc-blueprints` Blueprint 12 (transactional `max_posts` board + `mtc-realtime/pgbus` fan-out, atomic `completed_count == expected_count` fan-out barrier, offline consolidation into `mtc-rag` Adaptive RRF) and `cmd/mtc/mcp_snapshot.go` (`mtc_workspace_snapshot` / `mtc://workspace/snapshot` compiler-truth blackboard).
  - **What we left out:** Zero orchestration runtime or prompt-routing SDK inside `mtc` core.

- **KAIST — *Cast* (`arXiv:2612.46239`, via [`@ai_logos27`](https://x.com/ai_logos27/status/2139197280691650919))**
  - **Idea borrowed:** Locality-aware co-location and KV-prefix preservation for role-specialized multi-agent workflows on Mixture-of-Experts (MoE) LLMs (up to 44% lower call latency by aligning prefix survival, decode interference, and MoE expert overlap).
  - **Where it lives:** [`everything-dies/mtc-blueprints`](https://github.com/everything-dies/mtc-blueprints) Blueprint 12 (`internal/circle2/swarm.go`): tenant-salted `HMAC-SHA256` `ComputeLocalityHints` / `ApplyLocalityHeaders` (`X-Mtc-Locality-Key`, `X-Mtc-Agent-Role`, `X-Mtc-Workflow-Id`, `X-Mtc-Prefix-Hash`) and append-only frozen-prefix `RenderBoardContext` preserving byte-identical prefixes until explicit `ConsolidateBoard` phase resets.
  - **What we adapted:** Salted every locality / `prompt_cache_key` with `tenant` so same-tenant role-specialized agents share co-location affinity while cross-tenant prefixes never collide (preventing cross-tenant KV-cache timing side-channels), and kept zero GPU/inference scheduling inside `mtc` core.

- **Miodrag Vilotijevic — [*Request Builder — AI Harness Patterns*](https://x.com/Mijuraaa/status/2138385391506112831)**
  - **Idea borrowed:** Composing outbound LLM requests through orthogonal, typed `Capability` units with a two-phase `Apply` + post-assembly `Check(req, model)` contract instead of sprawling provider `if/else` ladders — plus closing the overlapping-capability silent-overwrite loophole via explicit `OwnedFields()` conflict detection at build time.
  - **Where it lives:** [`fernandocamargo/hotel-twin`](https://github.com/fernandocamargo/hotel-twin) (`adapters/conciergellm/builder.go`, generic `RequestBuilder[Req]` + `Capability[Req]` paired with Cast-style tenant-salted `WithTenantLocalityKey`).
  - **What we left out:** Kept cleanly inside the adapter layer (`adapters/`) with zero LLM SDK coupling in `mtc` core.

- **Google Research — [*Harness²* (`arXiv:2610.14224`)](https://arxiv.org/pdf/2610.14224) ([`google-research/harness2`](https://github.com/google-research/harness2)) & JAX — [*How to Scale Your Model: A Systems View of LLMs*](https://jax-ml.github.io/scaling-book/)**
  - **Idea borrowed:** Separating frozen-weight harness invariants from soft prompts, and treating KV-cache prefix stability as a first-class engineering requirement.
  - **Where it lives:** `cmd/mtc` byte-deterministic MCP/CLI outputs (`TestPromptCachePrefixDeterminism`), minimal `AGENTS.md` / `vocab_card.md` guidance backed by hard compiler gates (`mtc check`).

- **Prompt-Caching, Context-Compression & Single-URL Agent Onboarding ([`LLMLingua`](https://llmlingua.com/) & [Neon Agent Setup](https://neon.com/prompts/agent-setup.md))**
  - **Idea borrowed:** Lossless structural context compaction (replacing prose stuffing with tight compiler vocabulary cards and deterministic prompt-cache prefixes) and single-URL markdown onboarding (`llms.txt` + installable `SKILL.md`) for coding agents.
  - **Where it lives:** [`llms.txt`](../llms.txt), [`skills/mtc/SKILL.md`](../skills/mtc/SKILL.md), `cmd/mtc` prompt-cache determinism tests (`v0.11.1`), and the empirical `vocab_card.md` vs. QLoRA study in [Article 01](https://mtc.everything-dies.org/articles/hard-harness/).

---

## Contributing Attribution

If a PR introduces a mechanism inspired by a paper, talk, blog post, standard, or open-source repository, add an entry here citing the original author, link, target files in `mtc`, and what was adapted or intentionally excluded.
