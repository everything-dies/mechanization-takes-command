# Compatibility and versioning

The project is pre-1.0 (`v0.x`). Core contract kinds, forced row-level security guarantees, the `feature.json` schema, and generated wiring invariants are stable in practice. Minor `v0.x` releases may refine experimental flags and APIs; migration notes will document changes.

Graduation to `v1.0` requires all of the following: a frozen public Go API for `platform`, `factory`, and `store`; an external production soak; automated zero-downtime rolling-upgrade coverage; and documented deprecation windows.

Rolling upgrades use expand-and-contract migrations. Run `go tool mtc -lint-migrations` as a gate, review its findings, and verify that old and new binaries can coexist against the expanded schema throughout the rollout. Apply destructive contract changes only after old binaries are gone. Migrations use a privileged database role; running services use a separate least-privilege role subject to forced RLS.

The supported floor is Go 1.27+, PostgreSQL 17+, and PostGIS 3.5+.

Report suspected vulnerabilities privately through the repository's security advisory reporting facility. Include affected versions, impact, and reproduction steps; do not publish secrets or an exploit in a public issue. If private reporting is unavailable, contact the repository maintainers privately before disclosure.

## `v1.0.0` Graduation Readiness Checklist

| Verified Item / Gate | Status |
|---|---|
| Compile-time AST walls & Trusted-Base Ledger | ✅ |
| Startup PG 17 `FORCE RLS` + 1-RTT fused scoping | ✅ |
| TLA+ models + pure-Go AST `transcription.lock` | ✅ |
| Live PG 17 expand-and-contract rolling-upgrade soak | ✅ |
| 12 Circle 2 satellites with zero cloud/broker SDKs in core | ✅ |
| `mtc-sim` VOPR + real-code BFS + planted-bug verification | ✅ |
| 4-job parallel CI | ✅ |
| Public `platform`/`factory`/`store` Go API freeze sign-off | ⏳ Pending |
| External production soak | ⏳ Pending |
