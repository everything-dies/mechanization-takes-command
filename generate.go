// Package mtc contains the module's build stages.
package mtc

// 1. Schema with sqlc and typed tables (M1).
// 2. HTTP and gRPC service clients with typed handles (M3).
// 3. Flags and features.

//go:generate go tool mtc -schema store
//go:generate go tool sqlc generate -f store/sqlc.yaml
//go:generate go tool mtc -tables store
//go:generate go tool mtc
