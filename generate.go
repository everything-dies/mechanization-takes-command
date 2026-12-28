// Package servicecontracts contains the module's build stages.
package servicecontracts

// 1. Schema with sqlc and typed tables (M1).
// 2. HTTP and gRPC service clients with typed handles (M3).
// 3. Flags and features.

//go:generate go run ./cmd/generate -schema store
//go:generate go tool sqlc generate -f store/sqlc.yaml
//go:generate go run ./cmd/generate -tables store
//go:generate go run ./cmd/generate
