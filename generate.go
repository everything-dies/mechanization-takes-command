// Package servicecontracts contains the module's build stages.
package servicecontracts

// 1. Schema with sqlc and typed tables (M1).
// 2. Services with ogen and buf (M3).
// 3. Flags (M3).
// 4. Features (M0).

//go:generate go tool sqlc generate -f store/sqlc.yaml
//go:generate go run ./cmd/generate -tables store
//go:generate go run ./cmd/generate
