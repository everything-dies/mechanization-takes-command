// Package servicecontracts contains the module's build stages.
package servicecontracts

// 1. Schema with sqlc (M1).
// 2. Services with ogen and buf (M3).
// 3. Flags (M3).
// 4. Features (M0).

//go:generate go run ./cmd/generate
