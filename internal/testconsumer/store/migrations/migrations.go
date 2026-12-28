// Package migrations contains the fixture’s embedded PostgreSQL migrations.
package migrations

import "embed"

// Files contains the fixture’s numbered goose migrations.
//
//go:embed *.sql
var Files embed.FS
