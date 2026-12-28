// Package migrations contains the framework’s embedded PostgreSQL migrations.
package migrations

import "embed"

// Files contains the framework’s numbered goose migrations.
//
//go:embed *.sql
var Files embed.FS
