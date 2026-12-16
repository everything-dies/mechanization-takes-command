// Package migrations contains the service's embedded PostgreSQL migrations.
package migrations

import "embed"

// Files contains the service's numbered goose migrations.
//
//go:embed *.sql
var Files embed.FS
