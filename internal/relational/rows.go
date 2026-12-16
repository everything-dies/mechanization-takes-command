// Package relational connects generated tables to the database adapter.
package relational

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Access limits SQL and table construction to packages the feature import checker excludes.
type Access struct{ allowed bool }

// Key grants access to the relational backend.
func Key() Access { return Access{allowed: true} }

// Require rejects the zero access key.
func (access Access) Require() {
	if !access.allowed {
		panic("relational access requires an internal key")
	}
}

// Rows runs statements within the current transaction.
type Rows interface {
	Query(ctx context.Context, consume func(pgx.Rows) error, statement string, arguments ...any) error
	Exec(ctx context.Context, statement string, arguments ...any) error
	ScanLimit() int
}

// Open unwraps the relational backend from a transaction or returns nil.
func Open(transaction any, access Access) Rows {
	access.Require()
	source, ok := transaction.(interface{ RelationalRows(Access) Rows })
	if !ok {
		return nil
	}
	return source.RelationalRows(access)
}
