package postgres

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/jackc/pgx/v5"
	pgxgeom "github.com/twpayne/pgx-geom"
)

type relationalTransaction struct{ transaction *transaction }

var _ relational.Rows = relationalTransaction{}

// RelationalRows gives generated tables access to the existing PostgreSQL transaction.
func (transaction *transaction) RelationalRows(access relational.Access) relational.Rows {
	access.Require()
	return relationalTransaction{transaction: transaction}
}

// ScanLimit is the transaction's maximum row count for a Find.
func (backend relationalTransaction) ScanLimit() int { return backend.transaction.scan }

// Query consumes relational rows on this transaction.
func (backend relationalTransaction) Query(ctx context.Context, consume func(pgx.Rows) error, statement string, arguments ...any) error {
	transaction := backend.transaction.native
	if err := registerGeometry(ctx, transaction.Conn()); err != nil {
		return mapError(err)
	}
	rows, err := transaction.Query(ctx, statement, arguments...)
	if err != nil {
		return mapError(err)
	}
	defer rows.Close()
	if err := consume(rows); err != nil {
		return mapError(err)
	}
	rows.Close()
	return mapError(rows.Err())
}

func registerGeometry(ctx context.Context, connection *pgx.Conn) error {
	if _, registered := connection.TypeMap().TypeForName("geometry"); registered {
		return nil
	}
	return pgxgeom.Register(ctx, connection)
}

// Exec runs a relational write on this transaction.
func (backend relationalTransaction) Exec(ctx context.Context, statement string, arguments ...any) error {
	_, err := backend.ExecRows(ctx, statement, arguments...)
	return err
}

// ExecRows returns the number of rows affected by a relational write.
func (backend relationalTransaction) ExecRows(ctx context.Context, statement string, arguments ...any) (int64, error) {
	transaction := backend.transaction.native
	if err := registerGeometry(ctx, transaction.Conn()); err != nil {
		return 0, mapError(err)
	}
	tag, err := transaction.Exec(ctx, statement, arguments...)
	return tag.RowsAffected(), mapError(err)
}
