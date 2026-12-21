package store

import (
	"context"
	"fmt"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

// Keys reads one page of candidate IDs in primary key order.
func (table Table[Row, Columns]) Keys(ctx context.Context, tx platform.ReadTx, filter Filter[Row], after *string, limit int) ([]string, bool, error) {
	if !table.tenant || limit < 1 || limit > platform.MaxSweepPageSize {
		return nil, false, fmt.Errorf("%w: invalid city table or sweep page size", platform.ErrRejected)
	}
	rows, err := backend(tx)
	if err != nil {
		return nil, false, err
	}
	query := sqlbuilder.PostgreSQL.NewSelectBuilder().Select("id").From(table.identifier()).OrderBy("id").Limit(limit + 1)
	query.Where(filter.render(&query.Cond))
	if after != nil {
		query.Where(query.GreaterThan("id", *after))
	}
	statement, arguments := query.Build()
	var keys []string
	err = rows.Query(ctx, func(result pgx.Rows) error {
		var readError error
		keys, readError = pgx.CollectRows(result, pgx.RowTo[string])
		return readError
	}, statement, arguments...)
	if err != nil {
		return nil, false, err
	}
	recordRows(tx, table.name, "read", int64(len(keys)))
	more := len(keys) > limit
	return keys[:min(len(keys), limit)], more, nil
}

// MatchForUpdate reads and locks the current row only if it still matches the predicate.
func (table Table[Row, Columns]) MatchForUpdate(ctx context.Context, tx platform.Tx, id string, filter Filter[Row]) (Row, error) {
	return table.readOne(ctx, tx, table.selectRows(All(NewColumn[string, Row](relational.Key(), "id").Is(id), filter), nil).Limit(2).ForUpdate(), "read")
}
