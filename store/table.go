package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

// ErrScanLimit reports that a Find matched more than its transaction's scan limit.
var ErrScanLimit = errors.New("store scan limit exceeded")

// RelationalAccess preserves typed table access through a transaction wrapper.
type RelationalAccess struct {
	transaction platform.Tx
}

// ForwardRelationalAccess keeps the wrapped transaction available to generated tables.
func ForwardRelationalAccess(transaction platform.Tx) RelationalAccess {
	return RelationalAccess{transaction: transaction}
}

// RelationalRows forwards the backend to callers holding a relational access key.
func (access RelationalAccess) RelationalRows(key relational.Access) relational.Rows {
	return relational.Open(access.transaction, key)
}

// Table is a generated relational handle with the typed columns in C.
type Table[Row, Columns any] struct {
	C Columns

	name      string
	tenant    bool
	structure *sqlbuilder.Struct
}

// NewTable binds a generated row type and its columns to a schema table.
func NewTable[Row, Columns any](access relational.Access, name string, tenant bool, columns Columns) Table[Row, Columns] {
	access.Require()
	return Table[Row, Columns]{
		C: columns, name: name, tenant: tenant,
		structure: sqlbuilder.NewStruct(new(Row)).For(sqlbuilder.PostgreSQL),
	}
}

func (table Table[Row, Columns]) identifier() string {
	return `"public".` + sqlbuilder.PostgreSQL.Quote(table.name)
}

func (table Table[Row, Columns]) selectRows(filter Filter[Row], orders []Order[Row]) *sqlbuilder.SelectBuilder {
	query := sqlbuilder.PostgreSQL.NewSelectBuilder()
	query.Select(table.structure.Columns()...).From(table.identifier()).Where(filter.render(&query.Cond))
	order := make([]string, 0, len(orders)+2)
	for _, column := range orders {
		order = append(order, column.expression)
	}
	order = append(order, "id")
	if table.tenant {
		order = append(order, "tenant")
	}
	return query.OrderBy(order...)
}

// Get reads the row with id in the transaction's scope.
func (table Table[Row, Columns]) Get(ctx context.Context, transaction platform.ReadTx, id string) (Row, error) {
	filter := NewColumn[string, Row](relational.Key(), "id").Is(id)
	return readOne[Row](ctx, transaction, table.selectRows(filter, nil).Limit(2))
}

// GetForUpdate reads and locks one row until the transaction ends.
func (table Table[Row, Columns]) GetForUpdate(ctx context.Context, transaction platform.Tx, id string) (Row, error) {
	filter := NewColumn[string, Row](relational.Key(), "id").Is(id)
	return readOne[Row](ctx, transaction, table.selectRows(filter, nil).Limit(2).ForUpdate())
}

func backend(transaction platform.ReadTx) (relational.Rows, error) {
	rows := relational.Open(transaction, relational.Key())
	if rows == nil {
		return nil, errors.New("transaction does not provide typed rows")
	}
	return rows, nil
}

func readOne[Row any](ctx context.Context, transaction platform.ReadTx, query sqlbuilder.Builder) (Row, error) {
	var row Row
	rows, err := backend(transaction)
	if err != nil {
		return row, err
	}
	statement, arguments := query.Build()
	err = rows.Query(ctx, func(rows pgx.Rows) error {
		var readError error
		row, readError = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Row])
		if errors.Is(readError, pgx.ErrTooManyRows) {
			return platform.ErrConflict
		}
		return readError
	}, statement, arguments...)
	return row, err
}

func (table Table[Row, Columns]) checkWrite(transaction platform.Tx) error {
	if scoped, ok := transaction.(interface {
		CheckTableWrite(string, bool) error
	}); ok {
		return scoped.CheckTableWrite(table.name, table.tenant)
	}
	return nil
}

// Put inserts, upserts or updates the row according to expected and returns its stored version.
func (table Table[Row, Columns]) Put(ctx context.Context, transaction platform.Tx, row Row, expected int64) (Row, error) {
	if err := table.checkWrite(transaction); err != nil {
		var empty Row
		return empty, err
	}
	columns := table.structure.Columns()
	values := table.structure.Values(row)
	identifier := table.identifier()

	var query sqlbuilder.Builder
	switch expected {
	case platform.Absent, platform.Any:
		insert := sqlbuilder.PostgreSQL.NewInsertBuilder().InsertInto(identifier)
		insertColumns := make([]string, 0, len(columns))
		insertValues := make([]any, 0, len(values))
		assignments := make([]string, 0, len(columns))
		for index, column := range columns {
			switch column {
			case "tenant", "version":
				continue
			}
			insertColumns = append(insertColumns, column)
			insertValues = append(insertValues, values[index])
			if column != "id" {
				assignments = append(assignments, column+" = EXCLUDED."+column)
			}
		}
		insert.Cols(insertColumns...).Values(insertValues...)
		key := "id"
		if table.tenant {
			key = "tenant, id"
		}
		conflict := "ON CONFLICT (" + key + ") DO NOTHING"
		if expected == platform.Any {
			assignments = append(assignments, "version = "+identifier+".version + 1")
			conflict = "ON CONFLICT (" + key + ") DO UPDATE SET " + strings.Join(assignments, ", ")
		}
		insert.SQL(conflict)
		query = insert.Returning(columns...)
	default:
		update := sqlbuilder.PostgreSQL.NewUpdateBuilder().Update(identifier)
		assignments := make([]string, 0, len(columns))
		for index, column := range columns {
			switch column {
			case "tenant", "version":
			case "id":
				update.Where(update.Equal("id", values[index]))
			default:
				assignments = append(assignments, update.Assign(column, values[index]))
			}
		}
		assignments = append(assignments, update.Incr("version"))
		update.Set(assignments...).Where(update.Equal("version", expected))
		query = update.Returning(columns...)
	}
	stored, err := readOne[Row](ctx, transaction, query)
	if errors.Is(err, platform.ErrNotFound) {
		return stored, platform.ErrConflict
	}
	return stored, err
}

// Delete removes the row with id if it exists.
func (table Table[Row, Columns]) Delete(ctx context.Context, transaction platform.Tx, id string) error {
	return table.DeleteWhere(ctx, transaction, NewColumn[string, Row](relational.Key(), "id").Is(id))
}

// DeleteWhere removes rows in the transaction's scope that match filter.
func (table Table[Row, Columns]) DeleteWhere(ctx context.Context, transaction platform.Tx, filter Filter[Row]) error {
	if err := table.checkWrite(transaction); err != nil {
		return err
	}
	query := sqlbuilder.PostgreSQL.NewDeleteBuilder().DeleteFrom(table.identifier())
	statement, arguments := query.Where(filter.render(&query.Cond)).Build()
	rows, err := backend(transaction)
	if err != nil {
		return err
	}
	return rows.Exec(ctx, statement, arguments...)
}

// Find returns matched rows, or ErrScanLimit if the result exceeds the transaction's limit.
func (table Table[Row, Columns]) Find(ctx context.Context, transaction platform.ReadTx, filter Filter[Row], order ...Order[Row]) ([]Row, error) {
	rows, err := backend(transaction)
	if err != nil {
		return nil, err
	}
	limit := rows.ScanLimit()
	statement, arguments := table.selectRows(filter, order).Limit(limit + 1).Build()
	var found []Row
	err = rows.Query(ctx, func(rows pgx.Rows) error {
		var readError error
		found, readError = pgx.CollectRows(rows, pgx.RowToStructByName[Row])
		return readError
	}, statement, arguments...)
	if err != nil {
		return nil, err
	}
	if len(found) > limit {
		return nil, fmt.Errorf("%w: %s has more than %d matching rows", ErrScanLimit, table.name, limit)
	}
	return found, nil
}

// Each streams matched rows in order until each returns false. The callback runs with the result open.
func (table Table[Row, Columns]) Each(ctx context.Context, transaction platform.ReadTx, filter Filter[Row], each func(Row) bool, order ...Order[Row]) error {
	rows, err := backend(transaction)
	if err != nil {
		return err
	}
	statement, arguments := table.selectRows(filter, order).Build()
	return rows.Query(ctx, func(rows pgx.Rows) error {
		for rows.Next() {
			row, err := pgx.RowToStructByName[Row](rows)
			if err != nil {
				return err
			}
			if !each(row) {
				break
			}
		}
		return rows.Err()
	}, statement, arguments...)
}

// Count returns the number of matched rows in the transaction's scope.
func (table Table[Row, Columns]) Count(ctx context.Context, transaction platform.ReadTx, filter Filter[Row]) (int64, error) {
	query := sqlbuilder.PostgreSQL.NewSelectBuilder().Select("count(*)").From(table.identifier())
	statement, arguments := query.Where(filter.render(&query.Cond)).Build()
	rows, err := backend(transaction)
	if err != nil {
		return 0, err
	}
	var count int64
	err = rows.Query(ctx, func(rows pgx.Rows) error {
		var readError error
		count, readError = pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
		return readError
	}, statement, arguments...)
	return count, err
}
