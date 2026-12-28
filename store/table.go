package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

// Tenant is the shared tenant registry row.
type Tenant struct {
	ID       string `db:"id"`
	Region   string `db:"region"`
	Name     string `db:"name"`
	Disabled bool   `db:"disabled"`
	Version  int64  `db:"version"`
}

// ErrScanLimit reports that a Find matched more than its transaction's scan limit.
var ErrScanLimit = errors.New("store scan limit exceeded")

// RelationalAccess preserves typed table access through a transaction wrapper.
type RelationalAccess struct {
	transaction platform.Tx
	record      func(string, string, int64)
}

// ForwardRelationalAccess keeps the wrapped transaction available to generated tables.
func ForwardRelationalAccess(transaction platform.Tx) RelationalAccess {
	return RelationalAccess{transaction: transaction}
}

// WithRowRecorder attaches the runtime's row recorder to the forwarded transaction.
func (access RelationalAccess) WithRowRecorder(record func(string, string, int64)) RelationalAccess {
	access.record = record
	return access
}

// RecordStoreRows forwards row counts to the runtime.
func (access RelationalAccess) RecordStoreRows(key relational.Access, table, operation string, count int64) {
	key.Require()
	if access.record != nil {
		access.record(table, operation, count)
	}
}

func recordRows(transaction platform.ReadTx, table, operation string, count int64) {
	if recorder, ok := transaction.(interface {
		RecordStoreRows(relational.Access, string, string, int64)
	}); ok {
		recorder.RecordStoreRows(relational.Key(), table, operation, count)
	}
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
	return table.readOne(ctx, transaction, table.selectRows(filter, nil).Limit(2), "read")
}

// GetForUpdate reads and locks one row until the transaction ends.
func (table Table[Row, Columns]) GetForUpdate(ctx context.Context, transaction platform.Tx, id string) (Row, error) {
	return table.MatchForUpdate(ctx, transaction, id, Filter[Row]{})
}

func backend(transaction platform.ReadTx) (relational.Rows, error) {
	rows := relational.Open(transaction, relational.Key())
	if rows == nil {
		return nil, errors.New("transaction does not provide typed rows")
	}
	return rows, nil
}

func (table Table[Row, Columns]) readOne(ctx context.Context, transaction platform.ReadTx, query sqlbuilder.Builder, operation string) (Row, error) {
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
	if err == nil {
		recordRows(transaction, table.name, operation, 1)
	}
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

type tableRowWriteScope interface {
	CheckTableRowWrite(string, any) error
}

// Put inserts, upserts or updates the row according to expected and returns its stored version.
func (table Table[Row, Columns]) Put(ctx context.Context, transaction platform.Tx, row Row, expected int64) (Row, error) {
	var empty Row
	if err := table.checkWrite(transaction); err != nil {
		return empty, err
	}
	columns := table.structure.Columns()
	values := table.structure.Values(row)
	identifier := table.identifier()
	scope, scoped := transaction.(tableRowWriteScope)
	checkTenant := scoped && table.name == "tenants"
	var id string
	if checkTenant {
		if err := scope.CheckTableRowWrite(table.name, row); err != nil {
			return empty, err
		}
		id = values[slices.Index(columns, "id")].(string)
		if expected != platform.Absent {
			if err := table.checkStoredTenant(ctx, transaction, scope, id); err != nil {
				return empty, err
			}
		}
	}

	var query sqlbuilder.Builder
	switch expected {
	case platform.Absent, platform.Any:
		insert := sqlbuilder.PostgreSQL.NewInsertBuilder().InsertInto(identifier)
		insertColumns := make([]string, 0, len(columns))
		insertValues := make([]any, 0, len(values))
		assignments := make([]string, 0, len(columns))
		for index, column := range columns {
			switch column {
			case "tenant", "version", "generation":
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
			if checkTenant {
				conflict += " WHERE " + identifier + ".region = EXCLUDED.region"
			}
		}
		insert.SQL(conflict)
		query = insert.Returning(columns...)
	default:
		update := sqlbuilder.PostgreSQL.NewUpdateBuilder().Update(identifier)
		assignments := make([]string, 0, len(columns))
		for index, column := range columns {
			switch column {
			case "tenant", "version", "generation":
			case "id":
				update.Where(update.Equal("id", values[index]))
			default:
				assignments = append(assignments, update.Assign(column, values[index]))
				if checkTenant && column == "region" {
					update.Where(update.Equal(column, values[index]))
				}
			}
		}
		assignments = append(assignments, update.Incr("version"))
		update.Set(assignments...).Where(update.Equal("version", expected))
		query = update.Returning(columns...)
	}
	stored, err := table.readOne(ctx, transaction, query, "written")
	if errors.Is(err, platform.ErrNotFound) {
		// The write predicate also checks rows inserted or changed after the first read.
		if checkTenant && expected != platform.Absent {
			if regionError := table.checkStoredTenant(ctx, transaction, scope, id); regionError != nil {
				return stored, regionError
			}
		}
		return stored, platform.ErrConflict
	}
	return stored, err
}

func (table Table[Row, Columns]) checkStoredTenant(ctx context.Context, transaction platform.Tx, scope tableRowWriteScope, id string) error {
	stored, err := table.Get(ctx, transaction, id)
	if errors.Is(err, platform.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return scope.CheckTableRowWrite(table.name, stored)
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
	scope, scoped := transaction.(tableRowWriteScope)
	checkTenant := scoped && table.name == "tenants"
	if checkTenant {
		var rejected error
		if err := table.Each(ctx, transaction, filter, func(row Row) bool {
			rejected = scope.CheckTableRowWrite(table.name, row)
			return rejected == nil
		}); err != nil {
			return err
		}
		if rejected != nil {
			return rejected
		}
	}
	query := sqlbuilder.PostgreSQL.NewDeleteBuilder().DeleteFrom(table.identifier())
	statement, arguments := query.Where(filter.render(&query.Cond)).Build()
	rows, err := backend(transaction)
	if err != nil {
		return err
	}
	var affected int64
	if checkTenant {
		// Check the actual deleted rows as well, since the predicate can gain matches after the first read.
		err = rows.Query(ctx, func(result pgx.Rows) error {
			for result.Next() {
				row, decodeError := pgx.RowToStructByName[Row](result)
				if decodeError != nil {
					return decodeError
				}
				if scopeError := scope.CheckTableRowWrite(table.name, row); scopeError != nil {
					return scopeError
				}
			}
			affected = result.CommandTag().RowsAffected()
			return result.Err()
		}, statement+" RETURNING "+strings.Join(table.structure.Columns(), ", "), arguments...)
	} else {
		affected, err = rows.ExecRows(ctx, statement, arguments...)
	}
	if err == nil {
		recordRows(transaction, table.name, "written", affected)
	}
	return err
}

// Find returns matched rows, or ErrScanLimit if the result exceeds the transaction's limit.
func (table Table[Row, Columns]) Find(ctx context.Context, transaction platform.ReadTx, filter Filter[Row], order ...Order[Row]) ([]Row, error) {
	rows, err := backend(transaction)
	if err != nil {
		return nil, err
	}
	limit := rows.ScanLimit()
	found, err := readRows[Row](ctx, rows, table.selectRows(filter, order).Limit(limit+1))
	if err != nil {
		return nil, err
	}
	recordRows(transaction, table.name, "read", int64(len(found)))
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
	var read int64
	err = rows.Query(ctx, func(rows pgx.Rows) error {
		for rows.Next() {
			row, decodeError := pgx.RowToStructByName[Row](rows)
			if decodeError != nil {
				return decodeError
			}
			read++
			if !each(row) {
				break
			}
		}
		return rows.Err()
	}, statement, arguments...)
	recordRows(transaction, table.name, "read", read)
	return err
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
	if err == nil {
		recordRows(transaction, table.name, "read", 1)
	}
	return count, err
}
