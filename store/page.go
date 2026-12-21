package store

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

type pageCursor struct {
	Sort   string            `json:"sort"`
	Values []json.RawMessage `json:"values"`
}

// PreparePage validates a cursor and prepares the key-set read before the transaction begins.
func (table Table[Row, Columns]) PreparePage(sort string, orders []string, after string, size int) (
	func(context.Context, platform.ReadTx, Filter[Row]) ([]Row, string, error), error,
) {
	if size < 1 || size == math.MaxInt {
		return nil, errors.New("list page size is out of bounds")
	}
	columns := make([]string, 0, len(orders)+1)
	for _, order := range orders {
		columns = append(columns, strings.TrimPrefix(order, "-"))
	}
	if len(columns) == 0 || columns[len(columns)-1] != "id" {
		columns = append(columns, "id")
	}
	fields := table.structure.AddrWithCols(columns, new(Row))
	if len(fields) != len(columns) {
		return nil, errors.New("list order does not match the table")
	}
	var key []any
	if after != "" {
		key = fields
		if err := decodeCursor(after, sort, key); err != nil {
			return nil, err
		}
	}
	descending := len(orders) != 0 && strings.HasPrefix(orders[0], "-")
	return func(ctx context.Context, transaction platform.ReadTx, filter Filter[Row]) ([]Row, string, error) {
		return table.readPage(ctx, transaction, filter, sort, columns, key, size, descending)
	}, nil
}

func (table Table[Row, Columns]) readPage(ctx context.Context, transaction platform.ReadTx, filter Filter[Row],
	sort string, columns []string, key []any, size int, descending bool,
) ([]Row, string, error) {
	rows, err := backend(transaction)
	if err != nil {
		return nil, "", err
	}
	direction, comparison := " ASC", " > "
	if descending {
		direction, comparison = " DESC", " < "
	}
	query := sqlbuilder.PostgreSQL.NewSelectBuilder()
	query.Select(table.structure.Columns()...).From(table.identifier()).Where(filter.render(&query.Cond))
	quoted := make([]string, len(columns))
	for index, column := range columns {
		quoted[index] = sqlbuilder.PostgreSQL.Quote(column)
		query.OrderBy(quoted[index] + direction)
	}
	if len(key) != 0 {
		parameters := make([]string, len(key))
		for index, value := range key {
			parameters[index] = query.Var(value)
		}
		query.Where("(" + strings.Join(quoted, ", ") + ")" + comparison + "(" + strings.Join(parameters, ", ") + ")")
	}
	found, err := readRows[Row](ctx, rows, query.Limit(size+1))
	if err != nil {
		var state interface{ SQLState() string }
		if len(key) != 0 && errors.As(err, &state) && strings.HasPrefix(state.SQLState(), "22") {
			return nil, "", badCursor
		}
		return nil, "", err
	}
	recordRows(transaction, table.name, "read", int64(len(found)))
	if len(found) <= size {
		return found, "", nil
	}
	next, err := json.Marshal(struct {
		Sort   string `json:"sort"`
		Values []any  `json:"values"`
	}{Sort: sort, Values: table.structure.AddrWithCols(columns, &found[size-1])})
	if err != nil {
		return nil, "", err
	}
	return found[:size], base64.RawURLEncoding.EncodeToString(next), nil
}

var badCursor = platform.FieldError{Field: "after", Message: "is not a cursor for this sort"}

func decodeCursor(encoded string, sort string, key []any) error {
	raw, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return badCursor
	}
	var cursor pageCursor
	if err := json.Unmarshal(raw, &cursor); err != nil || cursor.Sort != sort || len(cursor.Values) != len(key) {
		return badCursor
	}
	for index, value := range cursor.Values {
		if bytes.Equal(value, []byte("null")) || json.Unmarshal(value, key[index]) != nil {
			return badCursor
		}
		switch argument := key[index].(type) {
		case *string:
			if strings.ContainsRune(*argument, 0) {
				return badCursor
			}
		case driver.Valuer:
			if decoded, err := argument.Value(); err != nil || decoded == nil {
				return badCursor
			}
		}
	}
	return nil
}

func readRows[Row any](ctx context.Context, rows relational.Rows, query sqlbuilder.Builder) ([]Row, error) {
	statement, arguments := query.Build()
	var found []Row
	err := rows.Query(ctx, func(rows pgx.Rows) error {
		var readError error
		found, readError = pgx.CollectRows(rows, pgx.RowToStructByName[Row])
		return readError
	}, statement, arguments...)
	return found, err
}
