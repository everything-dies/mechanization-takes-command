// Package store defines and runs typed relational table operations.
package store

import (
	"strings"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5/pgtype"
)

// Instant converts a UTC wall-clock instant for a timestamptz table column.
func Instant(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value.UTC(), Valid: true}
}

// Filter is a predicate built by a generated table's typed columns.
// Its zero value matches every row.
type Filter[Row any] struct {
	_     [0]*Row
	build func(*sqlbuilder.Cond) string
}

func (filter Filter[Row]) render(condition *sqlbuilder.Cond) string {
	if filter.build == nil {
		return "TRUE"
	}
	return filter.build(condition)
}

// Order is a sort direction on a generated column.
type Order[Row any] struct {
	_          [0]*Row
	expression string
}

// Column makes filters and sort orders using the Go type of its column.
type Column[Value, Row any] struct {
	_    [0]*Row
	name string
}

// NewColumn binds a generated identifier to a Go type.
func NewColumn[Value, Row any](access relational.Access, name string) Column[Value, Row] {
	access.Require()
	return Column[Value, Row]{name: sqlbuilder.PostgreSQL.Quote(name)}
}

func (column Column[Value, Row]) identifier() string {
	if column.name == "" {
		panic("a store column must come from a generated table")
	}
	return column.name
}

// Is matches values equal to value.
func (column Column[Value, Row]) Is(value Value) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.Equal(column.identifier(), value) }}
}

// Not matches values unequal to value.
func (column Column[Value, Row]) Not(value Value) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.NotEqual(column.identifier(), value) }}
}

// In matches any of the values. An empty set matches no rows.
func (column Column[Value, Row]) In(values ...Value) Filter[Row] {
	if len(values) == 0 {
		return Either[Row]()
	}
	arguments := make([]any, len(values))
	for index, value := range values {
		arguments[index] = value
	}
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.In(column.identifier(), arguments...) }}
}

// Above matches values greater than value.
func (column Column[Value, Row]) Above(value Value) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.GreaterThan(column.identifier(), value) }}
}

// From matches values greater than or equal to value.
func (column Column[Value, Row]) From(value Value) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.GreaterEqualThan(column.identifier(), value) }}
}

// Below matches values less than value.
func (column Column[Value, Row]) Below(value Value) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.LessThan(column.identifier(), value) }}
}

// Until matches values less than or equal to value.
func (column Column[Value, Row]) Until(value Value) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.LessEqualThan(column.identifier(), value) }}
}

// Missing matches SQL NULL.
func (column Column[Value, Row]) Missing() Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string { return condition.IsNull(column.identifier()) }}
}

// Up sorts in ascending order.
func (column Column[Value, Row]) Up() Order[Row] {
	return Order[Row]{expression: column.identifier() + " ASC"}
}

// Down sorts in descending order.
func (column Column[Value, Row]) Down() Order[Row] {
	return Order[Row]{expression: column.identifier() + " DESC"}
}

// Text adds literal prefix and substring matching to string columns.
type Text[Row any] struct{ Column[string, Row] }

var escapeLike = strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`)

// Starts matches a case-sensitive literal prefix.
func (column Text[Row]) Starts(prefix string) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string {
		return condition.Like(column.identifier(), escapeLike.Replace(prefix)+"%")
	}}
}

// Has matches a literal substring, ignoring case.
func (column Text[Row]) Has(part string) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string {
		return condition.ILike(column.identifier(), "%"+escapeLike.Replace(part)+"%")
	}}
}

// All matches every predicate. With no predicates it matches every row.
func All[Row any](filters ...Filter[Row]) Filter[Row] {
	if len(filters) == 0 {
		return Filter[Row]{}
	}
	return combine((*sqlbuilder.Cond).And, filters)
}

// Either matches at least one predicate. With no predicates it matches no rows.
func Either[Row any](filters ...Filter[Row]) Filter[Row] {
	if len(filters) == 0 {
		return Filter[Row]{build: func(*sqlbuilder.Cond) string { return "FALSE" }}
	}
	return combine((*sqlbuilder.Cond).Or, filters)
}

func combine[Row any](join func(*sqlbuilder.Cond, ...string) string, filters []Filter[Row]) Filter[Row] {
	filters = append([]Filter[Row](nil), filters...)
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string {
		predicates := make([]string, len(filters))
		for index, filter := range filters {
			predicates[index] = filter.render(condition)
		}
		return join(condition, predicates...)
	}}
}

// Except negates a predicate.
func Except[Row any](filter Filter[Row]) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string {
		return condition.Not("(" + filter.render(condition) + ")")
	}}
}
