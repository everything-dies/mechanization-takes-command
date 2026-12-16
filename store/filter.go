// Package store defines and runs typed relational table operations.
package store

import (
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/huandu/go-sqlbuilder"
)

// Filter is a predicate built by a generated table's typed columns.
// Its zero value matches every row.
type Filter struct {
	build func(*sqlbuilder.Cond) string
}

func (filter Filter) render(condition *sqlbuilder.Cond) string {
	if filter.build == nil {
		return "TRUE"
	}
	return filter.build(condition)
}

// Order is a sort direction on a generated column.
type Order struct{ expression string }

// Column makes filters and sort orders using the Go type of its column.
type Column[Value any] struct{ name string }

// NewColumn binds a generated identifier to a Go type.
func NewColumn[Value any](access relational.Access, name string) Column[Value] {
	access.Require()
	return Column[Value]{name: sqlbuilder.PostgreSQL.Quote(name)}
}

func (column Column[Value]) identifier() string {
	if column.name == "" {
		panic("a store column must come from a generated table")
	}
	return column.name
}

// Is matches values equal to value.
func (column Column[Value]) Is(value Value) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.Equal(column.identifier(), value) }}
}

// Not matches values unequal to value.
func (column Column[Value]) Not(value Value) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.NotEqual(column.identifier(), value) }}
}

// In matches any of the values. An empty set matches no rows.
func (column Column[Value]) In(values ...Value) Filter {
	if len(values) == 0 {
		return Either()
	}
	arguments := make([]any, len(values))
	for index, value := range values {
		arguments[index] = value
	}
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.In(column.identifier(), arguments...) }}
}

// Above matches values greater than value.
func (column Column[Value]) Above(value Value) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.GreaterThan(column.identifier(), value) }}
}

// From matches values greater than or equal to value.
func (column Column[Value]) From(value Value) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.GreaterEqualThan(column.identifier(), value) }}
}

// Below matches values less than value.
func (column Column[Value]) Below(value Value) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.LessThan(column.identifier(), value) }}
}

// Until matches values less than or equal to value.
func (column Column[Value]) Until(value Value) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.LessEqualThan(column.identifier(), value) }}
}

// Missing matches SQL NULL.
func (column Column[Value]) Missing() Filter {
	return Filter{func(condition *sqlbuilder.Cond) string { return condition.IsNull(column.identifier()) }}
}

// Up sorts in ascending order.
func (column Column[Value]) Up() Order { return Order{expression: column.identifier() + " ASC"} }

// Down sorts in descending order.
func (column Column[Value]) Down() Order { return Order{expression: column.identifier() + " DESC"} }

// Text adds literal prefix and substring matching to string columns.
type Text struct{ Column[string] }

var escapeLike = strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`)

// Starts matches a case-sensitive literal prefix.
func (column Text) Starts(prefix string) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string {
		return condition.Like(column.identifier(), escapeLike.Replace(prefix)+"%")
	}}
}

// Has matches a literal substring, ignoring case.
func (column Text) Has(part string) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string {
		return condition.ILike(column.identifier(), "%"+escapeLike.Replace(part)+"%")
	}}
}

// All matches every predicate. With no predicates it matches every row.
func All(filters ...Filter) Filter {
	if len(filters) == 0 {
		return Filter{}
	}
	return combine((*sqlbuilder.Cond).And, filters)
}

// Either matches at least one predicate. With no predicates it matches no rows.
func Either(filters ...Filter) Filter {
	if len(filters) == 0 {
		return Filter{func(*sqlbuilder.Cond) string { return "FALSE" }}
	}
	return combine((*sqlbuilder.Cond).Or, filters)
}

func combine(join func(*sqlbuilder.Cond, ...string) string, filters []Filter) Filter {
	filters = append([]Filter(nil), filters...)
	return Filter{func(condition *sqlbuilder.Cond) string {
		predicates := make([]string, len(filters))
		for index, filter := range filters {
			predicates[index] = filter.render(condition)
		}
		return join(condition, predicates...)
	}}
}

// Except negates a predicate.
func Except(filter Filter) Filter {
	return Filter{func(condition *sqlbuilder.Cond) string {
		return condition.Not("(" + filter.render(condition) + ")")
	}}
}
