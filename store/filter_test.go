package store

import (
	"reflect"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/huandu/go-sqlbuilder"
)

func TestFiltersAndOrders(test *testing.T) {
	status := Text[struct{}]{Column: NewColumn[string, struct{}](relational.Key(), "status")}
	position := NewColumn[int64, struct{}](relational.Key(), "position")
	for _, fixture := range []struct {
		name      string
		filter    Filter[struct{}]
		predicate string
		arguments []any
	}{
		{"equal", status.Is("active"), `"status" = $1`, []any{"active"}},
		{"unequal", status.Not("draft"), `"status" <> $1`, []any{"draft"}},
		{"in", status.In("active", "draft"), `"status" IN ($1, $2)`, []any{"active", "draft"}},
		{"empty in", status.In(), "FALSE", nil},
		{"above", position.Above(1), `"position" > $1`, []any{int64(1)}},
		{"from", position.From(1), `"position" >= $1`, []any{int64(1)}},
		{"below", position.Below(4), `"position" < $1`, []any{int64(4)}},
		{"until", position.Until(4), `"position" <= $1`, []any{int64(4)}},
		{"missing", position.Missing(), `"position" IS NULL`, nil},
		{"prefix", status.Starts(`50%_\`), `"status" LIKE $1`, []any{`50\%\_\\%`}},
		{"contains", status.Has(`50%_\`), `"status" ILIKE $1`, []any{`%50\%\_\\%`}},
		{"all", All[struct{}](), "TRUE", nil},
		{"either empty", Either[struct{}](), "FALSE", nil},
		{"zero", Filter[struct{}]{}, "TRUE", nil},
		{"except", Except(status.Is("draft")), `NOT ("status" = $1)`, []any{"draft"}},
		{"nested", All(position.From(1), Either(status.Is("active"), Except(status.Is("draft")))),
			`("position" >= $1 AND ("status" = $2 OR NOT ("status" = $3)))`, []any{int64(1), "active", "draft"}},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			query := sqlbuilder.PostgreSQL.NewSelectBuilder().Select("*").From("assignment_rules")
			statement, arguments := query.Where(fixture.filter.render(&query.Cond)).OrderBy(position.Up().expression, status.Down().expression).Build()
			want := "SELECT * FROM assignment_rules WHERE " + fixture.predicate + ` ORDER BY "position" ASC, "status" DESC`
			if statement != want || len(arguments) != len(fixture.arguments) || (len(arguments) > 0 && !reflect.DeepEqual(arguments, fixture.arguments)) {
				test.Errorf("built %q with %#v, want %q with %#v", statement, arguments, want, fixture.arguments)
			}
		})
	}
}
