package store

import (
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

func TestShapeFiltersUseGiSTIndex(test *testing.T) {
	ctx := test.Context()
	database := postgres.New(storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary)
		SELECT 'lisbon', x::text || '-' || y::text, 'Zone',
		       ST_Multi(ST_MakeEnvelope(x, y, x + 0.5, y + 0.5, 4326))
		FROM generate_series(0, 100) AS x CROSS JOIN generate_series(0, 80) AS y`, "ANALYZE public.zones"))
	shape := Shape[struct{}]{Column: NewColumn[platform.Area, struct{}](relational.Key(), "boundary")}
	area, areaError := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[10,20],[10.5,20],[10.5,20.5],[10,20.5],[10,20]]]}`))
	if areaError != nil {
		test.Fatal(areaError)
	}
	transactionError := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		rows, err := backend(transaction)
		if err != nil {
			return err
		}
		var overlapLeakproof bool
		if err := rows.Query(ctx, func(result pgx.Rows) error {
			leakproof, readError := pgx.CollectExactlyOneRow(result, pgx.RowTo[bool])
			overlapLeakproof = leakproof
			return readError
		}, "SELECT proleakproof FROM pg_proc WHERE oid = 'public.geometry_overlaps(public.geometry,public.geometry)'::regprocedure"); err != nil {
			return err
		}
		relation, index := "public.zones", "zones_boundary"
		if !overlapLeakproof {
			// Old PostGIS releases block spatial index predicates at the row security barrier.
			// Check the index path on a temporary copy of rows visible to the application role.
			test.Log("PostGIS geometry_overlaps is not leakproof; testing GiST on rows already scoped by the city policy")
			for _, statement := range []string{
				"CREATE TEMP TABLE visible_zones ON COMMIT DROP AS SELECT boundary FROM public.zones",
				"CREATE INDEX visible_zones_boundary ON visible_zones USING gist (boundary)",
				"ANALYZE visible_zones",
			} {
				if err := rows.Exec(ctx, statement); err != nil {
					return err
				}
			}
			relation, index = "pg_temp.visible_zones", "visible_zones_boundary"
		}
		for _, fixture := range []struct {
			name   string
			filter Filter[struct{}]
		}{
			{"Covers", shape.Covers(platform.Point{Lon: 10.4, Lat: 20.4})},
			{"Overlaps", shape.Overlaps(area)},
		} {
			query := sqlbuilder.PostgreSQL.NewSelectBuilder().Select("count(*)").From(relation)
			statement, arguments := query.Where(fixture.filter.render(&query.Cond)).Build()
			if err := rows.Query(ctx, func(result pgx.Rows) error {
				plan, err := pgx.CollectRows(result, pgx.RowTo[string])
				if err != nil {
					return err
				}
				if !strings.Contains(strings.Join(plan, "\n"), index) {
					test.Errorf("%s plan did not use %s:\n%s", fixture.name, index, strings.Join(plan, "\n"))
				} else {
					test.Logf("%s used %s", fixture.name, index)
				}
				return nil
			}, "EXPLAIN "+statement, arguments...); err != nil {
				return err
			}
		}
		return nil
	})
	if transactionError != nil {
		test.Fatal(transactionError)
	}
}
