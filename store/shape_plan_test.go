package store

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

func TestShapeFiltersUseBoundedSequentialScanUnderRLS(test *testing.T) {
	ctx := test.Context()
	database := postgres.New(storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary)
		SELECT 'lisbon', x::text || '-' || y::text, 'Zone',
		       ST_Multi(ST_MakeEnvelope(x, y, x + 0.5, y + 0.5, 4326))
		FROM generate_series(0, 49) AS x CROSS JOIN generate_series(0, 9) AS y`, "ANALYZE public.zones"))
	shape := Shape[struct{}]{Column: NewColumn[platform.Area, struct{}](relational.Key(), "boundary")}
	area, areaError := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[0,0],[50,0],[50,10],[0,10],[0,0]]]}`))
	if areaError != nil {
		test.Fatal(areaError)
	}
	transactionError := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		rows, err := backend(transaction)
		if err != nil {
			return err
		}
		var configuredLimit int
		if err := rows.Query(ctx, func(result pgx.Rows) error {
			value, readError := pgx.CollectExactlyOneRow(result, pgx.RowTo[int])
			configuredLimit = value
			return readError
		}, "SELECT value FROM public.service_settings WHERE id = 'zones_per_city_limit'"); err != nil {
			return err
		}
		if configuredLimit != 500 {
			test.Fatalf("zones_per_city_limit = %d, want 500", configuredLimit)
		}
		if err := rows.Query(ctx, func(result pgx.Rows) error {
			count, readError := pgx.CollectExactlyOneRow(result, pgx.RowTo[int])
			if count != configuredLimit {
				test.Fatalf("application role sees %d zones, want %d", count, configuredLimit)
			}
			return readError
		}, "SELECT count(*) FROM public.zones"); err != nil {
			return err
		}
		var worstMS float64
		for _, fixture := range []struct {
			name   string
			filter Filter[struct{}]
		}{
			{"Covers", shape.Covers(platform.Point{Lon: 25.25, Lat: 5.25})},
			{"Overlaps", shape.Overlaps(area)},
		} {
			query := sqlbuilder.PostgreSQL.NewSelectBuilder().Select("count(*)").From("public.zones")
			statement, arguments := query.Where(fixture.filter.render(&query.Cond)).Build()
			if err := rows.Query(ctx, func(result pgx.Rows) error {
				plan, err := pgx.CollectRows(result, pgx.RowTo[string])
				if err != nil {
					return err
				}
				text := strings.Join(plan, "\n")
				if !strings.Contains(text, "Seq Scan on zones") {
					test.Errorf("%s plan did not scan the protected zones table:\n%s", fixture.name, text)
				}
				match := regexp.MustCompile(`Execution Time: ([0-9.]+) ms`).FindStringSubmatch(text)
				if match == nil {
					return fmt.Errorf("%s plan has no execution time: %s", fixture.name, text)
				}
				elapsed, parseError := strconv.ParseFloat(match[1], 64)
				if parseError != nil {
					return parseError
				}
				if elapsed > worstMS {
					worstMS = elapsed
				}
				return nil
			}, "EXPLAIN (ANALYZE, BUFFERS) "+statement, arguments...); err != nil {
				return err
			}
		}
		test.Logf("500-zone protected-table worst query: %.3f ms", worstMS)
		if err := rows.Exec(ctx, "SAVEPOINT zone_limit_check"); err != nil {
			return err
		}
		insertError := rows.Exec(ctx, `INSERT INTO public.zones (tenant, id, name, boundary)
			VALUES ('lisbon', 'over-limit', 'Zone', ST_Multi(ST_MakeEnvelope(0, 0, 1, 1, 4326)))`)
		if err := rows.Exec(ctx, "ROLLBACK TO SAVEPOINT zone_limit_check"); err != nil {
			return err
		}
		if insertError == nil {
			test.Error("the application role inserted zone 501")
		}
		return nil
	})
	if transactionError != nil {
		test.Fatal(transactionError)
	}
}
