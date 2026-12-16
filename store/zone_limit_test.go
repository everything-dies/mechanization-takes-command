package store_test

import (
	"os"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

func TestZoneLimitSerializesConcurrentInserts(test *testing.T) {
	boundary, err := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`))
	if err != nil {
		test.Fatal(err)
	}
	for _, isolation := range []platform.Isolation{platform.ReadCommitted, platform.RepeatableRead, platform.Serializable} {
		test.Run(string(isolation), func(test *testing.T) {
			pool := storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary)
				SELECT 'lisbon', n::text, 'Zone', ST_Multi(ST_MakeEnvelope(0, 0, 1, 1, 4326))
				FROM generate_series(1, 499) AS n`)
			database, zones := postgres.New(pool), tables.Zones
			ctx := test.Context()
			ready, start, results := make(chan struct{}, 2), make(chan struct{}), make(chan error, 2)
			for _, id := range []string{"zone-a", "zone-b"} {
				go func(id string) {
					results <- database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon", Isolation: isolation}, func(transaction platform.Tx) error {
						if _, err := zones.Count(ctx, transaction, zones.C.ID.Is("missing")); err != nil {
							return err
						}
						ready <- struct{}{}
						<-start
						_, err := zones.Put(ctx, transaction, tables.Zone{ID: id, Name: "Zone", Boundary: boundary}, platform.Absent)
						return err
					})
				}(id)
			}
			<-ready
			<-ready
			close(start)
			var successes int
			for range 2 {
				if err := <-results; err == nil {
					successes++
				}
			}
			if successes != 1 {
				test.Fatalf("successful inserts = %d, want 1", successes)
			}
		})
	}
}

func TestZoneLimitAllowsUpdatingAnExistingZoneAtCapacity(test *testing.T) {
	database := postgres.New(storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary)
		SELECT 'lisbon', n::text, 'Zone', ST_Multi(ST_MakeEnvelope(0, 0, 1, 1, 4326))
		FROM generate_series(1, 500) AS n`))
	zones := tables.Zones
	boundary, err := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`))
	if err != nil {
		test.Fatal(err)
	}
	err = database.Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		zone, putError := zones.Put(test.Context(), transaction, tables.Zone{ID: "1", Name: "Updated", Boundary: boundary}, platform.Any)
		if putError != nil {
			return putError
		}
		if zone.Name != "Updated" {
			test.Errorf("updated zone name = %q, want Updated", zone.Name)
		}
		return nil
	})
	if err != nil {
		test.Fatalf("update at the 500-zone limit: %v", err)
	}
}

func TestZoneLimitMigrationRejectsExistingOverLimitCities(test *testing.T) {
	pool := storetest.New(test)
	config, err := pgxpool.ParseConfig(os.Getenv("STORETEST_DATABASE_URL"))
	if err != nil {
		test.Fatal(err)
	}
	config.ConnConfig.Database = pool.Config().ConnConfig.Database
	admin, err := pgxpool.NewWithConfig(test.Context(), config)
	if err != nil {
		test.Fatal(err)
	}
	defer admin.Close()
	database := stdlib.OpenDBFromPool(admin)
	defer func() {
		if closeError := database.Close(); closeError != nil {
			test.Error(closeError)
		}
	}()
	provider, err := goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_db_version"))
	if err != nil {
		test.Fatal(err)
	}
	if _, downError := provider.DownTo(test.Context(), 17); downError != nil {
		test.Fatal(downError)
	}
	if _, deleteError := admin.Exec(test.Context(), "DELETE FROM public.goose_db_version WHERE version_id = 18 AND NOT is_applied"); deleteError != nil {
		test.Fatal(deleteError)
	}
	connection, err := admin.Acquire(test.Context())
	if err != nil {
		test.Fatal(err)
	}
	defer connection.Release()
	for _, statement := range []string{
		"SET ROLE service_contracts_owner",
		"SELECT set_config('app.tenant', 'lisbon', false)",
		`INSERT INTO public.zones (tenant, id, name, boundary)
			SELECT 'lisbon', n::text, 'Zone', ST_Multi(ST_MakeEnvelope(0, 0, 1, 1, 4326))
			FROM generate_series(1, 501) AS n`,
		"RESET ROLE",
	} {
		if _, executeError := connection.Exec(test.Context(), statement); executeError != nil {
			test.Fatal(executeError)
		}
	}
	var inserted int
	if countError := admin.QueryRow(test.Context(), "SELECT count(*) FROM public.zones WHERE tenant = 'lisbon'").Scan(&inserted); countError != nil || inserted != 501 {
		test.Fatalf("legacy zone rows = %d, %v; want 501", inserted, countError)
	}
	provider, err = goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_db_version"))
	if err != nil {
		test.Fatal(err)
	}
	_, err = provider.UpTo(test.Context(), 18)
	if err == nil || !strings.Contains(err.Error(), "lisbon") || !strings.Contains(err.Error(), "zones_per_city_limit") {
		test.Fatalf("migration error for an over-limit city = %v", err)
	}
}
