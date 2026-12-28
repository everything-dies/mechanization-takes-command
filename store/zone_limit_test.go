package store_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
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
	admin := storetest.Admin(test, pool)
	database := stdlib.OpenDBFromPool(admin)
	defer func() {
		if closeError := database.Close(); closeError != nil {
			test.Error(closeError)
		}
	}()
	provider, err := goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_consumer_version"))
	if err != nil {
		test.Fatal(err)
	}
	if _, downError := provider.DownTo(test.Context(), 17); downError != nil {
		test.Fatal(downError)
	}
	if _, deleteError := admin.Exec(test.Context(), "DELETE FROM public.goose_consumer_version WHERE version_id = 18 AND NOT is_applied"); deleteError != nil {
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
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_consumer_version"))
	if err != nil {
		test.Fatal(err)
	}
	_, err = provider.UpTo(test.Context(), 18)
	if err == nil || !strings.Contains(err.Error(), "lisbon") || !strings.Contains(err.Error(), "zones_per_city_limit") {
		test.Fatalf("migration error for an over-limit city = %v", err)
	}
}

func TestZoneLimitMigrationSerializesConcurrentInsert(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	database := stdlib.OpenDBFromPool(admin)
	defer func() {
		if closeError := database.Close(); closeError != nil {
			test.Error(closeError)
		}
	}()
	provider, err := goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_consumer_version"))
	if err != nil {
		test.Fatal(err)
	}
	if _, downError := provider.DownTo(test.Context(), 17); downError != nil {
		test.Fatal(downError)
	}
	if _, deleteError := admin.Exec(test.Context(), "DELETE FROM public.goose_consumer_version WHERE version_id = 18 AND NOT is_applied"); deleteError != nil {
		test.Fatal(deleteError)
	}
	const advisoryKey int64 = 824731
	control, err := admin.Acquire(test.Context())
	if err != nil {
		test.Fatal(err)
	}
	defer control.Release()
	if _, lockError := control.Exec(test.Context(), "SELECT pg_advisory_lock($1)", advisoryKey); lockError != nil {
		test.Fatal(lockError)
	}
	for _, statement := range []string{
		"SET ROLE service_contracts_owner",
		fmt.Sprintf(`CREATE FUNCTION public.pause_zone_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(%d); RETURN NEW; END $$`, advisoryKey),
		"CREATE TRIGGER pause_zone_insert BEFORE INSERT ON public.zones FOR EACH ROW EXECUTE FUNCTION public.pause_zone_insert()",
		"RESET ROLE",
	} {
		if _, setupError := control.Exec(test.Context(), statement); setupError != nil {
			test.Fatal(setupError)
		}
	}
	defer func() {
		_, _ = control.Exec(test.Context(), "SELECT pg_advisory_unlock($1)", advisoryKey)
		_, _ = admin.Exec(test.Context(), "SET ROLE service_contracts_owner; DROP TRIGGER pause_zone_insert ON public.zones; DROP FUNCTION public.pause_zone_insert(); RESET ROLE")
	}()
	insert := make(chan error, 1)
	go func() {
		_, insertError := admin.Exec(test.Context(), `INSERT INTO public.zones (tenant, id, name, boundary)
			VALUES ('lisbon', 'during-migration', 'Zone', ST_Multi(ST_MakeEnvelope(0, 0, 1, 1, 4326)))`)
		insert <- insertError
	}()
	waitFor := func(description, query string, args ...any) {
		test.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var waiting bool
			if queryError := admin.QueryRow(test.Context(), query, args...).Scan(&waiting); queryError != nil {
				test.Fatal(queryError)
			}
			if waiting {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		test.Fatalf("timed out waiting for %s", description)
	}
	waitFor("insert to hold the zones row lock", `SELECT EXISTS (
		SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%during-migration%'
	)`)
	migration := make(chan error, 1)
	go func() {
		_, upError := provider.UpTo(test.Context(), 18)
		migration <- upError
	}()
	waitFor("migration to request its zones lock", `SELECT EXISTS (
		SELECT 1 FROM pg_locks WHERE relation = 'public.zones'::regclass AND mode = 'ShareRowExclusiveLock' AND NOT granted
	)`)
	if _, unlockError := control.Exec(test.Context(), "SELECT pg_advisory_unlock($1)", advisoryKey); unlockError != nil {
		test.Fatal(unlockError)
	}
	if insertError := <-insert; insertError != nil {
		test.Fatalf("concurrent insert: %v", insertError)
	}
	if migrationError := <-migration; migrationError != nil {
		test.Fatalf("migration: %v", migrationError)
	}
	var zones, count int
	if queryError := admin.QueryRow(test.Context(), "SELECT count(*) FROM public.zones WHERE tenant = 'lisbon'").Scan(&zones); queryError != nil {
		test.Fatal(queryError)
	}
	if queryError := admin.QueryRow(test.Context(), "SELECT zone_count FROM public.zone_counts WHERE id = 'lisbon'").Scan(&count); queryError != nil || count != zones {
		test.Fatalf("zone counter = %d, zones = %d, error = %v", count, zones, queryError)
	}
}
