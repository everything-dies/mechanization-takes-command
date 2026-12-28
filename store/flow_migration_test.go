package store_test

import (
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

func TestFlowMigrationDownThenUp(test *testing.T) {
	ctx := test.Context()
	admin := storetest.Admin(test, storetest.New(test))
	provider := migrationProvider(test, admin)
	assertTables := func(want bool) {
		test.Helper()
		for _, table := range []string{"public.flow_runs", "public.flow_guards", "public.flow_run_tenants"} {
			var exists bool
			err := admin.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists)
			if err != nil || exists != want {
				test.Errorf("%s exists = %t, %v, want %t", table, exists, err, want)
			}
		}
	}
	if _, err := provider.DownTo(ctx, 36); err != nil {
		test.Fatalf("roll back migration 37: %v", err)
	}
	assertTables(false)
	if _, err := provider.Up(ctx); err != nil {
		test.Fatalf("reapply each migration from 37: %v", err)
	}
	assertTables(true)
}

func TestEnsureIntentMigrationRefusesCollidingRollback(test *testing.T) {
	ctx := test.Context()
	admin := storetest.Admin(test, storetest.New(test))
	provider := migrationProvider(test, admin)
	if _, err := provider.DownTo(ctx, 43); err != nil {
		test.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `INSERT INTO public.ensure_intents (region, feature, definition_hash, action, desired)
		VALUES ('west', 'pilot', repeat('a', 64), 'pilot.ensured', '{}')`); err != nil {
		test.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 44); err != nil {
		test.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `INSERT INTO public.ensure_intents (region, tenant, feature, definition_hash, action, desired)
		VALUES ('west', 'porto', 'pilot', repeat('a', 64), 'pilot.ensured', '{}')`); err != nil {
		test.Fatal(err)
	}
	_, err := provider.DownTo(ctx, 43)
	var collision *pgconn.PgError
	if !errors.As(err, &collision) || collision.Code != "23505" {
		test.Fatalf("rollback with duplicate regional key = %v, want unique violation", err)
	}
	var count int
	err = admin.QueryRow(ctx, "SELECT count(*) FROM public.ensure_intents WHERE tenant IN ('', 'porto')").Scan(&count)
	if err != nil || count != 2 {
		test.Fatalf("intents after refused rollback = %d, error %v, want both scopes", count, err)
	}
}

func TestPilotSampleSizeIsPositive(test *testing.T) {
	admin := storetest.Admin(test, storetest.New(test, `INSERT INTO public.price_pilots (tenant, id, starts_at, ends_at, status)
		VALUES ('lisbon', 'central', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled')`))
	_, err := admin.Exec(test.Context(), "UPDATE public.price_pilots SET sample_size = 0")
	var refused *pgconn.PgError
	if !errors.As(err, &refused) || refused.Code != "23514" {
		test.Errorf("sample size 0 = %v, want a check violation", err)
	}
}

func TestGuardMigrationDownThenUp(test *testing.T) {
	ctx := test.Context()
	admin := storetest.Admin(test, storetest.New(test))
	provider := migrationProvider(test, admin)
	assertFunctions := func(want bool) {
		test.Helper()
		for _, function := range []string{"public.guard_columns(regclass, text[])", "public.enforce_guarded_columns()"} {
			var exists, appExecute bool
			err := admin.QueryRow(ctx, `SELECT routine IS NOT NULL,
				coalesce(has_function_privilege('service_contracts_app', routine, 'EXECUTE'), false)
				FROM to_regprocedure($1) AS routine`, function).Scan(&exists, &appExecute)
			if err != nil || exists != want || appExecute {
				test.Errorf("%s exists = %t, application EXECUTE = %t, error = %v, want existence %t and no application EXECUTE",
					function, exists, appExecute, err, want)
			}
		}
	}
	assertFunctions(true)
	if _, err := provider.DownTo(ctx, 38); err != nil {
		test.Fatalf("roll back migration 39: %v", err)
	}
	assertFunctions(false)
	if _, err := provider.UpTo(ctx, 39); err != nil {
		test.Fatalf("reapply migration 39: %v", err)
	}
	assertFunctions(true)
}

func migrationProvider(test *testing.T, admin *pgxpool.Pool) *goose.Provider {
	test.Helper()
	database := stdlib.OpenDBFromPool(admin)
	test.Cleanup(func() {
		if err := database.Close(); err != nil {
			test.Error(err)
		}
	})
	provider, err := goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_db_version"))
	if err != nil {
		test.Fatal(err)
	}
	return provider
}
