package store_test

import (
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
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
	if _, err := provider.UpTo(ctx, 37); err != nil {
		test.Fatalf("reapply migration 37: %v", err)
	}
	assertTables(true)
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
