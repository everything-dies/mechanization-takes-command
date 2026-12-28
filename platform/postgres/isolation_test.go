package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestIsolationAllowsSameParkingID proves that a parking ID can be reused by two cities.
func TestIsolationAllowsSameParkingID(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	for _, city := range []string{"lisbon", "porto"} {
		run(test, database, city, func(transaction platform.Tx) error {
			_, err := tables.Tariffs.Put(ctx, transaction, tables.Tariff{
				ID: "day-rate", Name: city, Status: "active",
				UpdatedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
			}, platform.Absent)
			return err
		})
	}
	for _, city := range []string{"lisbon", "porto"} {
		run(test, database, city, func(transaction platform.Tx) error {
			tariff, err := tables.Tariffs.Get(ctx, transaction, "day-rate")
			if err != nil || tariff.Tenant != city || tariff.Name != city {
				return errors.Join(fmt.Errorf("%s sees tariff for %q named %q", city, tariff.Tenant, tariff.Name), err)
			}
			return nil
		})
	}
}

// TestIsolationBlocksCrossCityStatements exercises all four operations against another city's rows.
func TestIsolationBlocksCrossCityStatements(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	if err := inTenant(ctx, pool, "porto", insertDayTariff(ctx)); err != nil {
		test.Fatal(err)
	}
	err := inTenant(ctx, pool, "lisbon", func(transaction pgx.Tx) error {
		var count int
		if err := transaction.QueryRow(ctx, "SELECT count(*) FROM public.tariffs WHERE tenant = 'porto'").Scan(&count); err != nil || count != 0 {
			return errors.Join(fmt.Errorf("cross-city read saw %d rows", count), err)
		}
		for _, statement := range []string{
			"UPDATE public.tariffs SET name = 'Changed' WHERE tenant = 'porto'",
			"DELETE FROM public.tariffs WHERE tenant = 'porto'",
		} {
			tag, err := transaction.Exec(ctx, statement)
			if err != nil || tag.RowsAffected() != 0 {
				return errors.Join(fmt.Errorf("%s affected %d rows", statement, tag.RowsAffected()), err)
			}
		}
		_, err := transaction.Exec(ctx, `INSERT INTO public.tariffs (tenant, id, name, status, updated_at)
			VALUES ('porto', 'night-rate', 'Night tariff', 'active', now())`)
		return err
	})
	expectSQLState(test, err, "42501")
}

// TestIsolationCrossCityStatementsForEveryTenantTable checks policy behavior as the application role.
func TestIsolationCrossCityStatementsForEveryTenantTable(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	fixtures := []struct {
		table, columns, values, key, counter string
	}{
		{"tariffs", "id, name, status, updated_at", "$2, 'Tariff', 'active', now()", "id", "version"},
		{"rate_bands", "id, tariff_id, starts_at, ends_at, hourly", "$2, $2, '08:00', '09:00', 120", "id", "version"},
		{"zones", "id, name, boundary", "$2, 'Zone', ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))', 4326)", "id", "version"},
		{"facilities", "id, zone_id, name, kind, updated_at", "$2, $2, 'Facility', 'garage', now()", "id", "version"},
		{"facility_occupancies", "id, facility, hour, occupied", "$2, 'garage', now(), 12", "id", "version"},
		{"assignment_rules", "id, facility_id, tariff_id, position", "$2, $2, $2, 1", "id", "version"},
		{"daily_coverage", "id, facility_id, tariff_id, day", "$2, $2, $2, '2026-01-01'", "id", "version"},
		{"free_hour_rules", "id, minutes", "$2, 60", "id", "version"},
		{"driver_groups", "id, revision, name", "$2, 'r1', 'Driver group'", "id", "version"},
		{"documents", "name, key, doc", "'fixture', $2, '{}'", "name, key", "version"},
		{"outbox_messages", "id, topic, trace_id, attempt", "$2, 'fixture', 'trace', 0", "id", "attempt"},
		{"outbox_deliveries", "id, message_id, sink, job_id", "$2, $2, 'tariff-changes', 1", "id", "replay_number"},
		{"price_pilots", "id, starts_at, ends_at, status", "$2, now(), now() + interval '1 hour', 'scheduled'", "id", "version"},
		{"schedule_state", "id, region, tenant_scope, job_name", "$2, 'west', $1, $2", "id", "version"},
		{"tracked_operations", "id, feature, region, principal, trace_id, input, job_id, job_queue, state", "$2, 'tracked-test', 'eu-central', 'ana', 'trace', '{}'::jsonb, 1, 'default', 'queued'", "id", "version"},
		{"flow_runs", "id, feature, region, request_key, principal, trace_id, state, state_version, state_data, expires_at", "$2, 'tariff-review', 'west', $2, 'ana', 'trace', 'pending', 1, '{}', now()", "id", "version"},
		{"flow_guards", "row_table, row_id, run_id", "'tariffs', $2, $2", "row_table, row_id", "created_at"},
		{"consumer_stamps", "consumer, key, stamped_at", "'sync-parking-facilities', $2, now()", "consumer, key", "stamped_at"},
		{"push_attempts", "topic, message_id, failures, updated_at", "'parking.forecasts', $2, 1, now()", "topic, message_id", "failures"},
		{"ensure_intents", "region, feature, definition_hash, action, desired", "'west', $2, repeat('a', 64), 'pilot.ensured', '{}'", "region, feature, definition_hash", "created_at"},
	}
	noDelete := []string{"consumer_stamps"}
	rows, err := pool.Query(ctx, `SELECT DISTINCT relation.relname
		FROM pg_class AS relation
		JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
		JOIN pg_attribute AS attribute ON attribute.attrelid = relation.oid
		WHERE namespace.nspname = 'public' AND relation.relkind IN ('r', 'p')
		  AND attribute.attname = 'tenant' AND NOT attribute.attisdropped
		ORDER BY relation.relname`)
	if err != nil {
		test.Fatal(err)
	}
	tenantTables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		test.Fatal(err)
	}
	fixtureNames := make([]string, 0, len(fixtures))
	fixtureByName := make(map[string]struct {
		table, columns, values, key, counter string
	}, len(fixtures))
	for _, fixture := range fixtures {
		fixtureNames = append(fixtureNames, fixture.table)
		fixtureByName[fixture.table] = fixture
	}
	slices.Sort(fixtureNames)
	if !slices.Equal(tenantTables, fixtureNames) {
		test.Fatalf("tenant table fixtures = %v, catalog tables = %v", fixtureNames, tenantTables)
	}
	for _, city := range []string{"lisbon", "porto"} {
		err := inTenant(ctx, pool, city, func(transaction pgx.Tx) error {
			for _, fixture := range fixtures {
				statement := "INSERT INTO public." + fixture.table + " (tenant, " + fixture.columns + ") VALUES ($1, " + fixture.values + ")"
				if _, err := transaction.Exec(ctx, statement, city, city+"-row"); err != nil {
					return fmt.Errorf("seed %s: %w", fixture.table, err)
				}
			}
			return nil
		})
		if err != nil {
			test.Fatal(err)
		}
	}
	for _, tableName := range tenantTables {
		fixture := fixtureByName[tableName]
		test.Run(fixture.table, func(test *testing.T) {
			table := "public." + fixture.table
			insert := "INSERT INTO " + table + " (tenant, " + fixture.columns + ") VALUES ($1, " + fixture.values + ")"
			deleteStatement := "DELETE FROM " + table + " WHERE tenant = 'porto'"
			deleteDenied := slices.Contains(noDelete, fixture.table)
			statements := []string{"UPDATE " + table + " SET tenant = tenant WHERE tenant = 'porto'"}
			if deleteDenied {
				var canDelete bool
				err := pool.QueryRow(ctx, "SELECT has_table_privilege('service_contracts_app', $1::text, 'DELETE')", table).Scan(&canDelete)
				if err != nil || canDelete {
					test.Fatalf("application role DELETE privilege on %s = %t, %v", table, canDelete, err)
				}
			} else {
				statements = append(statements, deleteStatement)
			}
			for _, scope := range []struct {
				tenant string
				cities []string
			}{
				{"lisbon", []string{"lisbon"}},
				{platform.EveryTenant, []string{"lisbon", "porto"}},
			} {
				err := inTenant(ctx, pool, scope.tenant, func(transaction pgx.Tx) error {
					rows, err := transaction.Query(ctx, "SELECT tenant FROM "+table+" ORDER BY tenant")
					if err != nil {
						return err
					}
					cities, err := pgx.CollectRows(rows, pgx.RowTo[string])
					if err != nil || !slices.Equal(cities, scope.cities) {
						return errors.Join(fmt.Errorf("scope %q saw cities %v, want %v", scope.tenant, cities, scope.cities), err)
					}
					for _, statement := range statements {
						tag, err := transaction.Exec(ctx, statement)
						if err != nil || tag.RowsAffected() != 0 {
							return errors.Join(fmt.Errorf("%q under %q affected %d rows", statement, scope.tenant, tag.RowsAffected()), err)
						}
					}
					return nil
				})
				if err != nil {
					test.Fatal(err)
				}
				if deleteDenied {
					err := inTenant(ctx, pool, scope.tenant, func(transaction pgx.Tx) error {
						_, err := transaction.Exec(ctx, deleteStatement)
						return err
					})
					expectSQLState(test, err, "42501")
				}
			}
			increment := "1"
			if fixture.counter == "stamped_at" || fixture.counter == "created_at" {
				increment = "interval '1 second'"
			}
			for _, attempt := range []struct {
				name, scope, statement string
				arguments              []any
			}{
				{"empty-setting-insert", "", insert, []any{"", "reserved-row"}},
				{"regional-setting-insert", platform.EveryTenant, insert, []any{platform.EveryTenant, "reserved-row"}},
				{"cross-city-insert", "lisbon", insert, []any{"porto", "new-row"}},
				{"change-owner", "lisbon", "UPDATE " + table + " SET tenant = 'porto' WHERE tenant = 'lisbon'", nil},
				{"cross-city-upsert", "lisbon",
					insert + " ON CONFLICT (tenant, " + fixture.key + ") DO UPDATE SET " + fixture.counter + " = " + table + "." + fixture.counter + " + " + increment,
					[]any{"porto", "porto-row"}},
			} {
				test.Run(attempt.name, func(test *testing.T) {
					err := inTenant(ctx, pool, attempt.scope, func(transaction pgx.Tx) error {
						_, err := transaction.Exec(ctx, attempt.statement, attempt.arguments...)
						return err
					})
					expectSQLState(test, err, "42501")
				})
			}
		})
	}
}

// TestIsolationBlocksCrossCityForeignKey proves that a city needs its own parent row.
func TestIsolationBlocksCrossCityForeignKey(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	if err := inTenant(ctx, pool, "porto", insertDayTariff(ctx)); err != nil {
		test.Fatal(err)
	}
	insertBand := func(transaction pgx.Tx) error {
		_, err := transaction.Exec(ctx, `INSERT INTO public.rate_bands (id, tariff_id, starts_at, ends_at, hourly)
			VALUES ('first-hour', 'day-rate', '08:00', '09:00', 120)`)
		return err
	}
	expectSQLState(test, inTenant(ctx, pool, "lisbon", insertBand), "23503")
	if err := inTenant(ctx, pool, "porto", insertBand); err != nil {
		test.Fatalf("same-city foreign key: %v", err)
	}
}

// TestIsolationViewUsesInvoker proves that the underlying tenant policy applies through a view.
func TestIsolationViewUsesInvoker(test *testing.T) {
	pool := storetest.New(test,
		`CREATE VIEW public.active_tariffs WITH (security_invoker = true) AS
		 SELECT tenant, id FROM public.tariffs WHERE status = 'active'`,
		"GRANT SELECT ON public.active_tariffs TO service_contracts_app")
	ctx := test.Context()
	for _, city := range []string{"lisbon", "porto"} {
		if err := inTenant(ctx, pool, city, insertDayTariff(ctx)); err != nil {
			test.Fatal(err)
		}
	}
	err := inTenant(ctx, pool, "lisbon", func(transaction pgx.Tx) error {
		rows, err := transaction.Query(ctx, "SELECT tenant FROM public.active_tariffs WHERE id = 'day-rate'")
		if err != nil {
			return err
		}
		cities, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || !slices.Equal(cities, []string{"lisbon"}) {
			return errors.Join(fmt.Errorf("view returned cities %v", cities), err)
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
}

// TestIsolationCatalogRequiresInvokerViews audits every service view in the public schema.
func TestIsolationCatalogRequiresInvokerViews(test *testing.T) {
	pool := storetest.New(test,
		`CREATE VIEW public.active_tariffs WITH (security_invoker = true) AS SELECT tenant, id FROM public.tariffs`)
	rows, err := pool.Query(test.Context(), `
		SELECT relation.relname
		FROM pg_class AS relation
		JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
		WHERE namespace.nspname = 'public' AND relation.relkind = 'v'
		  AND NOT EXISTS (
		    SELECT FROM pg_depend
		    WHERE classid = 'pg_class'::regclass AND objid = relation.oid
		      AND refclassid = 'pg_extension'::regclass AND deptype = 'e'
		  )
		  AND NOT EXISTS (
		    SELECT FROM pg_options_to_table(relation.reloptions)
		    WHERE option_name = 'security_invoker' AND option_value::boolean
		  )
		ORDER BY relation.relname`)
	if err != nil {
		test.Fatal(err)
	}
	unsafe, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(unsafe) != 0 {
		test.Fatalf("views without security_invoker = true: %v, %v", unsafe, err)
	}
}

// TestIsolationCatalogRequiresForcedTenantPolicies audits every table in the service schema with a tenant column.
func TestIsolationCatalogRequiresForcedTenantPolicies(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	var applicationRole bool
	err := pool.QueryRow(ctx, `SELECT current_user = 'service_contracts_app' AND NOT EXISTS (
		SELECT FROM pg_roles WHERE rolname IN (current_user, session_user) AND (rolsuper OR rolbypassrls)
	)`).Scan(&applicationRole)
	if err != nil || !applicationRole {
		test.Fatalf("catalog audit requires application role: %t, %v", applicationRole, err)
	}
	rows, err := pool.Query(ctx, `
		SELECT relation.relname, relation.relrowsecurity AND relation.relforcerowsecurity AND (
		    SELECT count(*) = 4 AND count(*) FILTER (
		        WHERE polpermissive AND polroles = ARRAY[0::oid] AND CASE polname
		            WHEN 'tenant_scope' THEN polcmd = 'r' AND polqual IS NOT NULL AND polwithcheck IS NULL
		            WHEN 'tenant_insert' THEN polcmd = 'a' AND polqual IS NULL AND polwithcheck IS NOT NULL
		            WHEN 'tenant_update' THEN polcmd = 'w' AND polqual IS NOT NULL AND polwithcheck IS NOT NULL
		            WHEN 'tenant_delete' THEN polcmd = 'd' AND polqual IS NOT NULL AND polwithcheck IS NULL
		        END
		    ) = 4
		    FROM pg_policy WHERE polrelid = relation.oid
		)
		FROM pg_class AS relation
		JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
		JOIN pg_attribute AS attribute ON attribute.attrelid = relation.oid
		WHERE namespace.nspname = 'public' AND relation.relkind IN ('r', 'p')
		  AND attribute.attname = 'tenant' AND NOT attribute.attisdropped
		ORDER BY relation.relname`)
	if err != nil {
		test.Fatal(err)
	}
	defer rows.Close()
	tableCount := 0
	for rows.Next() {
		var table string
		var protected bool
		if err := rows.Scan(&table, &protected); err != nil {
			test.Fatal(err)
		}
		if !protected {
			test.Errorf("table %s has no forced tenant policy", table)
		}
		tableCount++
	}
	if err := rows.Err(); err != nil || tableCount == 0 {
		test.Fatalf("catalog audit found %d tenant tables: %v", tableCount, err)
	}
}

// TestIsolationRejectsReservedWriteTenants proves that empty and regional scopes cannot write parking rows.
func TestIsolationRejectsReservedWriteTenants(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	for _, tenant := range []string{"", platform.EveryTenant} {
		err := database.Transaction(ctx, platform.TxOptions{Tenant: tenant}, func(transaction platform.Tx) error {
			_, err := tables.Tariffs.Put(ctx, transaction, tables.Tariff{
				ID: "day-rate", Name: "Day tariff", Status: "active",
				UpdatedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
			}, platform.Absent)
			return err
		})
		if !errors.Is(err, platform.ErrRejected) {
			test.Errorf("write with reserved tenant %q returned %v", tenant, err)
		}
	}
}

// TestIsolationStartupRequiresUnprivilegedRole exercises the adapter's role check through service startup.
func TestIsolationStartupRequiresUnprivilegedRole(test *testing.T) {
	connectionString := os.Getenv("STORETEST_DATABASE_URL")
	if connectionString == "" {
		test.Skip("superuser check requires STORETEST_DATABASE_URL")
	}
	admin, err := pgxpool.New(test.Context(), connectionString)
	if err != nil {
		test.Fatal("cannot create the fixture's administrative pool")
	}
	test.Cleanup(admin.Close)
	for _, role := range []struct {
		name string
		pool *pgxpool.Pool
		want error
	}{
		{"superuser", admin, platform.ErrUnavailable},
		{"application", storetest.New(test), nil},
	} {
		test.Run(role.name, func(test *testing.T) {
			service, err := factory.Build(platform.Dependencies{Store: postgres.New(role.pool)})
			if err != nil {
				test.Fatal(err)
			}
			err = service.Start(test.Context())
			if !errors.Is(err, role.want) || (role.want != nil && !strings.Contains(err.Error(), "must obey row-level security")) {
				test.Errorf("startup error = %v, want %v", err, role.want)
			}
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
		})
	}
}

// TestIsolationContractCannotChangeTenant checks the concrete transaction behind the contract's interface.
func TestIsolationContractCannotChangeTenant(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	if err := inTenant(ctx, pool, "porto", insertDayTariff(ctx)); err != nil {
		test.Fatal(err)
	}
	run(test, postgres.New(pool), "lisbon", func(transaction platform.Tx) error {
		for _, method := range []string{"Exec", "Query", "QueryRow", "Copy", "SetTenant", "SetConfig", "Conn"} {
			if _, exposed := reflect.TypeOf(transaction).MethodByName(method); exposed {
				return fmt.Errorf("contract transaction exposes %s", method)
			}
		}
		if _, err := tables.Tariffs.Get(ctx, transaction, "day-rate"); !errors.Is(err, platform.ErrNotFound) {
			return errors.Join(errors.New("contract could see another city's tariff"), err)
		}
		return nil
	})
}

// TestIsolationAdvisoryLocksSeparateCitiesAndRegions checks real lock contention across sessions.
func TestIsolationAdvisoryLocksSeparateCitiesAndRegions(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	work := func(transaction platform.Tx) error { return transaction.Lock("tariffs", "day-rate") }
	err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		if err := work(transaction); err != nil {
			return err
		}
		if err := database.Transaction(ctx, platform.TxOptions{Tenant: "porto"}, work); err != nil {
			return fmt.Errorf("Porto lock while Lisbon holds the same key: %w", err)
		}
		noWork := func(context.Context) error { return nil }
		acquired, err := database.WithRegionalLock(ctx, "lisbon", "day-rate", func(context.Context) error {
			acquired, err := database.WithRegionalLock(ctx, "lisbon", "day-rate", func(context.Context) error {
				return errors.New("competing regional lock ran its work")
			}, noWork)
			if err != nil || acquired {
				return errors.Join(fmt.Errorf("competing regional lock acquired = %t", acquired), err)
			}
			acquired, err = database.WithRegionalLock(ctx, "porto", "day-rate", noWork, noWork)
			if err != nil || !acquired {
				return errors.Join(fmt.Errorf("other region's lock acquired = %t", acquired), err)
			}
			return nil
		}, noWork)
		if err != nil || !acquired {
			return errors.Join(fmt.Errorf("regional lock acquired alongside tenant lock = %t", acquired), err)
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
}

func insertDayTariff(ctx context.Context) func(pgx.Tx) error {
	return func(transaction pgx.Tx) error {
		_, err := transaction.Exec(ctx, `INSERT INTO public.tariffs (id, name, status, updated_at)
			VALUES ('day-rate', 'Day tariff', 'active', now())`)
		return err
	}
}
