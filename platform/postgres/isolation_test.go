package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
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
		SELECT relation.relname, relation.relrowsecurity AND relation.relforcerowsecurity AND EXISTS (
		    SELECT FROM pg_policy
		    WHERE polrelid = relation.oid AND polname = 'tenant_scope' AND polcmd = '*'
		      AND polqual IS NOT NULL AND polwithcheck IS NOT NULL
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
		acquired, err := database.WithRegionalLock(ctx, "lisbon", "day-rate", func() error {
			acquired, err := database.WithRegionalLock(ctx, "lisbon", "day-rate", func() error {
				return errors.New("competing regional lock ran its work")
			})
			if err != nil || acquired {
				return errors.Join(fmt.Errorf("competing regional lock acquired = %t", acquired), err)
			}
			acquired, err = database.WithRegionalLock(ctx, "porto", "day-rate", func() error { return nil })
			if err != nil || !acquired {
				return errors.Join(fmt.Errorf("other region's lock acquired = %t", acquired), err)
			}
			return nil
		})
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
