package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestATenantCannotReachTheRowsOfAnother(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	var unprivileged, protected bool
	roleError := pool.QueryRow(ctx, `
		SELECT current_user = 'service_contracts_app'
		    AND NOT EXISTS (SELECT FROM pg_roles WHERE rolname IN (current_user, session_user)
		                    AND (rolsuper OR rolbypassrls)),
		    count(*) = 2 AND bool_and(relrowsecurity AND relforcerowsecurity
		                             AND pg_get_userbyid(relowner) = 'service_contracts_owner')
		FROM pg_class WHERE oid IN ('public.documents'::regclass, 'public.outbox_messages'::regclass)`).Scan(&unprivileged, &protected)
	if roleError != nil || !unprivileged || !protected {
		test.Fatalf("application role and forced policies required: %t, %t, %v", unprivileged, protected, roleError)
	}

	store := postgres.New(pool)
	if pending, err := store.Pending(ctx); err != nil || len(pending) != 0 {
		test.Fatalf("application role pending migrations = %v, %v", pending, err)
	}
	run(test, store, "porto", func(transaction platform.Tx) error {
		_, err := transaction.Put("orders", "same-key", "porto", platform.Absent)
		return err
	})
	tenantError := inTenant(ctx, pool, "lisbon", func(transaction pgx.Tx) error {
		var count int
		if err := transaction.QueryRow(ctx, "SELECT count(*) FROM public.documents WHERE tenant = 'porto'").Scan(&count); err != nil {
			return err
		}
		updated, err := transaction.Exec(ctx, "UPDATE public.documents SET doc = 'null' WHERE tenant = 'porto'")
		if err != nil {
			return err
		}
		if count != 0 || updated.RowsAffected() != 0 {
			return fmt.Errorf("Lisbon read %d and updated %d Porto rows", count, updated.RowsAffected())
		}
		_, err = transaction.Exec(ctx, "INSERT INTO public.documents (tenant, name, key, doc) VALUES ('porto', 'orders', 'new', 'null')")
		return err
	})
	expectSQLState(test, tenantError, "42501")
	run(test, store, "porto", func(transaction platform.Tx) error {
		var value string
		if _, err := transaction.Get("orders", "same-key", &value); err != nil || value != "porto" {
			return errors.Join(fmt.Errorf("Porto document = %q", value), err)
		}
		return nil
	})
}

func TestTransactionRollsBackEveryWrite(test *testing.T) {
	pool := storetest.New(test)
	store := postgres.New(pool)
	ctx := test.Context()
	options := platform.TxOptions{Tenant: "lisbon"}
	callbackError := errors.New("ledger rejected the write")
	for _, failure := range []error{callbackError, platform.ErrConflict} {
		err := store.Transaction(ctx, options, func(transaction platform.Tx) error {
			if _, err := transaction.Put("orders", "o1", 5, platform.Absent); err != nil {
				return err
			}
			message := platform.Message{ID: "m1", Body: json.RawMessage(`{"total":5}`)}
			if err := transaction.Publish("orders.placed", message); err != nil {
				return err
			}
			if errors.Is(failure, callbackError) {
				return callbackError
			}
			return transaction.Publish("orders.placed", message)
		})
		if !errors.Is(err, failure) {
			test.Fatalf("transaction error = %v, want %v", err, failure)
		}
	}
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		var total int
		if _, err := transaction.Get("orders", "o1", &total); !errors.Is(err, platform.ErrNotFound) {
			return errors.Join(errors.New("rolled-back document was expected to be missing"), err)
		}
		return nil
	})
	if err := inTenant(ctx, pool, "lisbon", func(transaction pgx.Tx) error {
		var count int
		if err := transaction.QueryRow(ctx, "SELECT count(*) FROM public.outbox_messages").Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return fmt.Errorf("found %d rolled-back messages", count)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
}

func TestOptimisticConflict(test *testing.T) {
	store := postgres.New(storetest.New(test))
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		_, err := transaction.Put("orders", "o1", "Berlin", platform.Absent)
		return err
	})
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		for _, expected := range []int64{platform.Absent, 7} {
			if _, err := transaction.Put("orders", "o1", "Lisbon", expected); !errors.Is(err, platform.ErrConflict) {
				return errors.Join(fmt.Errorf("expected a conflict for version %d", expected), err)
			}
		}
		var city string
		if version, err := transaction.Get("orders", "o1", &city); err != nil || version != 1 || city != "Berlin" {
			return errors.Join(fmt.Errorf("document = %q at version %d", city, version), err)
		}
		return nil
	})
}

func TestLocksSerialise(test *testing.T) {
	store := postgres.New(storetest.New(test))
	options := platform.TxOptions{Tenant: "lisbon"}
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		_, err := transaction.Put("seats", "e1", 50, platform.Absent)
		return err
	})
	var group sync.WaitGroup
	failures := make(chan error, 200)
	for range cap(failures) {
		group.Go(func() {
			err := store.Transaction(test.Context(), options, func(transaction platform.Tx) error {
				if err := transaction.Lock("seats", "e1"); err != nil {
					return err
				}
				var seats int
				version, err := transaction.Get("seats", "e1", &seats)
				if err != nil || seats == 0 {
					return err
				}
				_, err = transaction.Put("seats", "e1", seats-1, version)
				return err
			})
			if err != nil {
				failures <- err
			}
		})
	}
	group.Wait()
	close(failures)
	for err := range failures {
		test.Error(err)
	}
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		var seats int
		version, err := transaction.Get("seats", "e1", &seats)
		if err != nil || version != 51 || seats != 0 {
			return errors.Join(fmt.Errorf("seats = %d at version %d", seats, version), err)
		}
		return nil
	})
}

func TestScopedTransactionsIsolateTenants(test *testing.T) {
	pool := storetest.New(test)
	store := postgres.New(pool)
	ctx := test.Context()
	for _, tenant := range []string{"lisbon", "porto"} {
		run(test, store, tenant, func(transaction platform.Tx) error {
			if _, err := transaction.Put("orders", "same-key", tenant, platform.Absent); err != nil {
				return err
			}
			return transaction.Publish("orders.placed", platform.Message{ID: "same-message", Body: json.RawMessage(`{"total":5}`), Tenant: "unused"})
		})
		run(test, store, tenant, func(transaction platform.Tx) error {
			var value string
			if _, err := transaction.Get("orders", "same-key", &value); err != nil || value != tenant {
				return errors.Join(fmt.Errorf("%s sees %q", tenant, value), err)
			}
			return nil
		})
	}
	if err := inTenant(ctx, pool, platform.EveryTenant, func(transaction pgx.Tx) error {
		rows, err := transaction.Query(ctx, `SELECT tenant FROM public.outbox_messages
			WHERE id = 'same-message' AND topic = 'orders.placed' AND body = '{"total":5}' ORDER BY tenant`)
		if err != nil {
			return err
		}
		tenants, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || !slices.Equal(tenants, []string{"lisbon", "porto"}) {
			return errors.Join(fmt.Errorf("outbox tenants = %v", tenants), err)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	var tenants []string
	run(test, store, platform.EveryTenant, func(transaction platform.Tx) error {
		return transaction.Scan("orders", "same-key", func(_ string, body json.RawMessage) bool {
			var tenant string
			if err := json.Unmarshal(body, &tenant); err != nil {
				test.Error(err)
				return false
			}
			tenants = append(tenants, tenant)
			return true
		})
	})
	if !slices.Equal(tenants, []string{"lisbon", "porto"}) {
		test.Fatalf("regional scan saw %v", tenants)
	}
}

func TestDocumentVersionsScanAndDelete(test *testing.T) {
	store := postgres.New(storetest.New(test))
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		for _, key := range []string{"plain", "%_b", "%_a"} {
			if version, err := transaction.Put("orders", key, key, platform.Any); err != nil || version != 1 {
				return errors.Join(fmt.Errorf("insert %q returned version %d", key, version), err)
			}
		}
		if version, err := transaction.Put("orders", "%_a", "new", 1); err != nil || version != 2 {
			return errors.Join(fmt.Errorf("update returned version %d", version), err)
		}
		if version, err := transaction.Put("orders", "%_a", "newer", platform.Any); err != nil || version != 3 {
			return errors.Join(fmt.Errorf("upsert returned version %d", version), err)
		}
		var scanned []string
		if err := transaction.Scan("orders", "%_", func(key string, _ json.RawMessage) bool {
			scanned = append(scanned, key)
			var value string
			if _, err := transaction.Get("orders", key, &value); err != nil || value != "newer" {
				test.Errorf("scan callback read %q, %v", value, err)
			}
			return false
		}); err != nil || !slices.Equal(scanned, []string{"%_a"}) {
			return errors.Join(fmt.Errorf("scan saw %v", scanned), err)
		}
		if err := transaction.Delete("orders", "%_a"); err != nil {
			return err
		}
		var value string
		if _, err := transaction.Get("orders", "%_a", &value); !errors.Is(err, platform.ErrNotFound) {
			return errors.Join(errors.New("deleted document was expected to be missing"), err)
		}
		return transaction.Delete("orders", "%_a")
	})
}

func TestReadOnlyTransactionsRefuseWrites(test *testing.T) {
	store := postgres.New(storetest.New(test))
	for _, options := range []platform.TxOptions{
		{Tenant: "lisbon", ReadOnly: true},
		{Tenant: platform.EveryTenant},
	} {
		err := store.Transaction(test.Context(), options, func(transaction platform.Tx) error {
			_, err := transaction.Put("orders", "o1", true, platform.Absent)
			return err
		})
		expectSQLState(test, err, "25006")
	}
}

func TestTransactionOptionsAndSessionMode(test *testing.T) {
	pool := storetest.New(test)
	store := postgres.New(pool)
	ctx := test.Context()
	if err := store.CheckSessionMode(ctx); err != nil {
		test.Fatal(err)
	}
	run(test, store, "lisbon", func(transaction platform.Tx) error {
		_, err := transaction.Put("orders", "o1", 0, platform.Absent)
		return err
	})
	for _, isolation := range []platform.Isolation{"", platform.ReadCommitted, platform.RepeatableRead, platform.Serializable} {
		err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon", Isolation: isolation, ReadOnly: true}, func(transaction platform.Tx) error {
			var before, after int
			if _, err := transaction.Get("orders", "o1", &before); err != nil {
				return err
			}
			err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(writer platform.Tx) error {
				_, err := writer.Put("orders", "o1", before+1, platform.Any)
				return err
			})
			if err != nil {
				return err
			}
			if _, err := transaction.Get("orders", "o1", &after); err != nil {
				return err
			}
			want := before
			if isolation == "" || isolation == platform.ReadCommitted {
				want++
			}
			if after != want {
				return fmt.Errorf("isolation %q read %d after the update, want %d", isolation, after, want)
			}
			return nil
		})
		if err != nil {
			test.Fatal(err)
		}
	}
	var tenantCleared bool
	if err := pool.QueryRow(ctx, "SELECT NULLIF(current_setting('app.tenant', true), '') IS NULL").Scan(&tenantCleared); err != nil || !tenantCleared {
		test.Fatalf("tenant setting leaked across transactions: cleared=%t, err=%v", tenantCleared, err)
	}
}

func run(test *testing.T, store *postgres.Store, tenant string, work func(platform.Tx) error) {
	test.Helper()
	if err := store.Transaction(test.Context(), platform.TxOptions{Tenant: tenant}, work); err != nil {
		test.Fatal(err)
	}
}

func inTenant(ctx context.Context, pool *pgxpool.Pool, tenant string, work func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", tenant); err != nil {
			return err
		}
		return work(transaction)
	})
}

func expectSQLState(test *testing.T, err error, code string) {
	test.Helper()
	var databaseError *pgconn.PgError
	if !errors.As(err, &databaseError) || databaseError.Code != code {
		test.Fatalf("want SQLSTATE %s, got %v", code, err)
	}
}
