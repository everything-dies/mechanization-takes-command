package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConnectionReuseClearsTenantSetting(test *testing.T) {
	ctx := test.Context()
	base := storetest.New(test)
	admin := storetest.Admin(test, base)
	config := base.Config().Copy()
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(pool.Close)

	store := postgres.New(pool)
	run(test, store, "lisbon", func(tx platform.Tx) error {
		_, err := tx.Put("tariffs", "day-rate", "lisbon-only", platform.Absent)
		return err
	})

	test.Run("work returns error", func(test *testing.T) {
		pidBefore := backendPID(test, ctx, pool)
		wantErr := errors.New("rejected tariff update")
		err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
			if _, err := tx.Put("tariffs", "transient", "lisbon", platform.Absent); err != nil {
				return err
			}
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			test.Fatalf("transaction error = %v, want %v", err, wantErr)
		}
		verifyConnectionReuse(test, ctx, pool, store, pidBefore, true)
	})

	test.Run("statement fails in PostgreSQL", func(test *testing.T) {
		pidBefore := backendPID(test, ctx, pool)
		err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
			if _, err := tx.Put("tariffs", "transient", "lisbon", platform.Absent); err != nil {
				return err
			}
			_, err := tables.RateBands.Put(ctx, tx, tables.RateBand{
				ID:       "first-hour",
				TariffID: "missing-tariff",
				StartsAt: pgtype.Time{Microseconds: 8 * 3600 * 1e6, Valid: true},
				EndsAt:   pgtype.Time{Microseconds: 9 * 3600 * 1e6, Valid: true},
				Hourly:   120,
			}, platform.Absent)
			return err
		})
		expectSQLState(test, err, "23503")
		verifyConnectionReuse(test, ctx, pool, store, pidBefore, true)
	})

	test.Run("cancel between statements", func(test *testing.T) {
		pidBefore := backendPID(test, ctx, pool)
		txCtx, txCancel := context.WithCancel(ctx)
		defer txCancel()
		err := store.Transaction(txCtx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
			var value string
			if _, err := tx.Get("tariffs", "day-rate", &value); err != nil {
				return err
			}
			txCancel()
			_, err := tx.Get("tariffs", "day-rate", &value)
			return err
		})
		if !errors.Is(err, context.Canceled) {
			test.Fatalf("cancelled transaction error = %v, want context.Canceled", err)
		}
		verifyConnectionReuse(test, ctx, pool, store, pidBefore, false)
	})

	test.Run("cancel while statement runs", func(test *testing.T) {
		waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		pidBefore := backendPID(test, waitCtx, pool)

		lockerTx, err := admin.Begin(waitCtx)
		if err != nil {
			test.Fatal(err)
		}
		defer func() {
			_ = lockerTx.Rollback(context.WithoutCancel(waitCtx))
		}()
		var lockedVersion int64
		if err := lockerTx.QueryRow(waitCtx,
			"SELECT version FROM public.documents WHERE tenant = 'lisbon' AND name = 'tariffs' AND key = 'day-rate' FOR UPDATE",
		).Scan(&lockedVersion); err != nil {
			test.Fatal(err)
		}

		txCtx, txCancel := context.WithCancel(waitCtx)
		defer txCancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- store.Transaction(txCtx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
				_, err := tx.Put("tariffs", "day-rate", "contended", platform.Any)
				return err
			})
		}()

		waitForLockWait(test, waitCtx, admin, pidBefore)
		txCancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				test.Fatalf("cancelled active statement error = %v, want context.Canceled", err)
			}
		case <-waitCtx.Done():
			test.Fatal(waitCtx.Err())
		}
		if err := lockerTx.Rollback(waitCtx); err != nil {
			test.Fatal(err)
		}
		verifyConnectionReuse(test, waitCtx, pool, store, pidBefore, false)
	})

	test.Run("work panics", func(test *testing.T) {
		pidBefore := backendPID(test, ctx, pool)
		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
				if _, err := tx.Put("tariffs", "transient", "lisbon", platform.Absent); err != nil {
					return err
				}
				panic("simulated transaction panic")
			})
		}()
		if recovered == nil {
			test.Fatal("expected panic to be recovered")
		}
		verifyConnectionReuse(test, ctx, pool, store, pidBefore, false)
	})
}

func backendPID(test *testing.T, ctx context.Context, pool *pgxpool.Pool) int {
	test.Helper()
	var pid int
	if err := pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		test.Fatal(err)
	}
	return pid
}

func waitForLockWait(test *testing.T, ctx context.Context, admin *pgxpool.Pool, pid int) {
	test.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		err := admin.QueryRow(ctx, `
			SELECT EXISTS(
				SELECT FROM pg_stat_activity
				WHERE pid = $1 AND wait_event_type = 'Lock'
			)`, pid).Scan(&waiting)
		if err != nil {
			test.Fatal(err)
		}
		if waiting {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			test.Fatal(ctx.Err())
		}
	}
}

func verifyConnectionReuse(test *testing.T, ctx context.Context, pool *pgxpool.Pool, store *postgres.Store, pidBefore int, requireSamePID bool) {
	test.Helper()
	var setting pgtype.Text
	if err := pool.QueryRow(ctx, "SELECT current_setting('app.tenant', true)").Scan(&setting); err != nil {
		test.Fatal(err)
	}
	if setting.Valid && setting.String != "" {
		test.Fatalf("app.tenant outside transaction = %q, want null or empty", setting.String)
	}

	var count int
	err := pool.QueryRow(ctx, "SELECT count(*) FROM public.documents WHERE name = 'tariffs' AND key = 'day-rate'").Scan(&count)
	if err != nil {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			test.Fatalf("outside-transaction read failed unexpectedly: %v", err)
		}
		test.Logf("outside-transaction read returned RLS error: %v", err)
	} else {
		if count != 0 {
			test.Fatalf("outside-transaction read saw %d lisbon rows", count)
		}
		test.Logf("outside-transaction read returned 0 rows")
	}

	run(test, store, "porto", func(tx platform.Tx) error {
		var value string
		if _, err := tx.Get("tariffs", "day-rate", &value); !errors.Is(err, platform.ErrNotFound) {
			return errors.Join(fmt.Errorf("porto saw lisbon row %q", value), err)
		}
		return nil
	})

	pidAfter := backendPID(test, ctx, pool)
	if requireSamePID && pidAfter != pidBefore {
		test.Fatalf("backend pid changed from %d to %d; expected same connection", pidBefore, pidAfter)
	}
	test.Logf("backend pid before=%d after=%d same=%t", pidBefore, pidAfter, pidAfter == pidBefore)
}
