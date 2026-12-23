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
)

const (
	lockTestDeadline = 10 * time.Second
	lockTestRegion   = "eu-central"
	lockTestFeature  = "import-occupancy-file"
)

func noRegionalWork(context.Context) error { return nil }

func TestRegionalLockRefusesSecondAcquisitionOnSameBackend(test *testing.T) {
	pool := storetest.New(test)
	connection, err := pool.Acquire(test.Context())
	if err != nil {
		test.Fatal(err)
	}
	defer connection.Release()
	backend := connection.Conn()
	for index, want := range []bool{true, false} {
		var pid int
		var acquired bool
		if err := backend.QueryRow(test.Context(), postgres.AcquireRegionalLockForTest, lockTestRegion, lockTestFeature).Scan(&pid, &acquired); err != nil {
			test.Fatal(err)
		}
		if acquired != want {
			test.Fatalf("acquisition %d = %t, want %t", index+1, acquired, want)
		}
	}
	var unlocked bool
	if err := backend.QueryRow(test.Context(), "SELECT pg_advisory_unlock(hashtext($1), hashtext($2))", lockTestRegion, lockTestFeature).Scan(&unlocked); err != nil || !unlocked {
		test.Fatalf("unlock = %t, %v", unlocked, err)
	}
}

func TestRegionalLockSessionLimitsExpireIdleHolder(test *testing.T) {
	const (
		idle            = time.Second
		idleTransaction = 2 * time.Second
		heartbeat       = 100 * time.Millisecond
		poll            = 20 * time.Millisecond
	)
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	database := postgres.New(pool, postgres.WithRegionalLockLimits(idle, idleTransaction, heartbeat))
	ctx, cancel := context.WithTimeout(test.Context(), lockTestDeadline)
	defer cancel()
	acquired, err := database.WithRegionalLock(ctx, lockTestRegion, lockTestFeature, noRegionalWork, func(commit context.Context) error {
		pinned := postgres.PinnedConnectionForTest(commit, database)
		var sessionLimit, transactionLimit string
		if err := pinned.QueryRow(commit, "SHOW idle_session_timeout").Scan(&sessionLimit); err != nil {
			return err
		}
		if err := pinned.QueryRow(commit, "SHOW idle_in_transaction_session_timeout").Scan(&transactionLimit); err != nil {
			return err
		}
		if sessionLimit != idle.String() || transactionLimit != idleTransaction.String() {
			return fmt.Errorf("session limits = %s, %s; want %s, %s", sessionLimit, transactionLimit, idle, idleTransaction)
		}
		var pid int
		if err := pinned.QueryRow(commit, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return err
		}
		ticker := time.NewTicker(poll)
		defer ticker.Stop()
		for {
			var exists bool
			if err := admin.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid = $1)", pid).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				acquired, err := database.WithRegionalLock(ctx, lockTestRegion, lockTestFeature, noRegionalWork, noRegionalWork)
				if err != nil || !acquired {
					return fmt.Errorf("regional lock after PostgreSQL ended the idle session: acquired = %t, %w", acquired, err)
				}
				return nil
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	if err != nil || !acquired {
		test.Fatalf("regional session timeout: acquired = %t, %v", acquired, err)
	}
}

func TestRegionalLockTransactionRequiresItsOwnBackendToHoldLock(test *testing.T) {
	pool := storetest.New(test)
	database := postgres.New(pool)
	ctx, cancel := context.WithTimeout(test.Context(), lockTestDeadline)
	defer cancel()
	handled := false
	acquired, err := database.WithRegionalLock(ctx, lockTestRegion, lockTestFeature, noRegionalWork, func(commit context.Context) error {
		pinned := postgres.PinnedConnectionForTest(commit, database)
		var unlocked bool
		if err := pinned.QueryRow(commit, "SELECT pg_advisory_unlock(hashtext($1), hashtext($2))", lockTestRegion, lockTestFeature).Scan(&unlocked); err != nil {
			return err
		}
		if !unlocked {
			return errors.New("pinned backend did not hold the lock before the transaction")
		}
		peerAcquired, err := database.WithRegionalLock(ctx, lockTestRegion, lockTestFeature, noRegionalWork, func(context.Context) error {
			return database.Transaction(commit, platform.TxOptions{Tenant: "lisbon"}, func(platform.Tx) error {
				handled = true
				return nil
			})
		})
		if !peerAcquired {
			return fmt.Errorf("peer failed to acquire released lock: %w", err)
		}
		return err
	})
	if !acquired || !errors.Is(err, platform.ErrRegionalLockLost) || handled {
		test.Fatalf("transaction without regional lock on its backend: acquired = %t, ran Handle = %t, %v", acquired, handled, err)
	}
}
