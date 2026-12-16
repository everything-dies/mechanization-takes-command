package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
)

func TestMain(tests *testing.M) { Run(tests) }

func TestQueueMigrationsAndReadiness(test *testing.T) {
	server, startError := startServer()
	if startError != nil {
		test.Fatal(startError)
	}
	admin := open(test, server.clone(test, "template0"))
	ctx := test.Context()
	store := postgres.New(admin)
	if pending, err := store.Pending(ctx); err != nil || len(pending) < 3 || pending[0] != "00001_base.sql" || !strings.HasPrefix(pending[2], "river/") {
		test.Fatalf("fresh database pending migrations = %v, %v", pending, err)
	}
	var trackerExists bool
	if err := admin.QueryRow(ctx, "SELECT to_regclass('public.goose_db_version') IS NOT NULL").Scan(&trackerExists); err != nil || trackerExists {
		test.Fatalf("readiness created migration tracking: exists=%t, err=%v", trackerExists, err)
	}
	for range 2 {
		if err := postgres.Migrate(ctx, admin); err != nil {
			test.Fatal(err)
		}
		if pending, err := store.Pending(ctx); err != nil || len(pending) != 0 {
			test.Fatalf("migrated database pending migrations = %v, %v", pending, err)
		}
	}
	var version string
	if err := admin.QueryRow(ctx, "SELECT public.postgis_lib_version()").Scan(&version); err != nil || !strings.HasPrefix(version, "3.5.") {
		test.Fatalf("PostGIS version = %q, %v", version, err)
	}

	var newestRiverVersion int
	if err := admin.QueryRow(ctx, "DELETE FROM public.river_migration WHERE version = (SELECT max(version) FROM public.river_migration) RETURNING version").Scan(&newestRiverVersion); err != nil {
		test.Fatal(err)
	}
	pending, err := store.Pending(ctx)
	if err != nil || len(pending) != 1 || !strings.HasPrefix(pending[0], fmt.Sprintf("river/%03d_", newestRiverVersion)) {
		test.Fatalf("removed River migration, pending = %v, %v", pending, err)
	}
	if _, err := admin.Exec(ctx, "DELETE FROM public.goose_db_version WHERE version_id = 2"); err != nil {
		test.Fatal(err)
	}
	if both, err := store.Pending(ctx); err != nil || !slices.Equal(both, append([]string{"00002_outbox_messages.sql"}, pending...)) {
		test.Fatalf("removed both migrations, pending = %v, %v", both, err)
	}
}

func TestFiftyParallelDatabases(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	if _, err := server.guard.Exec(ctx, "SELECT pg_advisory_unlock_shared("+fixtureLock+")"); err != nil {
		test.Fatal(err)
	}
	if _, err := server.guard.Exec(ctx, "SELECT pg_advisory_lock("+fixtureLock+")"); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := server.guard.Exec(ctx, "SELECT pg_advisory_lock_shared("+fixtureLock+")"); err != nil {
			test.Error(err)
		}
		if _, err := server.guard.Exec(ctx, "SELECT pg_advisory_unlock("+fixtureLock+")"); err != nil {
			test.Error(err)
		}
	})
	const databases = 50
	started := server.cloneTime.Load()
	test.Run("clones", func(test *testing.T) {
		for index := range databases {
			test.Run(strconv.Itoa(index), func(test *testing.T) {
				test.Parallel()
				pool := New(test)
				store := postgres.New(pool)
				if err := store.Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
					var value bool
					if _, err := transaction.Get("fixture", "same-key", &value); !errors.Is(err, platform.ErrNotFound) {
						return errors.Join(errors.New("expected an empty database"), err)
					}
					_, err := transaction.Put("fixture", "same-key", true, platform.Absent)
					return err
				}); err != nil {
					test.Fatal(err)
				}
			})
		}
	})
	mean := time.Duration((server.cloneTime.Load() - started) / databases)
	test.Logf("mean database creation time across %d clones: %s", databases, mean)
	if mean > 500*time.Millisecond {
		test.Fatalf("mean database creation took %s, limit 500 ms", mean)
	}
}
