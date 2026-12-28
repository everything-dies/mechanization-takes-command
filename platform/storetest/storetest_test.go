package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(tests *testing.M) { Run(tests, migrations.Files) }

func TestQueueMigrationsAndReadiness(test *testing.T) {
	server, startError := startServer()
	if startError != nil {
		test.Fatal(startError)
	}
	admin := open(test, server.clone(test, "template0"))
	ctx := test.Context()
	store := postgres.New(admin, postgres.WithMigrations(migrations.Files))
	if pending, err := store.Pending(ctx); err != nil || len(pending) < 3 || pending[0] != "00001_base.sql" || !strings.HasPrefix(pending[2], "river/") {
		test.Fatalf("fresh database pending migrations = %v, %v", pending, err)
	}
	var trackerExists bool
	if err := admin.QueryRow(ctx, "SELECT to_regclass('public.goose_db_version') IS NOT NULL").Scan(&trackerExists); err != nil || trackerExists {
		test.Fatalf("readiness created migration tracking: exists=%t, err=%v", trackerExists, err)
	}
	for range 2 {
		if err := postgres.Migrate(ctx, admin, migrations.Files); err != nil {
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

func TestInterruptedMigrationResumesBothLists(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	admin := open(test, server.clone(test, "template0"))
	ctx := test.Context()
	// Both lists start at version 1. The first consumer migration must never replay.
	files := fstest.MapFS{
		"00001_notes.sql": {Data: []byte("-- +goose Up\nCREATE TABLE notes (city text REFERENCES public.tenants(id));\n")},
		"00002_seed.sql":  {Data: []byte("-- +goose Up\nINSERT INTO notes VALUES ('porto');\n")},
	}
	store := postgres.New(admin, postgres.WithMigrations(files))
	var violation *pgconn.PgError
	if err = postgres.Migrate(ctx, admin, files); !errors.As(err, &violation) || violation.Code != "23503" {
		test.Fatalf("interrupted upgrade = %v", err)
	}
	if pending, pendingError := store.Pending(ctx); pendingError != nil || !slices.Equal(pending, []string{"00002_seed.sql"}) {
		test.Fatalf("pending after failure = %v, %v", pending, pendingError)
	}
	if _, err = admin.Exec(ctx, "INSERT INTO public.tenants (id,region,name) VALUES ('porto','west','Porto')"); err != nil {
		test.Fatal(err)
	}
	if err = postgres.Migrate(ctx, admin, files); err != nil {
		test.Fatal(err)
	}
	if pending, pendingError := store.Pending(ctx); pendingError != nil || len(pending) != 0 {
		test.Fatalf("pending after resume = %v, %v", pending, pendingError)
	}
	var complete bool
	if err = admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM notes WHERE city='porto')=1 AND
		(SELECT count(*) FROM public.goose_db_version WHERE version_id=2)=1 AND
		(SELECT count(*) FROM public.goose_consumer_version WHERE version_id=2)=1`).Scan(&complete); err != nil || !complete {
		test.Fatalf("completed lists = %t, %v", complete, err)
	}
}

func TestMigrateSplitsExistingHistory(test *testing.T) {
	pool := New(test)
	admin := Admin(test, pool)
	ctx := test.Context()
	if _, err := admin.Exec(ctx, `INSERT INTO public.goose_db_version(version_id,is_applied,tstamp)
		SELECT version_id,is_applied,tstamp FROM public.goose_consumer_version WHERE version_id>0;
		DROP TABLE public.goose_consumer_version`); err != nil {
		test.Fatal(err)
	}
	if err := postgres.Migrate(ctx, admin, migrations.Files); err != nil {
		test.Fatal(err)
	}
	store := postgres.New(pool, postgres.WithMigrations(migrations.Files))
	if pending, err := store.Pending(ctx); err != nil || len(pending) != 0 {
		test.Fatalf("pending after split = %v, %v", pending, err)
	}
	var overlap int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.goose_db_version JOIN public.goose_consumer_version USING(version_id) WHERE version_id>0`).Scan(&overlap); err != nil || overlap != 0 {
		test.Fatalf("overlapping history = %d, %v", overlap, err)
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

func TestStartHoldsRunLock(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	if !runLockHeld(test, test.Context(), server.admin, server.run) {
		test.Fatal("a started run does not hold its lock, so another run can remove its databases")
	}
}

func TestSweepDeadRun(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	db, login := createLeftoverRun(test, server, randomSuffix())
	sweepUntilRemoved(test, server, db, login)
}

func TestSweepLiveRun(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	run := randomSuffix()
	holder := connectSession(test, server.admin.Config().ConnConfig)
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_lock("+runLock+")", run); err != nil {
		test.Fatal(err)
	}
	db, login := createLeftoverRun(test, server, run)
	if err := server.sweep(ctx); err != nil {
		test.Fatal(err)
	}
	if !databaseExists(test, server.admin, db) || !roleExists(test, server.admin, login) {
		test.Fatalf("live run removed by sweep: dbExists=%t, roleExists=%t",
			databaseExists(test, server.admin, db), roleExists(test, server.admin, login))
	}

	if err := holder.Close(ctx); err != nil {
		test.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for runLockHeld(test, waitCtx, server.admin, run) {
		if waitCtx.Err() != nil {
			test.Fatal("timed out waiting for advisory lock release")
		}
	}

	sweepUntilRemoved(test, server, db, login)
}

func TestSweepLiveRunDifferentDatabase(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	run := randomSuffix()
	config := server.admin.Config().ConnConfig.Copy()
	config.Database = server.template
	holder := connectSession(test, config)
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_lock("+runLock+")", run); err != nil {
		test.Fatal(err)
	}
	db, login := createLeftoverRun(test, server, run)
	if err := server.sweep(ctx); err != nil {
		test.Fatal(err)
	}
	if !databaseExists(test, server.admin, db) || !roleExists(test, server.admin, login) {
		test.Fatalf("live run in different database removed by sweep: dbExists=%t, roleExists=%t",
			databaseExists(test, server.admin, db), roleExists(test, server.admin, login))
	}
}

func TestSweepUnknownName(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	legacyDB := databasePrefix + randomSuffix()
	legacyLogin := "storetest_login_" + randomSuffix()
	test.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if dropErr := server.drop(cleanupCtx, legacyDB); dropErr != nil {
			test.Error(dropErr)
		}
		if _, roleErr := server.admin.Exec(cleanupCtx, "DROP ROLE IF EXISTS "+identifier(legacyLogin)); roleErr != nil {
			test.Error(roleErr)
		}
	})
	if _, err := server.admin.Exec(ctx, "CREATE DATABASE "+identifier(legacyDB)+" TEMPLATE template0"); err != nil {
		test.Fatal(err)
	}
	if _, err := server.admin.Exec(ctx, "CREATE ROLE "+identifier(legacyLogin)+" LOGIN"); err != nil {
		test.Fatal(err)
	}
	if err := server.sweep(ctx); err != nil {
		test.Fatal(err)
	}
	if !databaseExists(test, server.admin, legacyDB) || !roleExists(test, server.admin, legacyLogin) {
		test.Fatalf("unknown name removed by sweep: dbExists=%t, roleExists=%t",
			databaseExists(test, server.admin, legacyDB), roleExists(test, server.admin, legacyLogin))
	}
}

func TestSweepBusy(test *testing.T) {
	server, err := startServer()
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	holder := connectSession(test, server.admin.Config().ConnConfig)
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_lock("+sweepLock+")"); err != nil {
		test.Fatal(err)
	}
	db, login := createLeftoverRun(test, server, randomSuffix())
	if err := server.sweep(ctx); err != nil {
		test.Fatal(err)
	}
	if !databaseExists(test, server.admin, db) || !roleExists(test, server.admin, login) {
		test.Fatalf("busy sweep removed leftover: dbExists=%t, roleExists=%t",
			databaseExists(test, server.admin, db), roleExists(test, server.admin, login))
	}
}

func connectSession(test *testing.T, config *pgx.ConnConfig) *pgx.Conn {
	test.Helper()
	conn, err := pgx.ConnectConfig(test.Context(), config)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if conn.IsClosed() {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if closeErr := conn.Close(cleanupCtx); closeErr != nil {
			test.Error(closeErr)
		}
	})
	return conn
}

func createLeftoverRun(test *testing.T, server *server, run string) (string, string) {
	test.Helper()
	ctx := test.Context()
	db := databasePrefix + run + "_" + randomSuffix()
	login := loginPrefix + run
	test.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if dropErr := server.drop(cleanupCtx, db); dropErr != nil {
			test.Error(dropErr)
		}
		if _, roleErr := server.admin.Exec(cleanupCtx, "DROP ROLE IF EXISTS "+identifier(login)); roleErr != nil {
			test.Error(roleErr)
		}
	})
	if _, err := server.admin.Exec(ctx, "CREATE DATABASE "+identifier(db)+" TEMPLATE template0"); err != nil {
		test.Fatal(err)
	}
	if _, err := server.admin.Exec(ctx, "CREATE ROLE "+identifier(login)+" LOGIN"); err != nil {
		test.Fatal(err)
	}
	return db, login
}

func databaseExists(test *testing.T, pool *pgxpool.Pool, name string) bool {
	test.Helper()
	var exists bool
	if err := pool.QueryRow(test.Context(), "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", name).Scan(&exists); err != nil {
		test.Fatal(err)
	}
	return exists
}

func roleExists(test *testing.T, pool *pgxpool.Pool, name string) bool {
	test.Helper()
	var exists bool
	if err := pool.QueryRow(test.Context(), "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", name).Scan(&exists); err != nil {
		test.Fatal(err)
	}
	return exists
}

func runLockHeld(test *testing.T, ctx context.Context, pool *pgxpool.Pool, run string) bool {
	test.Helper()
	var held bool
	err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM pg_locks
			WHERE locktype = 'advisory'
				AND granted
				AND objsubid = 1
				AND classid = ((`+runLock+` >> 32) & 4294967295)::oid
				AND objid = (`+runLock+` & 4294967295)::oid
		)
	`, run).Scan(&held)
	if err != nil {
		test.Fatal(err)
	}
	return held
}

func sweepUntilRemoved(test *testing.T, server *server, db, login string) {
	test.Helper()
	waitCtx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	for {
		if err := server.sweep(waitCtx); err != nil {
			test.Fatal(err)
		}
		if !databaseExists(test, server.admin, db) && !roleExists(test, server.admin, login) {
			return
		}
		if waitCtx.Err() != nil {
			test.Fatalf("dead run remained after sweep: dbExists=%t, roleExists=%t",
				databaseExists(test, server.admin, db), roleExists(test, server.admin, login))
		}
	}
}
