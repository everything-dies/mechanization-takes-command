// Package storetest clones a migrated PostgreSQL database for each test.
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/everything-dies/mechanization-takes-command/internal/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	postgrescontainer "github.com/testcontainers/testcontainers-go/modules/postgres"
)

type server struct {
	admin     *pgxpool.Pool
	guard     *pgx.Conn
	container *postgrescontainer.PostgresContainer
	run       string
	template  string
	login     string
	password  string
	cloneTime atomic.Int64
}

const (
	databasePrefix = "storetest_db_"
	loginPrefix    = "storetest_run_"
	fixtureLock    = "hashtextextended('service-contracts.storetest.clone-timing', 0)"
	sweepLock      = "hashtextextended('service-contracts.storetest.sweep', 0)"
	runLockPrefix  = "'service-contracts.storetest.run.'"
	runLock        = "hashtextextended(" + runLockPrefix + " || $1::text, 0)"
)

var (
	databaseNamePattern = regexp.MustCompile("^" + regexp.QuoteMeta(databasePrefix) + `([0-9a-f]{24})_[0-9a-f]{24}$`)
	loginNamePattern    = regexp.MustCompile("^" + regexp.QuoteMeta(loginPrefix) + `([0-9a-f]{24})$`)
)

var sharedServer *server
var consumerMigrations fs.FS

var startServer = sync.OnceValues(func() (*server, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	sharedServer = &server{}
	return sharedServer, sharedServer.start(ctx)
})

// New gives the test a migrated pool running as the application role, after any privileged fixture setup.
func New(test testing.TB, setup ...string) *pgxpool.Pool {
	test.Helper()
	server, err := startServer()
	if err != nil {
		test.Fatalf("start PostgreSQL fixture: %v", err)
	}
	config := server.clone(test, server.template)
	if len(setup) != 0 {
		admin := open(test, config)
		defer admin.Close()
		if err := pgx.BeginFunc(test.Context(), admin, func(transaction pgx.Tx) error {
			for _, statement := range setup {
				if _, err := transaction.Exec(test.Context(), statement); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			test.Fatalf("prepare test database: %v", err)
		}
	}
	config.ConnConfig.User = server.login
	config.ConnConfig.Password = server.password
	config.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
		_, err := connection.Exec(ctx, "SET ROLE service_contracts_app")
		return err
	}
	return open(test, config)
}

// Admin returns a privileged connection to the same cloned database as pool.
func Admin(test testing.TB, pool *pgxpool.Pool) *pgxpool.Pool {
	test.Helper()
	server, err := startServer()
	if err != nil {
		test.Fatalf("start PostgreSQL fixture: %v", err)
	}
	config := server.admin.Config()
	config.ConnConfig.Database = pool.Config().ConnConfig.Database
	config.MaxConns = 4
	return open(test, config)
}

// Run runs a test binary and cleans up its template, login and optional container.
// Call it from TestMain with the consumer migrations, or nil for core tables only.
func Run(tests *testing.M, files fs.FS) {
	consumerMigrations = files
	code := tests.Run()
	if sharedServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := sharedServer.stop(ctx)
		cancel()
		if err != nil {
			fmt.Fprintln(os.Stderr, "clean up PostgreSQL fixture:", err)
			code = 1
		}
	}
	os.Exit(code)
}

func (server *server) start(ctx context.Context) error {
	connectionString := os.Getenv("STORETEST_DATABASE_URL")
	if connectionString == "" {
		container, err := postgrescontainer.Run(ctx, "postgis/postgis:17-3.5",
			postgrescontainer.WithPassword(randomSuffix()), postgrescontainer.BasicWaitStrategies())
		server.container = container
		if err != nil {
			return err
		}
		connectionString, err = container.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			return err
		}
	}
	config, err := pgxpool.ParseConfig(connectionString)
	if err != nil {
		return errors.New("invalid PostgreSQL fixture connection configuration")
	}
	config.MaxConns = 8
	server.admin, err = pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return err
	}
	server.run = randomSuffix()
	server.guard, err = pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		return err
	}
	// A package shares the server until the clone timing test needs it alone.
	if _, err = server.guard.Exec(ctx, "SELECT pg_advisory_lock_shared("+fixtureLock+")"); err != nil {
		return err
	}
	if _, err = server.guard.Exec(ctx, "SELECT pg_advisory_lock("+runLock+")", server.run); err != nil {
		return err
	}
	if err = server.sweep(ctx); err != nil {
		return err
	}
	server.template = server.databaseName()
	if _, err = server.admin.Exec(ctx, "CREATE DATABASE "+identifier(server.template)+" TEMPLATE template0"); err != nil {
		return err
	}
	templateConfig := server.admin.Config()
	templateConfig.ConnConfig.Database = server.template
	templatePool, err := pgxpool.NewWithConfig(ctx, templateConfig)
	if err != nil {
		return err
	}
	defer templatePool.Close()
	if err = postgres.Migrate(ctx, templatePool, consumerMigrations); err != nil {
		return err
	}
	server.login = loginPrefix + server.run
	server.password = randomSuffix() + randomSuffix()
	_, err = server.admin.Exec(ctx, "CREATE ROLE "+identifier(server.login)+
		" LOGIN NOSUPERUSER NOBYPASSRLS IN ROLE service_contracts_app PASSWORD '"+server.password+"'")
	return err
}

func (server *server) sweep(ctx context.Context) (sweepErr error) {
	conn, err := server.admin.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	var locked bool
	if err = conn.QueryRow(ctx, "SELECT pg_try_advisory_lock("+sweepLock+")").Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return nil
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, unlockErr := conn.Exec(unlockCtx, "SELECT pg_advisory_unlock("+sweepLock+")")
		sweepErr = errors.Join(sweepErr, unlockErr)
	}()

	type leftover struct {
		databases []string
		hasLogin  bool
	}
	runs := map[string]*leftover{}
	entryFor := func(run string) *leftover {
		entry := runs[run]
		if entry == nil {
			entry = &leftover{}
			runs[run] = entry
		}
		return entry
	}

	dbRows, err := conn.Query(ctx, "SELECT datname FROM pg_database WHERE starts_with(datname, $1)", databasePrefix)
	if err != nil {
		return err
	}
	dbNames, err := pgx.CollectRows(dbRows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, name := range dbNames {
		if match := databaseNamePattern.FindStringSubmatch(name); match != nil {
			entry := entryFor(match[1])
			entry.databases = append(entry.databases, name)
		}
	}

	roleRows, err := conn.Query(ctx, "SELECT rolname FROM pg_roles WHERE starts_with(rolname, $1)", loginPrefix)
	if err != nil {
		return err
	}
	roleNames, err := pgx.CollectRows(roleRows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, name := range roleNames {
		if match := loginNamePattern.FindStringSubmatch(name); match != nil {
			entryFor(match[1]).hasLogin = true
		}
	}

	if len(runs) == 0 {
		return nil
	}

	candidateIDs := make([]string, 0, len(runs))
	for run := range runs {
		candidateIDs = append(candidateIDs, run)
	}
	liveRows, err := conn.Query(ctx, `
		SELECT run_id
		FROM unnest($1::text[]) AS run_id
		CROSS JOIN LATERAL (
			SELECT hashtextextended(`+runLockPrefix+` || run_id, 0) AS key
		) AS lock
		JOIN pg_locks ON pg_locks.locktype = 'advisory'
			AND pg_locks.granted
			AND pg_locks.objsubid = 1
			AND pg_locks.classid = ((lock.key >> 32) & 4294967295)::oid
			AND pg_locks.objid = (lock.key & 4294967295)::oid
	`, candidateIDs)
	if err != nil {
		return err
	}
	liveIDs, err := pgx.CollectRows(liveRows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, run := range liveIDs {
		delete(runs, run)
	}

	for run, entry := range runs {
		for _, db := range entry.databases {
			if _, err = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier(db)+" WITH (FORCE)"); err != nil {
				return err
			}
		}
		if entry.hasLogin {
			if _, err = conn.Exec(ctx, "DROP ROLE IF EXISTS "+identifier(loginPrefix+run)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (server *server) stop(ctx context.Context) error {
	var cleanupError error
	if server.admin != nil {
		if server.template != "" {
			cleanupError = server.drop(ctx, server.template)
		}
		if server.login != "" {
			_, err := server.admin.Exec(ctx, "DROP ROLE IF EXISTS "+identifier(server.login))
			cleanupError = errors.Join(cleanupError, err)
		}
		server.admin.Close()
	}
	if server.guard != nil {
		cleanupError = errors.Join(cleanupError, server.guard.Close(ctx))
	}
	if server.container != nil {
		cleanupError = errors.Join(cleanupError, server.container.Terminate(ctx))
	}
	return cleanupError
}

func (server *server) clone(test testing.TB, template string) *pgxpool.Config {
	test.Helper()
	name := server.databaseName()
	test.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := server.drop(ctx, name); err != nil {
			test.Errorf("drop test database: %v", err)
		}
	})
	connection, err := server.admin.Acquire(test.Context())
	if err != nil {
		test.Fatalf("acquire connection to clone test database: %v", err)
	}
	defer connection.Release()
	statement := "CREATE DATABASE " + identifier(name) + " TEMPLATE " + identifier(template)
	started := time.Now()
	_, err = connection.Exec(test.Context(), statement)
	server.cloneTime.Add(int64(time.Since(started)))
	if err != nil {
		test.Fatalf("create test database: %v", err)
	}
	config := server.admin.Config()
	config.ConnConfig.Database = name
	config.MaxConns = 16
	return config
}

func (server *server) drop(ctx context.Context, name string) error {
	_, err := server.admin.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier(name)+" WITH (FORCE)")
	return err
}

func open(test testing.TB, config *pgxpool.Config) *pgxpool.Pool {
	test.Helper()
	pool, err := pgxpool.NewWithConfig(test.Context(), config)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(pool.Close)
	if err := pool.Ping(test.Context()); err != nil {
		test.Fatal(err)
	}
	return pool
}

func identifier(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

func (server *server) databaseName() string {
	return databasePrefix + server.run + "_" + randomSuffix()
}

func randomSuffix() string {
	var random [12]byte
	_, _ = rand.Read(random[:])
	return hex.EncodeToString(random[:])
}

// CoreMigrations prepares a migrated fixture for rollback of core migrations.
func CoreMigrations(test testing.TB, admin *pgxpool.Pool) *goose.Provider {
	test.Helper()
	database := stdlib.OpenDBFromPool(admin)
	test.Cleanup(func() {
		if err := database.Close(); err != nil {
			test.Error(err)
		}
	})
	if consumerMigrations != nil {
		app, err := goose.NewProvider(goose.DialectPostgres, database, consumerMigrations,
			goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_consumer_version"))
		if err != nil {
			test.Fatal(err)
		}
		// The consumer trigger depends on the core guard function in migration 39.
		if _, err = app.DownTo(test.Context(), 39); err != nil {
			test.Fatal(err)
		}
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, database, core.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_db_version"))
	if err != nil {
		test.Fatal(err)
	}
	return provider
}
