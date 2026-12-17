// Package storetest clones a migrated PostgreSQL database for each test.
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	postgrescontainer "github.com/testcontainers/testcontainers-go/modules/postgres"
)

type server struct {
	admin     *pgxpool.Pool
	guard     *pgx.Conn
	container *postgrescontainer.PostgresContainer
	template  string
	login     string
	password  string
	cloneTime atomic.Int64
}

const fixtureLock = "hashtextextended('service-contracts.storetest.clone-timing', 0)"

var sharedServer *server

var startServer = sync.OnceValues(func() (*server, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	sharedServer = &server{}
	return sharedServer, sharedServer.start(ctx)
})

// New gives the test a migrated pool running as the application role, after any privileged fixture setup.
func New(test *testing.T, setup ...string) *pgxpool.Pool {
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
func Admin(test *testing.T, pool *pgxpool.Pool) *pgxpool.Pool {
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
// Call it from TestMain in a package that uses New.
func Run(tests *testing.M) {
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
	server.guard, err = pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		return err
	}
	// A package shares the server until the clone timing test needs it alone.
	if _, err = server.guard.Exec(ctx, "SELECT pg_advisory_lock_shared("+fixtureLock+")"); err != nil {
		return err
	}
	server.template = databaseName()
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
	if err = postgres.Migrate(ctx, templatePool); err != nil {
		return err
	}
	server.login = "storetest_login_" + randomSuffix()
	server.password = randomSuffix() + randomSuffix()
	_, err = server.admin.Exec(ctx, "CREATE ROLE "+identifier(server.login)+
		" LOGIN NOSUPERUSER NOBYPASSRLS IN ROLE service_contracts_app PASSWORD '"+server.password+"'")
	return err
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

func (server *server) clone(test *testing.T, template string) *pgxpool.Config {
	test.Helper()
	name := databaseName()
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
	config.MaxConns = 4
	return config
}

func (server *server) drop(ctx context.Context, name string) error {
	_, err := server.admin.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier(name)+" WITH (FORCE)")
	return err
}

func open(test *testing.T, config *pgxpool.Config) *pgxpool.Pool {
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

func databaseName() string {
	return "storetest_db_" + randomSuffix()
}

func randomSuffix() string {
	var random [12]byte
	_, _ = rand.Read(random[:])
	return hex.EncodeToString(random[:])
}
