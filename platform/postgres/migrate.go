package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"path"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

// The two bootstrap migrations give River its roles and schema.
const bootstrapVersion = 2

func migrationProvider(database *sql.DB) (*goose.Provider, error) {
	return goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_db_version"))
}

// Migrate applies the service and River migrations using a privileged, session-mode migration pool.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	// Hold one lock across both migration sequences, including River's per-migration commits.
	connection, connectionError := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	if connectionError != nil {
		return mapError(connectionError)
	}
	defer func() { _ = connection.Close(context.WithoutCancel(ctx)) }()
	if _, err := connection.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended('service-contracts.migrations', 0))"); err != nil {
		return mapError(err)
	}

	database := stdlib.OpenDBFromPool(pool)
	defer func() { _ = database.Close() }()
	provider, providerError := migrationProvider(database)
	if providerError != nil {
		return providerError
	}
	if _, err := provider.UpTo(ctx, bootstrapVersion); err != nil {
		return fmt.Errorf("bootstrap migrations: %w", mapError(err))
	}

	config := pool.Config()
	afterConnect := config.AfterConnect
	config.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
		if afterConnect != nil {
			if err := afterConnect(ctx, connection); err != nil {
				return err
			}
		}
		_, err := connection.Exec(ctx, "SET ROLE service_contracts_owner")
		return err
	}
	owner, poolError := pgxpool.NewWithConfig(ctx, config)
	if poolError != nil {
		return mapError(poolError)
	}
	defer owner.Close()
	migrator, migratorError := rivermigrate.New(riverpgxv5.New(owner), &rivermigrate.Config{Schema: "public"})
	if migratorError != nil {
		return migratorError
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return fmt.Errorf("apply River migrations: %w", mapError(err))
	}
	if _, err := owner.Exec(ctx, "GRANT SELECT ON public.river_migration TO service_contracts_app"); err != nil {
		return mapError(err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("service migrations: %w", mapError(err))
	}
	return nil
}

// Pending lists unapplied service migration files and River versions.
func (store *Store) Pending(ctx context.Context) ([]string, error) {
	database := stdlib.OpenDBFromPool(store.pool)
	defer func() { _ = database.Close() }()
	provider, providerError := migrationProvider(database)
	if providerError != nil {
		return nil, providerError
	}
	var tracked bool
	if err := store.pool.QueryRow(ctx, "SELECT to_regclass('public.goose_db_version') IS NOT NULL").Scan(&tracked); err != nil {
		return nil, mapError(err)
	}
	var pending, service []string
	add := func(source *goose.Source) {
		name := path.Base(source.Path)
		if source.Version <= bootstrapVersion {
			pending = append(pending, name)
		} else {
			service = append(service, name)
		}
	}
	if tracked {
		statuses, err := provider.Status(ctx)
		if err != nil {
			return nil, mapError(err)
		}
		for _, status := range statuses {
			if status.State == goose.StatePending {
				add(status.Source)
			}
		}
	} else {
		for _, source := range provider.ListSources() {
			add(source)
		}
	}

	migrator, err := rivermigrate.New(riverpgxv5.New(store.pool), &rivermigrate.Config{Schema: "public"})
	if err != nil {
		return nil, err
	}
	existing, err := migrator.ExistingVersions(ctx)
	if err != nil {
		return nil, mapError(err)
	}
	applied := make(map[int]bool, len(existing))
	for _, migration := range existing {
		applied[migration.Version] = true
	}
	for _, migration := range migrator.AllVersions() {
		if !applied[migration.Version] {
			pending = append(pending, fmt.Sprintf("river/%03d_%s", migration.Version, migration.Name))
		}
	}
	return append(pending, service...), nil
}
