package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"path"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

// The two bootstrap migrations give River its roles and schema.
const bootstrapVersion = 2

const coreVersions = "public.goose_db_version"
const consumerVersions = "public.goose_consumer_version"

// WithMigrations includes the consumer's embedded migrations in readiness checks.
func WithMigrations(files fs.FS) Option {
	return func(store *Store) { store.migrations = files }
}

func migrationProvider(database *sql.DB, files fs.FS, table string) (*goose.Provider, error) {
	return goose.NewProvider(goose.DialectPostgres, database, files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName(table))
}

// Migrate applies the core, River and consumer migrations using a privileged, session-mode migration pool.
func Migrate(ctx context.Context, pool *pgxpool.Pool, consumer fs.FS) error {
	// Hold one lock across all migration sequences, including River's per-migration commits.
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
	provider, providerError := migrationProvider(database, migrations.Files, coreVersions)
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
		return fmt.Errorf("core migrations: %w", mapError(err))
	}
	if consumer == nil {
		return nil
	}
	app, err := migrationProvider(database, consumer, consumerVersions)
	if err != nil {
		return err
	}
	// Goose initializes its version table here, even on an interrupted first run.
	version, err := app.GetDBVersion(ctx)
	if err != nil {
		return mapError(err)
	}
	if version == 0 {
		// Before the split, both lists shared one history. Move only legacy consumer rows atomically.
		if _, err = pool.Exec(ctx, `WITH moved AS (
				DELETE FROM public.goose_db_version WHERE version_id IN (12,15,16,18,21,22,30,35,40,41,43)
				RETURNING id, version_id, is_applied, tstamp
			) INSERT INTO public.goose_consumer_version(version_id, is_applied, tstamp)
			  SELECT version_id, is_applied, tstamp FROM moved ORDER BY id`); err != nil {
			return mapError(err)
		}
	}
	if _, err = pool.Exec(ctx, "GRANT SELECT ON public.goose_consumer_version TO service_contracts_app"); err != nil {
		return mapError(err)
	}
	if _, err = app.Up(ctx); err != nil {
		return fmt.Errorf("consumer migrations: %w", mapError(err))
	}
	return nil
}

func (store *Store) pendingFiles(ctx context.Context, database *sql.DB, files fs.FS, table string) ([]*goose.Source, error) {
	provider, err := migrationProvider(database, files, table)
	if err != nil {
		return nil, err
	}
	var tracked bool
	if err = store.pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", table).Scan(&tracked); err != nil {
		return nil, mapError(err)
	}
	if !tracked {
		return provider.ListSources(), nil
	}
	statuses, err := provider.Status(ctx)
	if err != nil {
		return nil, mapError(err)
	}
	var pending []*goose.Source
	for _, status := range statuses {
		if status.State == goose.StatePending {
			pending = append(pending, status.Source)
		}
	}
	return pending, nil
}

// Pending lists unapplied core, River and consumer migrations in execution order.
func (store *Store) Pending(ctx context.Context) ([]string, error) {
	database := stdlib.OpenDBFromPool(store.pool)
	defer func() { _ = database.Close() }()
	core, err := store.pendingFiles(ctx, database, migrations.Files, coreVersions)
	if err != nil {
		return nil, err
	}
	var pending, service []string
	for _, source := range core {
		name := path.Base(source.Path)
		if source.Version <= bootstrapVersion {
			pending = append(pending, name)
		} else {
			service = append(service, name)
		}
	}
	if store.migrations != nil {
		app, appError := store.pendingFiles(ctx, database, store.migrations, consumerVersions)
		if appError != nil {
			return nil, appError
		}
		for _, source := range app {
			service = append(service, path.Base(source.Path))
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
