package host

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RunMigrate applies platform and consumer migrations.
func RunMigrate(ctx context.Context, databaseURL string, consumer fs.FS) error {
	if strings.TrimSpace(databaseURL) == "" {
		return errors.New("migration database URL is required")
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	return postgres.Migrate(ctx, pool, consumer)
}

// MigrateMain applies migrations using the configured database URL.
func MigrateMain(consumer fs.FS) {
	url := os.Getenv("SC_MIGRATE_DATABASE_URL")
	if url == "" {
		url = os.Getenv("SC_DATABASE_URL")
	}
	if err := RunMigrate(context.Background(), url, consumer); err != nil {
		slog.Error("migration failed", "error", err)
		os.Exit(1)
	}
	slog.Info("migrations complete")
}
