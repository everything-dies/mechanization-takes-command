package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

type pushAttemptRow struct {
	tenant, topic, messageID string
	failures                 int64
}

// rollbackPushAttemptTenant migrates a clone to version 00036, writes the rows as the owner of each city
// and then runs the rollback of 00036 only. It returns the privileged pool and the rollback error.
func rollbackPushAttemptTenant(test *testing.T, rows ...pushAttemptRow) (*pgxpool.Pool, error) {
	test.Helper()
	admin := storetest.Admin(test, storetest.New(test))
	database := stdlib.OpenDBFromPool(admin)
	test.Cleanup(func() {
		if closeError := database.Close(); closeError != nil {
			test.Error(closeError)
		}
	})
	provider, err := goose.NewProvider(goose.DialectPostgres, database, migrations.Files,
		goose.WithDisableGlobalRegistry(true), goose.WithTableName("public.goose_db_version"))
	if err != nil {
		test.Fatal(err)
	}
	if _, downError := provider.DownTo(test.Context(), 36); downError != nil {
		test.Fatal(downError)
	}
	for _, row := range rows {
		if insertError := pgx.BeginFunc(test.Context(), admin, func(transaction pgx.Tx) error {
			if _, executeError := transaction.Exec(test.Context(), "SET LOCAL ROLE service_contracts_owner"); executeError != nil {
				return executeError
			}
			if _, executeError := transaction.Exec(test.Context(), "SELECT set_config('app.tenant', $1, true)", row.tenant); executeError != nil {
				return executeError
			}
			_, executeError := transaction.Exec(test.Context(), `INSERT INTO public.push_attempts (tenant, topic, message_id, failures, updated_at)
				VALUES ($1, $2, $3, $4, now())`, row.tenant, row.topic, row.messageID, row.failures)
			return executeError
		}); insertError != nil {
			test.Fatal(insertError)
		}
	}
	_, rollbackError := provider.Down(test.Context())
	return admin, rollbackError
}

func pushAttemptColumns(ctx context.Context, admin *pgxpool.Pool) ([]string, error) {
	rows, err := admin.Query(ctx, `SELECT column_name FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'push_attempts' ORDER BY column_name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func TestPushAttemptTenantRollbackRefusesCollidingCities(test *testing.T) {
	want := []pushAttemptRow{
		{tenant: "lisbon", topic: "tariff.changed", messageID: "delivery-1", failures: 2},
		{tenant: "porto", topic: "tariff.changed", messageID: "delivery-1", failures: 1},
	}
	admin, err := rollbackPushAttemptTenant(test, want...)
	if err == nil || !strings.Contains(err.Error(), "cannot roll back 00036") || !strings.Contains(err.Error(), "more than one city") {
		test.Fatalf("rollback error for two cities with one delivery id = %v", err)
	}
	columns, err := pushAttemptColumns(test.Context(), admin)
	if err != nil {
		test.Fatal(err)
	}
	if !slices.Contains(columns, "tenant") {
		test.Fatalf("push_attempts columns after the refused rollback = %v, want the tenant column", columns)
	}
	var got []pushAttemptRow
	if queryError := pgx.BeginFunc(test.Context(), admin, func(transaction pgx.Tx) error {
		if _, executeError := transaction.Exec(test.Context(), "SET LOCAL ROLE service_contracts_owner"); executeError != nil {
			return executeError
		}
		rows, executeError := transaction.Query(test.Context(), "SELECT tenant, topic, message_id, failures FROM public.push_attempts ORDER BY tenant")
		if executeError != nil {
			return executeError
		}
		got, executeError = pgx.CollectRows(rows, func(row pgx.CollectableRow) (pushAttemptRow, error) {
			var attempt pushAttemptRow
			scanError := row.Scan(&attempt.tenant, &attempt.topic, &attempt.messageID, &attempt.failures)
			return attempt, scanError
		})
		return executeError
	}); queryError != nil {
		test.Fatal(queryError)
	}
	if !slices.Equal(got, want) {
		test.Fatalf("push_attempts after the refused rollback = %v, want %v", got, want)
	}
}

func TestPushAttemptTenantRollbackKeepsCountsWithoutCollision(test *testing.T) {
	admin, err := rollbackPushAttemptTenant(test,
		pushAttemptRow{tenant: "lisbon", topic: "tariff.changed", messageID: "delivery-1", failures: 2},
		pushAttemptRow{tenant: "porto", topic: "tariff.changed", messageID: "delivery-2", failures: 1},
	)
	if err != nil {
		test.Fatalf("rollback for two cities with different delivery ids: %v", err)
	}
	columns, err := pushAttemptColumns(test.Context(), admin)
	if err != nil {
		test.Fatal(err)
	}
	if slices.Contains(columns, "tenant") {
		test.Fatalf("push_attempts columns after the rollback = %v, want no tenant column", columns)
	}
	rows, err := admin.Query(test.Context(), "SELECT message_id, failures FROM public.push_attempts ORDER BY message_id")
	if err != nil {
		test.Fatal(err)
	}
	counts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (pushAttemptRow, error) {
		var attempt pushAttemptRow
		scanError := row.Scan(&attempt.messageID, &attempt.failures)
		return attempt, scanError
	})
	if err != nil {
		test.Fatal(err)
	}
	want := []pushAttemptRow{{messageID: "delivery-1", failures: 2}, {messageID: "delivery-2", failures: 1}}
	if !slices.Equal(counts, want) {
		test.Fatalf("attempt counts after the rollback = %v, want %v", counts, want)
	}
}
