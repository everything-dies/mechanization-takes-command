package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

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

// preparePushAttemptTenant migrates a clone to version 00036 and writes the rows as the owner of each city.
// It returns the privileged pool and the provider that can roll back 00036.
func preparePushAttemptTenant(test *testing.T, rows ...pushAttemptRow) (*pgxpool.Pool, *goose.Provider) {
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
			return insertPushAttempt(test.Context(), transaction, row)
		}); insertError != nil {
			test.Fatal(insertError)
		}
	}
	return admin, provider
}

// insertPushAttempt writes one row in the transaction as the owner of the city of the row.
func insertPushAttempt(ctx context.Context, transaction pgx.Tx, row pushAttemptRow) error {
	if _, executeError := transaction.Exec(ctx, "SET LOCAL ROLE service_contracts_owner"); executeError != nil {
		return executeError
	}
	setting := row.tenant
	if setting == "" {
		// The regional scope has its own value of app.tenant, see push_attempt_tenant() in 00036.
		setting = "\x1fregional"
	}
	if _, executeError := transaction.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", setting); executeError != nil {
		return executeError
	}
	_, executeError := transaction.Exec(ctx, `INSERT INTO public.push_attempts (tenant, topic, message_id, failures, updated_at)
		VALUES ($1, $2, $3, $4, now())`, row.tenant, row.topic, row.messageID, row.failures)
	return executeError
}

// rollbackPushAttemptTenant migrates a clone to version 00036, writes the rows as the owner of each city
// and then runs the rollback of 00036 only. It returns the privileged pool and the rollback error.
func rollbackPushAttemptTenant(test *testing.T, rows ...pushAttemptRow) (*pgxpool.Pool, error) {
	test.Helper()
	admin, provider := preparePushAttemptTenant(test, rows...)
	_, rollbackError := provider.Down(test.Context())
	return admin, rollbackError
}

// pushAttemptRows reads all rows of push_attempts with the tenant, ordered by tenant.
func pushAttemptRows(test *testing.T, admin *pgxpool.Pool) []pushAttemptRow {
	test.Helper()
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
	return got
}

// requireRefusedPushAttemptRollback checks that the rollback failed with the error that names 00036, and that
// the table keeps the tenant column and the rows with their counts.
func requireRefusedPushAttemptRollback(test *testing.T, admin *pgxpool.Pool, err error, want []pushAttemptRow) {
	test.Helper()
	if err == nil || !strings.Contains(err.Error(), "cannot roll back 00036") || !strings.Contains(err.Error(), "more than one city") {
		test.Fatalf("rollback error = %v, want the error that names 00036", err)
	}
	columns, columnsError := pushAttemptColumns(test.Context(), admin)
	if columnsError != nil {
		test.Fatal(columnsError)
	}
	if !slices.Contains(columns, "tenant") {
		test.Fatalf("push_attempts columns after the refused rollback = %v, want the tenant column", columns)
	}
	if got := pushAttemptRows(test, admin); !slices.Equal(got, want) {
		test.Fatalf("push_attempts after the refused rollback = %v, want %v", got, want)
	}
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

func TestPushAttemptTenantRollbackRefusesCityAndRegionalScope(test *testing.T) {
	want := []pushAttemptRow{
		{tenant: "", topic: "tariff.changed", messageID: "delivery-1", failures: 1},
		{tenant: "lisbon", topic: "tariff.changed", messageID: "delivery-1", failures: 2},
	}
	admin, err := rollbackPushAttemptTenant(test, want...)
	requireRefusedPushAttemptRollback(test, admin, err, want)
}

// waitForBlockedLock returns when pg_locks shows a lock on public.push_attempts that is not granted. It fails
// the test when the rollback ends first, because then it never waited for the other session.
func waitForBlockedLock(test *testing.T, admin *pgxpool.Pool, finished <-chan struct{}) {
	test.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-finished:
			test.Fatal("the rollback ended before it waited for the lock on public.push_attempts")
		case <-test.Context().Done():
			test.Fatalf("no lock on public.push_attempts was waiting: %v", test.Context().Err())
		case <-ticker.C:
			var waiting bool
			if err := admin.QueryRow(test.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks
				WHERE relation = 'public.push_attempts'::regclass AND NOT granted)`).Scan(&waiting); err != nil {
				test.Fatal(err)
			}
			if waiting {
				return
			}
		}
	}
}

func TestPushAttemptTenantRollbackNamesRowThatArrivesDuringRollback(test *testing.T) {
	existing := pushAttemptRow{tenant: "lisbon", topic: "tariff.changed", messageID: "delivery-1", failures: 2}
	arriving := pushAttemptRow{tenant: "porto", topic: "tariff.changed", messageID: "delivery-1", failures: 1}
	admin, provider := preparePushAttemptTenant(test, existing)

	// The second session inserts a row of another city and keeps its transaction open.
	second, err := admin.Acquire(test.Context())
	if err != nil {
		test.Fatal(err)
	}
	defer second.Release()
	transaction, err := second.Begin(test.Context())
	if err != nil {
		test.Fatal(err)
	}
	if insertError := insertPushAttempt(test.Context(), transaction, arriving); insertError != nil {
		test.Fatal(insertError)
	}

	var rollbackError error
	finished := make(chan struct{})
	test.Cleanup(func() {
		// Close the open transaction first, so that a failed test does not leave the rollback waiting.
		_ = transaction.Rollback(context.WithoutCancel(test.Context()))
		<-finished
	})
	go func() {
		defer close(finished)
		_, rollbackError = provider.Down(test.Context())
	}()
	waitForBlockedLock(test, admin, finished)

	if commitError := transaction.Commit(test.Context()); commitError != nil {
		test.Fatal(commitError)
	}
	<-finished
	requireRefusedPushAttemptRollback(test, admin, rollbackError, []pushAttemptRow{existing, arriving})
}
