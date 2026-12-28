package factory

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestMain releases the shared PostgreSQL fixture after the factory tests.
func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

// StartTestService and OutboxMessages expose the shared fixture to external tests.
var StartTestService = startTestService
var OutboxMessages = outboxMessages

func startTestService(test *testing.T, service Service) {
	test.Helper()
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
}

func newPostgresStore(test *testing.T) *postgres.Store {
	test.Helper()
	return postgres.New(storetest.New(test))
}

func readDocument(test *testing.T, store platform.Store, tenant string, table string, key string, value any) bool {
	test.Helper()
	err := store.Transaction(test.Context(), platform.TxOptions{Tenant: tenant, ReadOnly: true}, func(tx platform.Tx) error {
		_, err := tx.Get(table, key, value)
		return err
	})
	if err != nil && !errors.Is(err, platform.ErrNotFound) {
		test.Fatal(err)
	}
	return err == nil
}

func documentCount(test *testing.T, store platform.Store, tenant string, table string) int {
	test.Helper()
	count := 0
	if err := store.Transaction(test.Context(), platform.TxOptions{Tenant: tenant, ReadOnly: true}, func(tx platform.Tx) error {
		return tx.Scan(table, "", func(string, json.RawMessage) bool {
			count++
			return true
		})
	}); err != nil {
		test.Fatal(err)
	}
	return count
}

func outboxMessages(test *testing.T, pool *pgxpool.Pool, topic string) []platform.Message {
	test.Helper()
	ctx := test.Context()
	var messages []platform.Message
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", platform.EveryTenant); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT id, topic, body, trace_id, tenant, region, attempt FROM public.outbox_messages WHERE topic = $1", topic)
		if err != nil {
			return err
		}
		messages, err = pgx.CollectRows(rows, pgx.RowToStructByPos[platform.Message])
		return err
	})
	if err != nil {
		test.Fatal(err)
	}
	return messages
}
