package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestTransactionFusedAndFallbackTenantScope(t *testing.T) {
	pool := storetest.New(t)
	db := postgres.New(pool)
	ctx := t.Context()

	tenants := []string{"lisbon-prod", "o'reilly; --"}
	for _, tenant := range tenants {
		err := db.Transaction(ctx, platform.TxOptions{Tenant: tenant}, func(tx platform.Tx) error {
			_, err := tables.Tariffs.Put(ctx, tx, tables.Tariff{
				ID: "shared-id", Name: tenant, Status: "active",
				UpdatedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
			}, platform.Absent)
			return err
		})
		if err != nil {
			t.Fatalf("put(%q): %v", tenant, err)
		}
	}
	// Each tenant reads only its own row under FORCE RLS (proves both fused 1-RTT and parameterized fallback set app.tenant).
	for _, tenant := range tenants {
		err := db.Transaction(ctx, platform.TxOptions{Tenant: tenant, ReadOnly: true}, func(tx platform.Tx) error {
			got, err := tables.Tariffs.Get(ctx, tx, "shared-id")
			if err != nil {
				return err
			}
			if got.Name != tenant {
				t.Fatalf("tenant %q saw %q", tenant, got.Name)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("get(%q): %v", tenant, err)
		}
	}
	// Rollback must clear local app.tenant on the pooled connection.
	sentinel := errors.New("rollback check")
	err := db.Transaction(ctx, platform.TxOptions{Tenant: "lisbon-prod"}, func(tx platform.Tx) error {
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel, got %v", err)
	}
	var after string
	if err := pool.QueryRow(context.Background(), "SELECT coalesce(current_setting('app.tenant', true), '')").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != "" {
		t.Fatalf("expected app.tenant cleared after rollback, got %q", after)
	}
}
