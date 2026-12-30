package postgres_test

import (
	"context"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
)

func TestAccessAuditPersistsOutsideTransaction(t *testing.T) {
	pool := storetest.New(t)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) }()
	auditor := postgres.NewAccessAuditor(pool)
	event := platform.AccessAuditEvent{ID: "decision-1", Tenant: "lisbon", Actor: "alice", Feature: "clinical", Action: "read", Decision: "deny"}
	if err = auditor.Record(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	var decision string
	if err = pool.QueryRow(t.Context(), "SELECT decision FROM public.access_audit WHERE id = $1", event.ID).Scan(&decision); err != nil || decision != "deny" {
		t.Fatalf("decision %q: %v", decision, err)
	}
	if _, err = pool.Exec(t.Context(), "UPDATE public.access_audit SET decision = 'allow' WHERE id = $1", event.ID); err == nil {
		t.Fatal("update was permitted")
	}
	if _, err = pool.Exec(t.Context(), "DELETE FROM public.access_audit WHERE id = $1", event.ID); err == nil {
		t.Fatal("delete was permitted")
	}
}
