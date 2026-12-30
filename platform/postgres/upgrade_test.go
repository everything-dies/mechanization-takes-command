package postgres_test

import (
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMultiReplicaAgentRevocation(t *testing.T) {
	poolA := storetest.New(t)
	poolB, poolErr := pgxpool.NewWithConfig(t.Context(), poolA.Config())
	if poolErr != nil {
		t.Fatal(poolErr)
	}
	t.Cleanup(poolB.Close)
	replicaA, replicaB := postgres.NewAgents(poolA), postgres.NewAgents(poolB)
	if err := replicaA.Upsert(t.Context(), platform.AgentCredentials{ID: "bot-1", OwnerID: "alice", Tenant: "lisbon", Active: true}); err != nil {
		t.Fatal(err)
	}
	check := func(registry *postgres.Agents, active bool) {
		t.Helper()
		agent, found, lookupErr := registry.Lookup(t.Context(), "bot-1")
		if lookupErr != nil || !found || agent.Active != active {
			t.Fatalf("lookup: %#v found=%t err=%v, want active=%t", agent, found, lookupErr, active)
		}
	}
	check(replicaB, true)
	if err := replicaA.Revoke(t.Context(), "bot-1"); err != nil {
		t.Fatal(err)
	}
	check(replicaB, false)
	if err := replicaB.Restore(t.Context(), "bot-1"); err != nil {
		t.Fatal(err)
	}
	check(replicaA, true)
}

func TestMigrationIdempotencyUnderConcurrentTraffic(t *testing.T) {
	appPool := storetest.New(t)
	adminPool := storetest.Admin(t, appPool)
	tenants := postgres.NewTenants(appPool, platform.Deployment{Region: "iberia"})
	agents := postgres.NewAgents(appPool)
	if err := agents.Upsert(t.Context(), platform.AgentCredentials{ID: "bot-1", OwnerID: "alice", Tenant: "lisbon", Active: true}); err != nil {
		t.Fatal(err)
	}
	migrated := make(chan error, 1)
	go func() { migrated <- postgres.Migrate(t.Context(), adminPool, nil) }()
	for {
		if _, err := tenants.List(t.Context(), "", 10); err != nil {
			t.Error(err)
			break
		}
		agent, found, err := agents.Lookup(t.Context(), "bot-1")
		if err != nil || !found || !agent.Active {
			t.Errorf("lookup: %#v found=%t err=%v", agent, found, err)
			break
		}
		select {
		case err = <-migrated:
			if err != nil {
				t.Fatal(err)
			}
			pending, pendingErr := postgres.New(appPool).Pending(t.Context())
			if pendingErr != nil || len(pending) != 0 {
				t.Fatalf("pending: %v, err: %v", pending, pendingErr)
			}
			return
		default:
		}
	}
	if err := <-migrated; err != nil {
		t.Error(err)
	}
}
