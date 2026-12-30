package postgres_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
)

func TestAgentsValidation(test *testing.T) {
	agents := postgres.NewAgents(nil)
	if err := agents.Upsert(test.Context(), platform.AgentCredentials{ID: " ", OwnerID: "owner"}); !errors.Is(err, platform.ErrRejected) {
		test.Fatal(err)
	}
	if err := agents.Upsert(test.Context(), platform.AgentCredentials{ID: "id", OwnerID: " "}); !errors.Is(err, platform.ErrRejected) {
		test.Fatal(err)
	}
	if _, _, err := agents.Lookup(test.Context(), "id"); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatal(err)
	}
	if err := agents.Revoke(test.Context(), "id"); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatal(err)
	}
}

func TestAgentsRegistry(test *testing.T) {
	agents := postgres.NewAgents(storetest.New(test))
	ctx := test.Context()
	if _, found, err := agents.Lookup(ctx, "missing"); found || err != nil {
		test.Fatalf("missing: %v %v", found, err)
	}
	want := platform.AgentCredentials{ID: "worker", OwnerID: "owner", Tenant: "porto", Roles: []string{"reader"}, Grants: map[string][]string{"porto": {"read"}}, Features: []string{"maps"}, Active: true}
	if err := agents.Upsert(ctx, want); err != nil {
		test.Fatal(err)
	}
	got, found, err := agents.Lookup(ctx, want.ID)
	if err != nil || !found || !reflect.DeepEqual(got, want) {
		test.Fatalf("lookup: %#v %t %v", got, found, err)
	}
	if revokeErr := agents.Revoke(ctx, want.ID); revokeErr != nil {
		test.Fatal(revokeErr)
	}
	got, _, err = agents.Lookup(ctx, want.ID)
	if err != nil || got.Active {
		test.Fatalf("revoked: %#v %v", got, err)
	}
	if restoreErr := agents.Restore(ctx, want.ID); restoreErr != nil {
		test.Fatal(restoreErr)
	}
	got, _, err = agents.Lookup(ctx, want.ID)
	if err != nil || !got.Active {
		test.Fatalf("restored: %#v %v", got, err)
	}
}
