package fake

import (
	"context"
	"sync"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func TestAgentsCopiesAndConcurrentRevocation(t *testing.T) {
	entry := platform.AgentCredentials{ID: "bot", Roles: []string{"reader"}, Features: []string{"show"}, Grants: map[string][]string{"city": {"read"}}, Active: true}
	agents := NewAgents(entry)
	entry.Roles[0], entry.Features[0], entry.Grants["city"][0] = "changed", "changed", "changed"
	got, found, err := agents.Lookup(context.Background(), "bot")
	if err != nil || !found || got.Roles[0] != "reader" || got.Features[0] != "show" || got.Grants["city"][0] != "read" {
		t.Fatalf("lookup = %+v, %v, %v", got, found, err)
	}
	got.Roles[0], got.Features[0], got.Grants["city"][0] = "changed", "changed", "changed"
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			for range 100 {
				agents.Revoke("bot")
				agents.Restore("bot")
				result, _, lookupErr := agents.Lookup(context.Background(), "bot")
				if lookupErr != nil || result.Roles[0] != "reader" || result.Features[0] != "show" || result.Grants["city"][0] != "read" {
					t.Errorf("lookup = %+v, %v", result, lookupErr)
				}
			}
		})
	}
	group.Wait()
}
