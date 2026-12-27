package service

import (
	"slices"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestGeneratedOutboxRoutes(test *testing.T) {
	service, err := NewService(platform.Dependencies{})
	if err != nil {
		test.Fatal(err)
	}
	if _, ok := service.OutboxRoutes["audit"]; !ok {
		test.Error("the service lacks the audit topic")
	}
	if destinations := service.OutboxRoutes["tariff.approved"]; !slices.Equal(destinations, []string{"tariff-changes"}) {
		test.Errorf("tariff.approved destinations = %v, want [tariff-changes]", destinations)
	}
}

func TestGeneratedOutboxPolicies(test *testing.T) {
	policies := OutboxPolicies()
	if len(policies) != 4 {
		test.Fatalf("outbox policies = %+v, want four entries", policies)
	}
	for name, want := range map[string]factory.SinkPolicy{
		"audit":          {Type: "http", Handle: "parking-audit"},
		"loyalty-rules":  {Type: "http", Handle: "loyalty-rules"},
		"tariff-changes": {Type: "push", Handle: "tariffChanges", Timeout: 5 * time.Second, Failures: 5, Cooldown: 30 * time.Second},
		"zone-rebalance": {Type: "broker", Handle: "rebalance", Timeout: 5 * time.Second, Failures: 5, Cooldown: 30 * time.Second},
	} {
		if got := policies[name]; got != want {
			test.Errorf("outbox policy %q = %+v, want %+v", name, got, want)
		}
	}
}

func TestGeneratedOutboxAttempts(test *testing.T) {
	service, err := NewService(platform.Dependencies{})
	if err != nil {
		test.Fatal(err)
	}
	if attempts := service.OutboxAttempts["tariff-changes"]; attempts != 8 {
		test.Errorf("tariff-changes attempt limit = %d, want 8", attempts)
	}
}

func TestGeneratedOutboxWorkers(test *testing.T) {
	service, err := NewService(platform.Dependencies{})
	if err != nil {
		test.Fatal(err)
	}
	for _, name := range []string{"tariff-changes", "zone-rebalance"} {
		if workers := service.OutboxWorkers[name]; workers != 2 {
			test.Errorf("%s worker limit = %d, want 2", name, workers)
		}
	}
}
