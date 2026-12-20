package service

import (
	"slices"
	"testing"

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

func TestGeneratedOutboxAttempts(test *testing.T) {
	service, err := NewService(platform.Dependencies{})
	if err != nil {
		test.Fatal(err)
	}
	if attempts := service.OutboxAttempts["tariff-changes"]; attempts != 8 {
		test.Errorf("tariff-changes attempt limit = %d, want 8", attempts)
	}
}
