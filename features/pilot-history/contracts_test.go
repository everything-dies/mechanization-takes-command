package pilothistory_test

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilothistory "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-history"
	showpilothistory "github.com/fernandocamargo/contracts-experiment/service-contracts/features/show-pilot-history"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestMain(tests *testing.M) { storetest.Run(tests) }

func TestPilotHistoryAppliesEventsOnceAndInSequence(test *testing.T) {
	deps := check.ConsumerDependencies(storetest.New(test))
	const topic = "pilot.promotion-history"
	deps.Queue = &fake.Queue{Topics: map[string]bool{topic: true}}
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return app.Build(deps, pilothistory.Mount, showpilothistory.Mount)
	})
	ctx := test.Context()
	deliver := func(index int, event parking.HistoryEvent) {
		test.Helper()
		message := platform.Message{
			Topic: topic, Tenant: "lisbon", ID: fmt.Sprintf("message-%d", index), Body: check.Body(test, event),
		}
		if err := check.Deliver(ctx, service, message); err != nil {
			test.Fatal(err)
		}
	}
	const path = "/price-pilots/off-peak/history"
	for index, event := range []parking.HistoryEvent{
		{PilotID: "off-peak", Officer: "ana", Sequence: 2, Promotion: parking.Promotion{ID: "first", Status: "active", Contribution: 50}},
		{PilotID: "off-peak", Officer: "ana", Sequence: 1, Promotion: parking.Promotion{ID: "first", Status: "proposed", Contribution: 50}},
		{PilotID: "off-peak", Officer: "ana", Sequence: 2, Promotion: parking.Promotion{ID: "first", Status: "active", Contribution: 50}},
		{PilotID: "off-peak", Officer: "ana", Sequence: 4, Promotion: parking.Promotion{ID: "second", Status: "proposed", Contribution: 20}},
	} {
		deliver(index, event)
	}
	response := check.Request(ctx, service, http.MethodGet, path, "officer", "")
	view := check.Decode[showpilothistory.Output](test, response)
	if response.Code != http.StatusOK || len(view.Promotions) != 1 || view.Promotions[0].Status != "active" {
		test.Fatalf("before sequence 3: %d %s", response.Code, response.Body)
	}
	deliver(9, parking.HistoryEvent{
		PilotID: "off-peak", Officer: "ana", Sequence: 3, Promotion: parking.Promotion{ID: "first", Status: "ended", Contribution: 50},
	})
	response = check.Request(ctx, service, http.MethodGet, path, "officer", "")
	view = check.Decode[showpilothistory.Output](test, response)
	if len(view.Promotions) != 2 || view.Promotions[0].Status != "ended" || view.Promotions[1].ID != "second" {
		test.Fatalf("after sequence 3: %d %s", response.Code, response.Body)
	}
	if response := check.Request(ctx, service, http.MethodGet, path, "colleague", ""); response.Code != http.StatusForbidden {
		test.Fatalf("another officer: %d", response.Code)
	}
	if response := check.Request(ctx, service, http.MethodGet, path, "other-city", ""); response.Code != http.StatusNotFound {
		test.Fatalf("another city: %d", response.Code)
	}
}
