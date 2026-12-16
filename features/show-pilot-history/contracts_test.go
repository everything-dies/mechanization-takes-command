package showpilothistory_test

import (
	"net/http"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	showpilothistory "github.com/fernandocamargo/contracts-experiment/service-contracts/features/show-pilot-history"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestMain(tests *testing.M) { storetest.Run(tests) }

func TestPilotHistoryAddsTheOptionalActiveCount(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		return factory.Project(tx, "pilot_history", factory.Event{Key: "off-peak", Sequence: 1},
			func(_ parking.PilotHistory, _ factory.Event) (parking.PilotHistory, error) {
				return parking.PilotHistory{Officer: "ana", Promotions: []parking.Promotion{
					{ID: "first", Status: "active"}, {ID: "second", Status: "ended"},
				}}, nil
			})
	})
	service := check.Start(test, deps, showpilothistory.NewService)
	response := check.Request(test.Context(), service, http.MethodGet, "/price-pilots/off-peak/history", "officer", "")
	history := check.Decode[showpilothistory.Output](test, response)
	if response.Code != http.StatusOK || len(history.Promotions) != 2 || history.ActiveCount == nil || *history.ActiveCount != 1 {
		test.Fatalf("optional summary: %d %s", response.Code, response.Body)
	}
}
