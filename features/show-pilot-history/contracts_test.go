package showpilothistory_test

import (
	"net/http"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/features/check"
	showpilothistory "github.com/everything-dies/mechanization-takes-command/features/show-pilot-history"
	"github.com/everything-dies/mechanization-takes-command/lib/parking"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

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
