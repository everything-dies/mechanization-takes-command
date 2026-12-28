package claimpilotcapacity_test

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/features/check"
	claimpilotcapacity "github.com/everything-dies/mechanization-takes-command/features/claim-pilot-capacity"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestTwoHundredFacilitiesClaimFiftyPilotPlaces(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	for _, city := range []string{"lisbon", "porto"} {
		check.Transaction(test, deps.Store, city, func(tx platform.Tx) error {
			_, err := tx.Put("price_pilots", "off-peak", claimpilotcapacity.Resource{Capacity: 50}, platform.Absent)
			return err
		})
	}
	service := check.Start(test, deps, claimpilotcapacity.NewService)
	ctx := test.Context()
	statuses := make(chan int, 200)
	begin := make(chan struct{})
	for index := range cap(statuses) {
		go func() {
			body := fmt.Sprintf(`{"facilityId":"garage-%d"}`, index)
			<-begin
			statuses <- check.Request(ctx, service, http.MethodPost, "/price-pilots/off-peak/claims", "officer", body).Code
		}()
	}
	close(begin)
	claimed := 0
	for range cap(statuses) {
		switch status := <-statuses; status {
		case http.StatusCreated:
			claimed++
		case http.StatusConflict:
		default:
			test.Errorf("claim returned %d", status)
		}
	}
	if claimed != 50 {
		test.Errorf("%d claims accepted", claimed)
	}
	for _, city := range []struct {
		name  string
		count int
	}{{"lisbon", 50}, {"porto", 0}} {
		check.Transaction(test, deps.Store, city.name, func(tx platform.Tx) error {
			var pilot claimpilotcapacity.Resource
			_, err := tx.Get("price_pilots", "off-peak", &pilot)
			if len(pilot.Facilities) != city.count {
				test.Errorf("%s stored %d claims, want %d", city.name, len(pilot.Facilities), city.count)
			}
			return err
		})
	}
}
