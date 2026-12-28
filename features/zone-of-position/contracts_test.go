package zoneofposition_test

import (
	"net/http"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/features/check"
	zoneofposition "github.com/everything-dies/mechanization-takes-command/features/zone-of-position"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestZoneOfPositionInTheRequestedCity(test *testing.T) {
	dependencies := check.Dependencies(storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary) VALUES
		('lisbon', 'central', 'Central', ST_Multi(ST_MakeEnvelope(10, 20, 12, 22, 4326))),
		('porto', 'other', 'Other', ST_Multi(ST_MakeEnvelope(0, 0, 2, 2, 4326)))`))
	service := check.Start(test, dependencies, zoneofposition.NewService)
	for _, fixture := range []struct {
		body   string
		status int
	}{
		{`{"lon":11,"lat":21}`, http.StatusOK},
		{`{"lon":10,"lat":21}`, http.StatusOK},
		{`{"lon":1,"lat":1}`, http.StatusNotFound},
		{`{"lon":181,"lat":21}`, http.StatusBadRequest},
		{`{"lon":11}`, http.StatusBadRequest},
	} {
		response := check.Request(test.Context(), service, http.MethodPost, "/cities/lisbon/zone-of-position", "other-city", fixture.body)
		if response.Code != fixture.status {
			test.Fatalf("%s returned %d, want %d: %s", fixture.body, response.Code, fixture.status, response.Body)
		}
		if response.Code == http.StatusOK {
			if output := check.Decode[zoneofposition.Output](test, response); output.Zone != "central" {
				test.Errorf("zone = %q", output.Zone)
			}
		}
	}
}
