package showtariff_test

import (
	"net/http"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/features/check"
	showtariff "github.com/everything-dies/mechanization-takes-command/features/show-tariff"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestShowTariffReadsOnlyTheRequestedCity(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	check.Tariff(test, deps, "lisbon")
	service := check.Start(test, deps, showtariff.NewService)
	ctx := test.Context()
	response := check.Request(ctx, service, http.MethodGet, "/cities/lisbon/tariffs/central", "other-city", "")
	if response.Code != http.StatusOK || check.Decode[showtariff.Output](test, response).Name != "Central" {
		test.Fatalf("Lisbon tariff: %d %s", response.Code, response.Body)
	}
	response = check.Request(ctx, service, http.MethodGet, "/cities/porto/tariffs/central", "other-city", "")
	if response.Code != http.StatusNotFound {
		test.Fatalf("Porto tariff: %d %s", response.Code, response.Body)
	}
}
