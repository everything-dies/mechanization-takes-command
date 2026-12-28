package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	ensurepilotlayers "github.com/fernandocamargo/contracts-experiment/service-contracts/features/ensure-pilot-layers"
	seedtarifftemplates "github.com/fernandocamargo/contracts-experiment/service-contracts/features/seed-tariff-templates"
	showtariff "github.com/fernandocamargo/contracts-experiment/service-contracts/features/show-tariff"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	experimentation "github.com/fernandocamargo/contracts-experiment/service-contracts/services/experimentation/client"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"golang.org/x/oauth2"
)

type startupConfig struct{}

func (startupConfig) FeatureEnabled(string) bool { return true }

func TestStartupConverges(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'west')`)
	database := postgres.New(pool)
	var mutex sync.Mutex
	var outside *experimentation.PilotLayer
	var creates, reads int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mutex.Lock()
		defer mutex.Unlock()
		writer.Header().Set("Content-Type", "application/json")
		if request.URL.Path != "/pilot-layers/pilot-layer" {
			http.NotFound(writer, request)
			return
		}
		switch request.Method {
		case http.MethodPut:
			creates++
			if outside != nil {
				writer.WriteHeader(http.StatusConflict)
				return
			}
			outside = new(experimentation.PilotLayer)
			if err := json.NewDecoder(request.Body).Decode(outside); err != nil {
				http.Error(writer, err.Error(), http.StatusBadRequest)
				return
			}
			writer.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(writer).Encode(outside)
		case http.MethodGet:
			reads++
			if outside == nil {
				http.NotFound(writer, request)
				return
			}
			_ = json.NewEncoder(writer).Encode(outside)
		default:
			writer.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()
	handle, handleErr := app.NewExperimentation(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "parking-token"}))
	if handleErr != nil {
		test.Fatal(handleErr)
	}
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "west"}, Config: startupConfig{}, Clock: fake.NewClock(), Store: database,
		Tenants: postgres.NewTenants(pool, platform.Deployment{Region: "west"}), Logger: &fake.Logger{}}
	start := func() {
		service, buildErr := factory.BuildWithServices(deps, app.Services{Experimentation: handle}, seedtarifftemplates.Mount, ensurepilotlayers.Mount, showtariff.Mount)
		if buildErr != nil {
			test.Fatal(buildErr)
		}
		if err := service.Start(test.Context()); err != nil {
			test.Fatal(err)
		}
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/missing", nil))
		if response.Code == http.StatusNotFound {
			test.Fatal("mounted route was not ready")
		}
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Fatal(err)
		}
	}
	start()
	if writeErr := database.Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		row, getErr := tables.Tariffs.Get(test.Context(), tx, "standard-template")
		if getErr != nil {
			return getErr
		}
		row.Name = "operator edit"
		_, putErr := tables.Tariffs.Put(test.Context(), tx, row, row.Version)
		return putErr
	}); writeErr != nil {
		test.Fatal(writeErr)
	}
	start()
	mutex.Lock()
	if outside == nil || creates != 2 || reads != 1 {
		mutex.Unlock()
		test.Fatalf("experimentation layer = %v, creates/reads = %d/%d, want layer, two creates and one read", outside, creates, reads)
	}
	outside.Revision = "operator edit"
	mutex.Unlock()
	service, err := factory.BuildWithServices(deps, app.Services{Experimentation: handle}, ensurepilotlayers.Mount)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "outside definition differs") {
		test.Fatalf("incompatible outside definition start error = %v", err)
	}
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon", ReadOnly: true}, func(tx platform.Tx) error {
		row, err := tables.Tariffs.Get(test.Context(), tx, "standard-template")
		if err == nil && (row.Name != "operator edit" || row.Version != 2) {
			test.Errorf("startup changed edited template: %+v", row)
		}
		return err
	}); err != nil {
		test.Fatal(err)
	}
}
