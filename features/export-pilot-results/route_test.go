package exportpilotresults

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestGeneratedExportRouteWritesFileHeaders(test *testing.T) {
	deps := platform.Dependencies{
		Store: postgres.New(storetest.New(test)), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"reader": {Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}}},
	}
	service, err := NewService(deps)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/pilot-results/export", nil)
	request.Header.Set("Authorization", "Bearer reader")
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "text/csv; charset=utf-8" ||
		response.Header().Get("Content-Disposition") != `attachment; filename=pilot-results-latest.csv` ||
		response.Header().Get("Content-Length") != "46" || response.Header().Get("X-Content-Type-Options") != "nosniff" ||
		!strings.HasPrefix(response.Body.String(), "zone_code,variant,occupancy_pct,revenue_cents\n") {
		test.Fatalf("generated export route = %d, headers=%v, body=%q", response.Code, response.Header(), response.Body)
	}
}
