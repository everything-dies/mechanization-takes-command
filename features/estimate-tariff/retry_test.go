package estimatetariff

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/oauth2"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

// declaredOptimizerAttempts reads the retry rule that the feature declares for the optimizer.
func declaredOptimizerAttempts(test *testing.T) int {
	test.Helper()
	raw, err := os.ReadFile("feature.json")
	if err != nil {
		test.Fatal(err)
	}
	var declaration struct {
		Calls map[string]struct {
			Attempts int `json:"attempts"`
		} `json:"calls"`
	}
	if err := json.Unmarshal(raw, &declaration); err != nil {
		test.Fatal(err)
	}
	return declaration.Calls["optimizer"].Attempts
}

func TestGeneratedAskRouteAttemptsFollowTheDeclaredRetryRule(test *testing.T) {
	declared := declaredOptimizerAttempts(test)
	if declared < 2 || declared == factory.DefaultPolicy("optimizer").Attempts {
		test.Fatalf("declared attempts = %d: the rule must retry and differ from the default of %d",
			declared, factory.DefaultPolicy("optimizer").Attempts)
	}
	for _, scenario := range []struct {
		name string
		// failures is how many answers fail before the optimizer answers well. A negative number means it never does.
		failures     int
		failure      int
		wantStatus   int
		wantAttempts int
	}{
		{name: "transient failure that lasts", failures: -1, failure: http.StatusServiceUnavailable, wantStatus: http.StatusServiceUnavailable, wantAttempts: declared},
		{name: "transient failure that passes", failures: declared - 1, failure: http.StatusServiceUnavailable, wantStatus: http.StatusOK, wantAttempts: declared},
		{name: "failure on the first attempt only", failures: 1, failure: http.StatusBadGateway, wantStatus: http.StatusOK, wantAttempts: 2},
		{name: "refusal is not retried", failures: -1, failure: http.StatusUnprocessableEntity, wantStatus: http.StatusUnprocessableEntity, wantAttempts: 1},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			var attempts atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				count := int(attempts.Add(1))
				if scenario.failures < 0 || count <= scenario.failures {
					writer.WriteHeader(scenario.failure)
					return
				}
				writer.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(writer, `{"revenue":12.5,"occupancy":0.8}`)
			}))
			defer upstream.Close()
			handle, err := app.NewOptimizer(upstream.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
			if err != nil {
				test.Fatal(err)
			}
			deps := platform.Dependencies{Store: &askStore{}, Logger: &fake.Logger{}, Tokens: fake.Tokens{
				"valid": {UserID: "operator", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
			}}
			service, err := factory.BuildWithServices(deps, app.Services{Optimizer: handle}, Mount)
			if err != nil {
				test.Fatal(err)
			}
			if err := service.Start(test.Context()); err != nil {
				test.Fatal(err)
			}
			defer func() {
				if err := service.Stop(test.Context()); err != nil {
					test.Error(err)
				}
			}()
			request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/tariffs/t-1/estimate", strings.NewReader(`{"facilityId":"central","days":7}`))
			request.Header.Set("Authorization", "Bearer valid")
			response := httptest.NewRecorder()
			service.HTTP.ServeHTTP(response, request)
			if response.Code != scenario.wantStatus {
				test.Fatalf("status = %d, want %d, body %s", response.Code, scenario.wantStatus, response.Body)
			}
			if got := int(attempts.Load()); got != scenario.wantAttempts {
				test.Fatalf("outside attempts = %d, want %d (the declared rule allows %d)", got, scenario.wantAttempts, declared)
			}
		})
	}
}
