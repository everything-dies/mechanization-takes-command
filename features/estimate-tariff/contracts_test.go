package estimatetariff

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/oauth2"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type askStore struct {
	platform.Store
	transactions atomic.Int32
}

func (store *askStore) Transaction(context.Context, platform.TxOptions, func(platform.Tx) error) error {
	store.transactions.Add(1)
	return errors.New("ask opened a store transaction")
}

func TestAskForwardsAndNeverStartsAStoreTransaction(test *testing.T) {
	for _, scenario := range []struct {
		name          string
		serviceStatus int
		wantStatus    int
		openBreaker   bool
	}{
		{name: "success", serviceStatus: http.StatusOK, wantStatus: http.StatusOK},
		{name: "refused", serviceStatus: http.StatusUnprocessableEntity, wantStatus: http.StatusUnprocessableEntity},
		{name: "breaker open", serviceStatus: http.StatusServiceUnavailable, wantStatus: http.StatusServiceUnavailable, openBreaker: true},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			var attempts atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				attempts.Add(1)
				if scenario.serviceStatus != http.StatusOK {
					writer.WriteHeader(scenario.serviceStatus)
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
			store := &askStore{}
			deps := platform.Dependencies{Store: store, Logger: &fake.Logger{}, Tokens: fake.Tokens{"valid": {UserID: "operator", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}}}}
			service, err := factory.BuildWithServices(deps, app.Services{Optimizer: handle}, Mount)
			if err != nil {
				test.Fatal(err)
			}
			if err := service.Start(context.Background()); err != nil {
				test.Fatal(err)
			}
			defer func() {
				if err := service.Stop(context.Background()); err != nil {
					test.Error(err)
				}
			}()
			if scenario.openBreaker {
				for range 5 {
					request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/tariffs/t-1/estimate", strings.NewReader(`{"facilityId":"central","days":7}`))
					request.Header.Set("Authorization", "Bearer valid")
					response := httptest.NewRecorder()
					service.HTTP.ServeHTTP(response, request)
				}
			}
			request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/tariffs/t-1/estimate", strings.NewReader(`{"facilityId":"central","days":7}`))
			request.Header.Set("Authorization", "Bearer valid")
			response := httptest.NewRecorder()
			service.HTTP.ServeHTTP(response, request)
			if response.Code != scenario.wantStatus {
				test.Fatalf("status=%d body=%s", response.Code, response.Body)
			}
			if store.transactions.Load() != 0 {
				test.Fatalf("store transaction count=%d", store.transactions.Load())
			}
			if scenario.name == "success" && !strings.Contains(response.Body.String(), `"revenue":12.5`) {
				test.Fatalf("body=%s", response.Body)
			}
			if scenario.openBreaker && attempts.Load() != 5 {
				test.Fatalf("upstream attempts=%d, want five before open breaker", attempts.Load())
			}
		})
	}
}
