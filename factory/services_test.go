package factory_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"golang.org/x/oauth2"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	client "github.com/fernandocamargo/contracts-experiment/service-contracts/services/optimizer/client"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestEnvExcludesOutsideServices(test *testing.T) {
	env := reflect.TypeFor[factory.Env]()
	if _, ok := env.FieldByName("Services"); ok {
		test.Error("transactional Env exposes Services")
	}
	for _, field := range reflect.VisibleFields(reflect.TypeFor[app.Services]()) {
		if field.IsExported() && field.Name != "Clock" {
			if _, ok := env.FieldByName(field.Name); ok {
				test.Errorf("transactional factory.Env exposes %s", field.Name)
			}
		}
	}
}

func TestOptimizerMapsEveryHTTPErrorClass(test *testing.T) {
	cases := []struct {
		status int
		want   error
	}{
		{http.StatusBadRequest, platform.ErrRejected},
		{http.StatusUnauthorized, platform.ErrRejected},
		{http.StatusForbidden, platform.ErrRejected},
		{http.StatusNotFound, platform.ErrNotFound},
		{http.StatusRequestTimeout, platform.ErrTimeout},
		{http.StatusConflict, platform.ErrConflict},
		{http.StatusUnprocessableEntity, platform.ErrRejected},
		{http.StatusTooManyRequests, platform.ErrUnavailable},
		{http.StatusInternalServerError, platform.ErrUnavailable},
		{http.StatusBadGateway, platform.ErrUnavailable},
		{http.StatusServiceUnavailable, platform.ErrUnavailable},
		{http.StatusGatewayTimeout, platform.ErrTimeout},
	}
	for _, testCase := range cases {
		test.Run(strconv.Itoa(testCase.status), func(test *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(testCase.status)
			}))
			defer server.Close()
			handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
			if err != nil {
				test.Fatal(err)
			}
			_, err = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
			if !errors.Is(err, testCase.want) {
				test.Fatalf("status %d mapped to %v, want %v", testCase.status, err, testCase.want)
			}
		})
	}
}

func TestOptimizerMapsAConnectionFailure(test *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	url := server.URL
	server.Close()
	handle, err := app.NewOptimizer(url, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	_, err = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if !errors.Is(err, platform.ErrUnavailable) {
		test.Fatalf("connection failure mapped to %v", err)
	}
}

func TestOptimizerSendsItsAudienceToken(test *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if got := request.Header.Get("Authorization"); got != "Bearer fixture-token" {
			test.Errorf("authorization header=%q", got)
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(writer, `{"revenue":12.5,"occupancy":0.8}`)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	if _, err := handle.EstimateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1}); err != nil {
		test.Fatal(err)
	}
}

type rotatingCredentials struct{ requests atomic.Int32 }

func (credentials *rotatingCredentials) For(string) oauth2.TokenSource {
	return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: fmt.Sprintf("credential-%d", credentials.requests.Add(1))})
}

func TestOptimizerRefreshesCredentialsOnceAfterUnauthorized(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		if request.Header.Get("Authorization") != "Bearer credential-2" {
			test.Errorf("refreshed authorization header was not used")
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(writer, `{"revenue":12.5,"occupancy":0.8}`)
	}))
	defer server.Close()
	tokens := &rotatingCredentials{}
	handle, err := app.NewOptimizer(server.URL, tokens)
	if err != nil {
		test.Fatal(err)
	}
	if _, err := handle.EstimateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1}); err != nil {
		test.Fatal(err)
	}
	if requests.Load() != 2 || tokens.requests.Load() != 2 {
		test.Fatalf("service requests=%d, credential sources=%d", requests.Load(), tokens.requests.Load())
	}
}

func TestOptimizerDoesNotReplayNonRepeatableUnauthorizedCall(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		if request.Header.Get("Authorization") != "Bearer credential-2" {
			test.Errorf("second call authorization=%q", request.Header.Get("Authorization"))
		}
		writer.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	tokens := &rotatingCredentials{}
	handle, err := app.NewOptimizer(server.URL, tokens)
	if err != nil {
		test.Fatal(err)
	}
	_, err = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if !errors.Is(err, platform.ErrRejected) || requests.Load() != 1 {
		test.Fatalf("non-repeatable unauthorized call error=%v, requests=%d", err, requests.Load())
	}
	if _, err := handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1}); err != nil {
		test.Fatal(err)
	}
	if requests.Load() != 2 || tokens.requests.Load() != 2 {
		test.Fatalf("next call requests=%d, credential sources=%d", requests.Load(), tokens.requests.Load())
	}
}

func TestOptimizerDoesNotForwardCredentialsAcrossRedirectOrigins(test *testing.T) {
	var redirected atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		writer.WriteHeader(http.StatusOK)
	}))
	defer other.Close()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, other.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	_, _ = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if redirected.Load() != 0 {
		test.Fatalf("cross-origin redirect received credentials %d times", redirected.Load())
	}
}

func TestOptimizerDoesNotReplayNonRepeatableCallOnSameOriginRedirect(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.Header().Set("Location", "/again")
		writer.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	_, _ = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if requests.Load() != 1 {
		test.Fatalf("non-repeatable redirect sent %d requests", requests.Load())
	}
}

func TestServiceHTTPClientWithoutCredentialsStopsNonRepeatableRedirect(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.Header().Set("Location", "/again")
		writer.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	request, err := http.NewRequestWithContext(test.Context(), http.MethodPost, server.URL, strings.NewReader("body"))
	if err != nil {
		test.Fatal(err)
	}
	response, err := factory.NewOutsideHTTPClient().Do(request)
	if err != nil {
		test.Fatal(err)
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			test.Error(err)
		}
	}()
	if requests.Load() != 1 || response.StatusCode != http.StatusTemporaryRedirect {
		test.Fatalf("requests=%d, response=%d", requests.Load(), response.StatusCode)
	}
}

func TestWarehouseWithoutAudienceBoundsRepeatableRedirects(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.Header().Set("Location", "/occupancy/central")
		writer.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	handle, err := app.NewWarehouse(server.URL)
	if err != nil {
		test.Fatal(err)
	}
	handle = handle.WithWarehousePolicy(factory.Policy{Attempts: 1})
	_, err = handle.GetOccupancy(test.Context(), "central")
	if err == nil || requests.Load() != 11 {
		test.Fatalf("error=%v, requests=%d; want 10 redirects", err, requests.Load())
	}
}

func TestOptimizerPolicyOverrideChangesBreakerThreshold(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	service := handle.WithOptimizerPolicy(factory.Policy{Attempts: 3, Base: time.Millisecond, Max: time.Millisecond, Failures: 1, Cooldown: time.Minute})
	request := &client.EstimateRequest{FacilityId: "central", Days: 1}
	_, _ = service.EstimateRates(context.Background(), request)
	_, err = service.EstimateRates(context.Background(), request)
	if !errors.Is(err, factory.ErrBreakerOpen) || requests.Load() != 1 {
		test.Fatalf("overridden breaker error=%v, requests=%d", err, requests.Load())
	}
}

func TestEqualFeatureOverridesShareTheDependencyBreaker(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	policy := factory.Policy{Attempts: 1, Failures: 1, Cooldown: time.Minute}
	first, second := handle.WithOptimizerPolicy(policy), handle.WithOptimizerPolicy(policy)
	request := &client.EstimateRequest{FacilityId: "central", Days: 1}
	_, _ = first.EstimateRates(context.Background(), request)
	if _, err := second.EstimateRates(context.Background(), request); !errors.Is(err, factory.ErrBreakerOpen) || requests.Load() != 1 {
		test.Fatalf("second feature error=%v, requests=%d", err, requests.Load())
	}
}

func TestWarehouseUsesTheGeneratedServicePolicyWrapper(test *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/occupancy/central" {
			test.Errorf("warehouse path=%q", request.URL.Path)
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(writer, `{"occupied_spaces":7,"capacity":20}`)
	}))
	defer server.Close()
	handle, err := app.NewWarehouse(server.URL)
	if err != nil {
		test.Fatal(err)
	}
	services := (app.Services{Warehouse: handle}).WithPolicies(map[string]factory.Policy{"warehouse": {Attempts: 1, Timeout: 2 * time.Second}})
	if services.Warehouse.Policy().Attempts != 1 || services.Warehouse.Policy().Timeout != 2*time.Second || services.Warehouse.Policy().Dependency != "warehouse" {
		test.Fatalf("warehouse policy = %+v", services.Warehouse.Policy())
	}
	result, err := services.Warehouse.GetOccupancy(context.Background(), "central")
	if err != nil || result.OccupiedSpaces != 7 || result.Capacity != 20 {
		test.Fatalf("warehouse occupancy=%+v, error=%v", result, err)
	}
}

func TestFeatureCallsOverrideTheGeneratedServicePolicy(test *testing.T) {
	handle, err := app.NewOptimizer("http://localhost", platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	services := (app.Services{Optimizer: handle}).WithPolicies(map[string]factory.Policy{"optimizer": {Attempts: 1, Timeout: 2 * time.Second}})
	policy := services.Optimizer.Policy()
	if policy.Attempts != 1 || policy.Timeout != 2*time.Second || policy.Base != 10*time.Millisecond {
		test.Fatalf("feature policy override = %+v", policy)
	}
}

func TestRateOptimizerRetriesWithoutChangingParkingState(test *testing.T) {
	var requests atomic.Int32
	var traceID atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		traceID.Store(request.Header.Get(platform.TraceHeader))
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if requests.Load() > 2 {
			writer.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(writer, `{"revenue":12.5,"occupancy":0.8}`)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	service, pool := rateParkingRoute(test, handle)
	rate := func(id, want string) {
		test.Helper()
		ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
		defer cancel()
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/cities/lisbon/rates", strings.NewReader(`{"id":"`+id+`"}`))
		request.Header.Set("Authorization", "Bearer clerk")
		request.Header.Set(platform.TraceHeader, "parking-request-7")
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		if response.Code != http.StatusAccepted {
			test.Fatalf("submission=%d, body=%s", response.Code, response.Body)
		}
		location := response.Header().Get("Location")
		for ctx.Err() == nil {
			request = httptest.NewRequestWithContext(ctx, http.MethodGet, location, nil)
			request.Header.Set("Authorization", "Bearer clerk")
			response = httptest.NewRecorder()
			service.HTTP.ServeHTTP(response, request)
			var status platform.Status
			if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &status) != nil {
				test.Fatalf("status=%d, body=%s", response.Code, response.Body)
			}
			if status.FinishedAt != nil {
				if status.State != want || want == "failed" && (status.Error == nil || status.Error.Code != "refused") {
					test.Fatalf("unexpected operation status: %s", response.Body)
				}
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		test.Fatal(ctx.Err())
	}
	rate("central", "succeeded")
	if requests.Load() != 2 || traceID.Load() != "parking-request-7" {
		test.Fatalf("requests=%d, trace=%v", requests.Load(), traceID.Load())
	}
	var tariff tables.Tariff
	if err := postgres.New(pool).Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon", ReadOnly: true}, func(tx platform.Tx) error {
		var err error
		tariff, err = tables.Tariffs.Get(test.Context(), tx, "central")
		return err
	}); err != nil || tariff.ID != "central" {
		test.Fatalf("committed tariff=%+v, error=%v", tariff, err)
	}
	if messages := factory.OutboxMessages(test, pool, "tariff.rated"); len(messages) != 1 {
		test.Fatalf("successful route outbox events=%d, want 1", len(messages))
	}
	rate("failed", "failed")
	if err := postgres.New(pool).Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon", ReadOnly: true}, func(tx platform.Tx) error {
		_, err := tables.Tariffs.Get(test.Context(), tx, "failed")
		if !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("failed outside call committed a tariff: %w", err)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	if messages := factory.OutboxMessages(test, pool, "tariff.rated"); len(messages) != 1 || requests.Load() != 3 {
		test.Fatalf("failed route requests=%d, outbox events=%d", requests.Load(), len(messages))
	}
}

func TestSingleAttemptRateUpdateMakesOneTransportRequest(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	_, err = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if !errors.Is(err, platform.ErrUnavailable) || requests.Load() != 1 {
		test.Fatalf("error=%v, requests=%d", err, requests.Load())
	}
}

func TestServiceTransportDoesNotRetryAnIdempotentRequest(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		connection, _, err := writer.(http.Hijacker).Hijack()
		if err != nil {
			test.Error(err)
			return
		}
		_ = connection.Close()
	}))
	defer server.Close()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL, strings.NewReader("{}"))
	if err != nil {
		test.Fatal(err)
	}
	request.Header.Set("Idempotency-Key", "parking-change-1")
	response, err := factory.NewOutsideHTTPClient().Do(request)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil && !errors.Is(err, io.EOF) {
		test.Fatal(err)
	}
	if requests.Load() != 1 {
		test.Fatalf("transport made %d attempts for an idempotent request", requests.Load())
	}
}

func TestOptionalRateEstimateDegradesAndRequiredPriceFails(test *testing.T) {
	var unavailable atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if unavailable.Load() {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(writer, `{"revenue":12.5,"occupancy":0.8}`)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	service, pool := rateEstimateRoutes(test, handle, false)
	optional := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/central/optional", nil)
	optional.Header.Set("Authorization", "Bearer clerk")
	optionalResponse := httptest.NewRecorder()
	service.HTTP.ServeHTTP(optionalResponse, optional)
	var optionalAnswer struct {
		Price    *int    `json:"price"`
		Degraded bool    `json:"degraded"`
		Revenue  float64 `json:"revenue"`
	}
	if err := json.Unmarshal(optionalResponse.Body.Bytes(), &optionalAnswer); err != nil {
		test.Fatal(err)
	}
	if optionalResponse.Code != http.StatusOK || optionalAnswer.Degraded || optionalAnswer.Price == nil || *optionalAnswer.Price != 12 || optionalAnswer.Revenue != 12.5 {
		test.Fatalf("complete optional=%d %s", optionalResponse.Code, optionalResponse.Body)
	}
	unavailable.Store(true)
	optional = httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/central/optional", nil)
	optional.Header.Set("Authorization", "Bearer clerk")
	optionalResponse = httptest.NewRecorder()
	service.HTTP.ServeHTTP(optionalResponse, optional)
	required := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/central/required", nil)
	required.Header.Set("Authorization", "Bearer clerk")
	requiredResponse := httptest.NewRecorder()
	service.HTTP.ServeHTTP(requiredResponse, required)
	var degradedAnswer struct {
		Price    *int    `json:"price"`
		Degraded bool    `json:"degraded"`
		Revenue  float64 `json:"revenue"`
	}
	if err := json.Unmarshal(optionalResponse.Body.Bytes(), &degradedAnswer); err != nil {
		test.Fatal(err)
	}
	if optionalResponse.Code != http.StatusOK || !degradedAnswer.Degraded || degradedAnswer.Price == nil || *degradedAnswer.Price != 12 || requiredResponse.Code != http.StatusServiceUnavailable || len(factory.OutboxMessages(test, pool, "tariff.rated")) != 0 {
		test.Fatalf("optional=%d %s, required=%d %s", optionalResponse.Code, optionalResponse.Body, requiredResponse.Code, requiredResponse.Body)
	}
}

func TestRateOptimizerBreakerOpensAndFailsFast(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	service, pool := rateEstimateRoutes(test, handle, false)
	for range 3 {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/central/required", nil)
		request.Header.Set("Authorization", "Bearer clerk")
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		if response.Code != http.StatusServiceUnavailable {
			test.Fatalf("breaker route status=%d, body=%s", response.Code, response.Body)
		}
	}
	before := requests.Load()
	request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/central/required", nil)
	request.Header.Set("Authorization", "Bearer clerk")
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable || requests.Load() != before || len(factory.OutboxMessages(test, pool, "tariff.rated")) != 0 {
		test.Fatalf("open breaker route=%d, requests %d -> %d", response.Code, before, requests.Load())
	}
}

type parkingRateInput struct {
	ID string `json:"id"`
}
type estimateOutput struct {
	Price   int     `json:"price"`
	Revenue float64 `json:"revenue,omitempty"`
}

func rateParkingRoute(test *testing.T, optimizer *app.Optimizer) (factory.Service, *pgxpool.Pool) {
	test.Helper()
	pool := storetest.New(test)
	dependencies := platform.Dependencies{Store: postgres.New(pool), Clock: fake.NewClock(), Logger: &fake.Logger{},
		Deployment: platform.Deployment{Region: "eu-central"}, Operations: postgres.Operations{}, Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true}),
		Tokens: fake.Tokens{"clerk": {UserID: "clerk", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read", "write"}}}}}
	service, err := factory.BuildWithServices(dependencies, app.Services{Optimizer: optimizer}, func(runtime *factory.Runtime, service *factory.Service, services app.Services) error {
		service.FeatureEvents["rate-tariff"] = []string{"tariff.rated"}
		return factory.Serve(runtime, service, factory.Endpoint[parkingRateInput, struct{}, struct{}]{
			Name: "rate-tariff", Route: "POST /cities/{city}/rates", Tenant: factory.TenantSource{From: "path", Param: "city"}, Permission: "write",
			Capacity: &factory.Capacity{Waiting: 1, Workers: 1},
			Tracked:  &factory.TrackedSettings{Route: "GET /cities/{city}/rates/{operation}", Attempts: 1, Timeout: time.Minute, Retain: time.Hour},
			Validate: func(parkingRateInput) error { return nil }, Authorize: func(platform.Identity, struct{}, parkingRateInput) error { return nil },
			Prepare: factory.PrepareWork(services, func(ctx context.Context, services app.Services, input parkingRateInput) (float64, error) {
				result, err := services.Optimizer.EstimateRates(ctx, &client.EstimateRequest{FacilityId: input.ID, Days: 1})
				if err != nil {
					return 0, err
				}
				return result.(*client.EstimateResponse).Revenue, nil
			}, func(ctx context.Context, env factory.Env, input parkingRateInput, revenue float64) error {
				row := tables.Tariff{ID: input.ID, Name: "Central", Status: "draft"}
				row.UpdatedAt.Time, row.UpdatedAt.Valid = env.Clock.Now(), true
				if _, err := tables.Tariffs.Put(ctx, env.Tx, row, platform.Absent); err != nil {
					return err
				}
				return env.Publish("tariff.rated", map[string]any{"tariff": input.ID, "revenue": revenue})
			}),
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	factory.StartTestService(test, service)
	return service, pool
}

func rateEstimateRoutes(test *testing.T, optimizer *app.Optimizer, refuseRetry bool) (factory.Service, *pgxpool.Pool) {
	test.Helper()
	pool := storetest.New(test)
	dependencies := platform.Dependencies{Store: postgres.New(pool), Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"clerk": {Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}}}}
	service, err := factory.BuildWithServices(dependencies, app.Services{Optimizer: optimizer}, func(runtime *factory.Runtime, service *factory.Service, handles app.Services) error {
		mount := func(name, route string, optional bool) error {
			endpoint := factory.Endpoint[parkingRateInput, struct{}, estimateOutput]{
				Name: name, Route: route, Tenant: factory.TenantSource{From: "path", Param: "city"}, Permission: "read",
				Bind: func(input *parkingRateInput, request *http.Request) error {
					input.ID = factory.Text(request, "id", "")
					return nil
				},
				Validate: func(parkingRateInput) error { return nil }, Authorize: func(platform.Identity, struct{}, parkingRateInput) error { return nil },
				Steps: func(context.Context, factory.Env, struct{}, parkingRateInput) (estimateOutput, error) {
					return estimateOutput{Price: 12}, nil
				},
			}
			if refuseRetry {
				endpoint.Transient = func(error) bool { return false }
			}
			services := handles.WithTransient(endpoint.Transient)
			if optional {
				endpoint.Optional = func(ctx context.Context, _ struct{}, input parkingRateInput, output *estimateOutput) error {
					result, err := services.Optimizer.EstimateRates(ctx, &client.EstimateRequest{FacilityId: input.ID, Days: 1})
					if err != nil {
						return err
					}
					output.Revenue = result.(*client.EstimateResponse).Revenue
					return nil
				}
			} else {
				return factory.Ask(runtime, service, factory.AskEndpoint[parkingRateInput, estimateOutput]{
					Name: name, Route: route, Tenant: endpoint.Tenant, Permission: "read",
					Bind: endpoint.Bind, Validate: endpoint.Validate,
					Authorize: func(platform.Identity, parkingRateInput) error { return nil },
					Ask: func(ctx context.Context, input parkingRateInput) (estimateOutput, error) {
						_, err := services.Optimizer.EstimateRates(ctx, &client.EstimateRequest{FacilityId: input.ID, Days: 1})
						return estimateOutput{Price: 12}, err
					},
				})
			}
			return factory.Serve(runtime, service, endpoint)
		}
		return errors.Join(mount("optional-rate-estimate", "GET /cities/{city}/tariffs/{id}/optional", true),
			mount("required-rate-price", "GET /cities/{city}/tariffs/{id}/required", false))
	})
	if err != nil {
		test.Fatal(err)
	}
	factory.StartTestService(test, service)
	return service, pool
}

func TestFeatureTransientRuleRefusesA503Retry(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := app.NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	service, _ := rateEstimateRoutes(test, handle, true)
	request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/cities/lisbon/tariffs/central/required", nil)
	request.Header.Set("Authorization", "Bearer clerk")
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable || requests.Load() != 1 {
		test.Fatalf("response=%d, outside requests=%d", response.Code, requests.Load())
	}
}

func TestEnsureAcceptsOnlyAnIdenticalOutsideDefinition(test *testing.T) {
	createConflict := func(context.Context, string) error { return platform.ErrConflict }
	read := func(value string) func(context.Context, string) (string, error) {
		return func(_ context.Context, desired string) (string, error) {
			if desired != "v1" {
				test.Errorf("read definition = %q, want v1", desired)
			}
			return value, nil
		}
	}
	if err := factory.Ensure(context.Background(), "v1", createConflict, read("v1"), func(actual, desired string) bool { return actual == desired }); err != nil {
		test.Fatalf("same outside definition: %v", err)
	}
	if err := factory.Ensure(context.Background(), "v1", createConflict, read("v2"), func(actual, desired string) bool { return actual == desired }); !errors.Is(err, platform.ErrConflict) {
		test.Fatalf("different outside definition: %v", err)
	}
}

func TestFailsafeRetryTimingRunsUnderSynctest(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		started := time.Now()
		calls := 0
		policy := factory.Policy{Dependency: "optimizer-timing", Attempts: 2, Base: time.Second, Max: time.Second, Timeout: 3 * time.Second, Failures: 3, Cooldown: time.Second}
		result, err := factory.RunService(context.Background(), policy, factory.NewBreaker(policy.Failures, policy.Cooldown), true, func(context.Context) (string, error) {
			calls++
			if calls == 1 {
				return "", platform.ErrUnavailable
			}
			return "ok", nil
		})
		elapsed := time.Since(started)
		if err != nil || result != "ok" || calls != 2 || elapsed < 500*time.Millisecond || elapsed > 1500*time.Millisecond {
			test.Fatalf("result=%q, calls=%d, elapsed=%s, error=%v", result, calls, elapsed, err)
		}
		timeoutPolicy := policy
		timeoutPolicy.Dependency = "optimizer-timeout"
		timeoutPolicy.Timeout = time.Second
		timeoutCalls := 0
		result, err = factory.RunService(context.Background(), timeoutPolicy, factory.NewBreaker(3, time.Second), true, func(ctx context.Context) (string, error) {
			timeoutCalls++
			if timeoutCalls == 1 {
				<-ctx.Done()
				return "", ctx.Err()
			}
			return "ok", nil
		})
		if err != nil || result != "ok" || timeoutCalls != 2 {
			test.Fatalf("timeout retry result=%q, calls=%d, error=%v", result, timeoutCalls, err)
		}
	})
}
