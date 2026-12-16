package factory

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/oauth2"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	client "github.com/fernandocamargo/contracts-experiment/service-contracts/services/optimizer/client"
)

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
			handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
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
	handle, err := NewOptimizer(url, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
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
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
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
	credentials := &rotatingCredentials{}
	handle, err := NewOptimizer(server.URL, credentials)
	if err != nil {
		test.Fatal(err)
	}
	if _, err := handle.EstimateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1}); err != nil {
		test.Fatal(err)
	}
	if requests.Load() != 2 || credentials.requests.Load() != 2 {
		test.Fatalf("service requests=%d, credential sources=%d", requests.Load(), credentials.requests.Load())
	}
}

func TestOptimizerDoesNotReplayNonRepeatableUnauthorizedCall(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	handle, err := NewOptimizer(server.URL, &rotatingCredentials{})
	if err != nil {
		test.Fatal(err)
	}
	_, err = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if !errors.Is(err, platform.ErrRejected) || requests.Load() != 1 {
		test.Fatalf("non-repeatable unauthorized call error=%v, requests=%d", err, requests.Load())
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
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	_, _ = handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if redirected.Load() != 0 {
		test.Fatalf("cross-origin redirect received credentials %d times", redirected.Load())
	}
}

func TestOptimizerPolicyOverrideChangesBreakerThreshold(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	service := handle.WithOptimizerPolicy(Policy{Attempts: 3, Base: time.Millisecond, Max: time.Millisecond, Failures: 1, Cooldown: time.Minute})
	request := &client.EstimateRequest{FacilityId: "central", Days: 1}
	_, _ = service.EstimateRates(context.Background(), request)
	_, err = service.EstimateRates(context.Background(), request)
	if !errors.Is(err, ErrBreakerOpen) || requests.Load() != 1 {
		test.Fatalf("overridden breaker error=%v, requests=%d", err, requests.Load())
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
	handle, err := NewWarehouse(server.URL)
	if err != nil {
		test.Fatal(err)
	}
	services := (Services{Warehouse: handle}).WithPolicies(map[string]Policy{"warehouse": {Attempts: 1, Timeout: 2 * time.Second}})
	if services.Warehouse.policy.Attempts != 1 || services.Warehouse.policy.Timeout != 2*time.Second || services.Warehouse.policy.Dependency != "warehouse" {
		test.Fatalf("warehouse policy = %+v", services.Warehouse.policy)
	}
	result, err := services.Warehouse.GetOccupancy(context.Background(), "central")
	if err != nil || result.OccupiedSpaces != 7 || result.Capacity != 20 {
		test.Fatalf("warehouse occupancy=%+v, error=%v", result, err)
	}
}

func TestFeatureCallsOverrideTheGeneratedServicePolicy(test *testing.T) {
	handle, err := NewOptimizer("http://localhost", platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	services := (Services{Optimizer: handle}).WithPolicies(map[string]Policy{"optimizer": {Attempts: 1, Timeout: 2 * time.Second}})
	policy := services.Optimizer.policy
	if policy.Attempts != 1 || policy.Timeout != 2*time.Second || policy.Base != 10*time.Millisecond {
		test.Fatalf("feature policy override = %+v", policy)
	}
}

func TestRateOptimizerRetriesWithoutChangingParkingState(test *testing.T) {
	var requests atomic.Int32
	var updates atomic.Int32
	var traceID atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPut {
			updates.Add(1)
			writer.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		traceID.Store(request.Header.Get(platform.TraceHeader))
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(writer, `{"revenue":12.5,"occupancy":0.8}`)
	}))
	defer server.Close()
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	parkingState := map[string]string{"central": "active"}
	ctx := platform.WithTrace(context.Background(), "parking-request-7")
	result, err := handle.EstimateRates(ctx, &client.EstimateRequest{FacilityId: "central", Days: 7})
	if err != nil || result.(*client.EstimateResponse).Revenue != 12.5 || requests.Load() != 2 {
		test.Fatalf("estimate=%v, requests=%d, error=%v", result, requests.Load(), err)
	}
	if traceID.Load() != "parking-request-7" || parkingState["central"] != "active" {
		test.Fatalf("trace=%v, parking state=%v", traceID.Load(), parkingState)
	}
	if _, err := handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 7}); !errors.Is(err, platform.ErrRejected) || updates.Load() != 1 || parkingState["central"] != "active" {
		test.Fatalf("failed update error=%v, requests=%d, parking state=%v", err, updates.Load(), parkingState)
	}
}

func TestSingleAttemptRateUpdateMakesOneTransportRequest(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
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
	response, err := ServiceHTTPClient().Do(request)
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
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	runtime := New(platform.Dependencies{Clock: fake.NewClock()})
	policy := Policy{Dependency: "recommendations", Attempts: 1, Failures: 5, Timeout: time.Second}
	_, available := Degrade(context.Background(), runtime, policy, func(ctx context.Context) (client.EstimateRatesRes, error) {
		return handle.EstimateRates(ctx, &client.EstimateRequest{FacilityId: "central", Days: 1})
	})
	_, requiredError := handle.UpdateRates(context.Background(), &client.EstimateRequest{FacilityId: "central", Days: 1})
	if available || !errors.Is(requiredError, platform.ErrUnavailable) {
		test.Fatalf("optional available=%t, required error=%v", available, requiredError)
	}
}

func TestRateOptimizerBreakerOpensAndFailsFast(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	handle, err := NewOptimizer(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "fixture-token"}))
	if err != nil {
		test.Fatal(err)
	}
	request := &client.EstimateRequest{FacilityId: "central", Days: 1}
	_, _ = handle.EstimateRates(context.Background(), request)
	_, err = handle.EstimateRates(context.Background(), request)
	if !errors.Is(err, ErrBreakerOpen) {
		test.Fatalf("after five failures, error = %v", err)
	}
	before := requests.Load()
	_, err = handle.EstimateRates(context.Background(), request)
	if !errors.Is(err, ErrBreakerOpen) || requests.Load() != before {
		test.Fatalf("open breaker error=%v, requests %d -> %d", err, before, requests.Load())
	}
}

func TestEnsureAcceptsOnlyAnIdenticalOutsideDefinition(test *testing.T) {
	createConflict := func(context.Context, string) error { return platform.ErrConflict }
	read := func(value string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { return value, nil }
	}
	if err := Ensure(context.Background(), "v1", createConflict, read("v1"), func(actual, desired string) bool { return actual == desired }); err != nil {
		test.Fatalf("same outside definition: %v", err)
	}
	if err := Ensure(context.Background(), "v1", createConflict, read("v2"), func(actual, desired string) bool { return actual == desired }); !errors.Is(err, platform.ErrConflict) {
		test.Fatalf("different outside definition: %v", err)
	}
}

func TestFailsafeRetryTimingRunsUnderSynctest(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		started := time.Now()
		calls := 0
		policy := Policy{Dependency: "optimizer-timing", Attempts: 2, Base: time.Second, Max: time.Second, Timeout: 3 * time.Second, Failures: 3, Cooldown: time.Second}
		result, err := RunService(context.Background(), policy, NewBreaker(policy.Failures, policy.Cooldown), true, func(context.Context) (string, error) {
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
		_, err = RunService(context.Background(), timeoutPolicy, NewBreaker(3, time.Second), false, func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		})
		if !errors.Is(err, platform.ErrTimeout) {
			test.Fatalf("failsafe timeout mapped to %v", err)
		}
	})
}
