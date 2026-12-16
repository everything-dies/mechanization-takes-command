package factory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestAskRunsRateLimitValidateRestrictAndAuthorize(test *testing.T) {
	database := postgres.New(storetest.New(test))
	var stages []string
	record := func(stage string) { stages = append(stages, stage) }
	type input struct{ Value string }
	deps := platform.Dependencies{Clock: fake.NewClock(), Tokens: pipelineTokens{}, Partners: pipelinePartners{}, Store: pipelineStore{database}, Logger: pipelineLogger{}}
	instance, err := Build(deps, func(runtime *Runtime, service *Service) error {
		limiter := runtime.Limiter("ask", 1, 1)
		limiter.clock = pipelineClock{deps.Clock, func() { record("rate limit") }}
		return Ask(runtime, service, AskEndpoint[input, string]{
			Name: "ask", Route: "POST /ask", Roles: []string{"pricing-officer"}, Tenant: TenantSource{From: "partner"}, Permission: "read",
			Allowance: &Allowance{Rate: 1, Burst: 1},
			Validate:  func(input) error { record("Validate"); return nil },
			Restrict:  func(Flags, input) error { record("Restrict"); return nil },
			Authorize: func(platform.Identity, input) error { record("Authorize"); return nil },
			Ask:       func(context.Context, Services, input) (string, error) { record("Ask"); return "ok", nil },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, instance)
	send := func() *httptest.ResponseRecorder {
		stages = nil
		ctx := context.WithValue(test.Context(), pipelineKey{}, record)
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ask", pipelineReader{strings.NewReader(`{"value":"x"}`), sync.OnceFunc(func() { record("decode") })})
		request.Header.Set("Authorization", "Bearer officer")
		request.Header.Set(platform.TraceHeader, "trace-pipeline")
		response := httptest.NewRecorder()
		instance.HTTP.ServeHTTP(response, request)
		return response
	}
	response := send()
	want := []string{"authentication", "tenant", "rate limit", "decode", "Validate", "Restrict", "Authorize", "Ask", "log"}
	if response.Code != http.StatusOK || !slices.Equal(stages, want) {
		test.Fatalf("ask response=%d %s, stages=%v want %v", response.Code, response.Body, stages, want)
	}
	response = send()
	want = []string{"authentication", "tenant", "rate limit", "log"}
	if response.Code != http.StatusTooManyRequests || !slices.Equal(stages, want) {
		test.Fatalf("limited ask response=%d %s, stages=%v want %v", response.Code, response.Body, stages, want)
	}
}
