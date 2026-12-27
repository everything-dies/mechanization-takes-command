package factory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
)

func TestEventFlowEndpoint(test *testing.T) {
	const topic = "tariff-review.completed"
	const request = "tariff-review.requested"
	deps := platform.Dependencies{Flows: postgres.Flows{}, Queue: &fake.Queue{Topics: map[string]bool{topic: true}}}
	runtime := New(deps)
	endpoint := flowScheduleEndpoint()
	endpoint.Mode, endpoint.Topic = "event", topic
	endpoint.Dispatch, endpoint.Poll, endpoint.Timeout, endpoint.Workers = nil, nil, 0, 0
	endpoint.Environments = []platform.Environment{platform.EnvProd}
	endpoint.Event = DecodeFlowEvent(func(event string) string { return event },
		func(context.Context, Env, string, string) (int, error) { return 350, nil })
	service := Service{
		mux: http.NewServeMux(), FeatureEvents: map[string][]string{endpoint.Name: {request}},
		Subscriptions: map[string]platform.Subscription{},
	}
	if err := ServeFlow(runtime, &service, endpoint); err != nil {
		test.Fatalf("mount event flow: %v", err)
	}
	if len(service.features) != 1 || service.features[0].topic != topic || service.Subscriptions[topic].Handler == nil {
		test.Fatalf("feature mounts = %+v, subscriptions = %+v, want one mount with the %s subscription", service.features, service.Subscriptions, topic)
	}
	if _, _, err := activateFeatures(test.Context(), deps, service.features); err == nil || !strings.Contains(err.Error(), "Dependencies.Deliveries") {
		test.Fatalf("activate without delivery store = %v, want Dependencies.Deliveries error", err)
	}
	runtime.Deps.Deliveries = postgres.New(nil)
	active, skipped, err := activateFeatures(test.Context(), runtime.Deps, service.features)
	if err != nil || len(skipped) != 0 || !active.consumer {
		test.Fatalf("activate with delivery store and without tracked jobs = %v, skipped %v, consumer %v", err, skipped, active.consumer)
	}
	submit := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/cities/lisbon/tariff-reviews", nil)
	if _, pattern := active.mux.Handler(submit); pattern != endpoint.Route {
		test.Fatalf("submit pattern = %q, want %q", pattern, endpoint.Route)
	}
	runtime.Deps.Environment = platform.EnvTest
	active, skipped, err = activateFeatures(test.Context(), runtime.Deps, service.features)
	if err != nil || !slices.Equal(skipped, []string{topic}) || active.consumer || runtime.flowRelays[request].finish == nil {
		test.Fatalf("inactive event flow = %v, skipped %v, consumer %v, relay registered %v", err, skipped, active.consumer, runtime.flowRelays[request].finish != nil)
	}
	if _, pattern := active.mux.Handler(submit); pattern != "" {
		test.Fatalf("inactive event flow exposes submit pattern %q", pattern)
	}
}
