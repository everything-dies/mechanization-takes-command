package factory

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/cloudevents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
)

const pushRoute = "/push/zone-search-time"
const forecastAttempts = 3

type pushStubStore struct{ platform.Store }

func (pushStubStore) RecordPushFailure(context.Context, string, string, string) (int, error) {
	panic("no delivery should reach the store")
}

type pushStubJobs struct{ platform.Jobs }

func (pushStubJobs) RegisterPushAttemptCleanup() error { return nil }
func (pushStubJobs) Start(context.Context) error       { return nil }
func (pushStubJobs) Stop(context.Context) error        { return nil }

type forecast struct {
	Zone string `json:"zone"`
}

func buildPushService(test *testing.T, deps platform.Dependencies, protocol string, handle func(context.Context, Env, forecast) error) Service {
	test.Helper()
	deps.Logger = &fake.Logger{}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Subscribe(runtime, service, Subscriber[forecast]{
			Name: "zone-search-time", Topic: "parking.forecasts", Attempts: forecastAttempts,
			Push:     PushIngress{Route: "POST " + pushRoute, Protocol: protocol},
			Identify: func(event forecast) string { return event.Zone },
			Handle:   handle,
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	return service
}

func forbiddenPushHandle(_ context.Context, _ Env, _ forecast) error {
	panic("unexpected Handle call")
}

func cloudPushRequest(ctx context.Context, source string, id string, token string) *http.Request {
	return cityCloudPushRequest(ctx, "berlin", source, id, token)
}

func cityCloudPushRequest(ctx context.Context, city string, source string, id string, token string) *http.Request {
	body := fmt.Sprintf(`{"specversion":"1.0","id":%q,"source":%q,"type":"parking.forecast","tenant":%q,"data":{"zone":"zentrum"}}`, id, source, city)
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, pushRoute, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/cloudevents+json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	return request
}

func checkPushStatus(test *testing.T, service Service, request *http.Request, want int) *httptest.ResponseRecorder {
	test.Helper()
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != want {
		test.Fatalf("%s %s returned %d, want %d", request.Method, request.URL.Path, response.Code, want)
	}
	return response
}

func TestPushRouteAuthenticationAndHandshake(test *testing.T) {
	deps := platform.Dependencies{
		Store: pushStubStore{}, Jobs: pushStubJobs{}, Queue: &fake.Queue{},
		PushProtocols: map[string]platform.PushProtocol{
			"cloudevents": &cloudevents.Protocol{
				Tokens: fake.Tokens{"valid": {UserID: "parking-data"}}, AllowedOrigins: []string{"parking.example"},
			},
		},
	}
	service := buildPushService(test, deps, "", forbiddenPushHandle)
	checkPushStatus(test, service, cloudPushRequest(test.Context(), "/parking", "1", "valid"), http.StatusNotFound)
	startTestService(test, service)
	if len(service.Subscriptions) != 0 {
		test.Fatal("push route also registered a pull subscription")
	}
	for _, token := range []string{"", "wrong"} {
		checkPushStatus(test, service, cloudPushRequest(test.Context(), "/parking", "1", token), http.StatusUnauthorized)
	}
	malformed := cloudPushRequest(test.Context(), "/parking", "", "valid")
	checkPushStatus(test, service, malformed, http.StatusBadRequest)
	options := httptest.NewRequestWithContext(test.Context(), http.MethodOptions, pushRoute, nil)
	options.Header.Set("WebHook-Request-Origin", "parking.example")
	options.Header.Set("WebHook-Request-Rate", "100")
	options.Header.Set(platform.TraceHeader, "parking-handshake")
	response := checkPushStatus(test, service, options, http.StatusOK)
	for name, want := range map[string]string{
		"WebHook-Allowed-Origin": "parking.example", "WebHook-Allowed-Rate": "1000",
		"Allow": http.MethodPost, platform.TraceHeader: "parking-handshake",
	} {
		if got := response.Header().Get(name); got != want {
			test.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	options.Header.Set("WebHook-Request-Origin", "parking.example.invalid")
	checkPushStatus(test, service, options, http.StatusBadRequest)
	checkPushStatus(test, service, httptest.NewRequestWithContext(test.Context(), http.MethodGet, pushRoute, nil), http.StatusMethodNotAllowed)
}

func TestPushRequiresRegisteredProtocol(test *testing.T) {
	service := buildPushService(test, platform.Dependencies{}, "unregistered", forbiddenPushHandle)
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), `requires push protocol "unregistered"`) {
		test.Fatalf("Start = %v", err)
	}
	checkPushStatus(test, service, httptest.NewRequestWithContext(test.Context(), http.MethodOptions, pushRoute, nil), http.StatusNotFound)
}

func TestPushConfirmsDecodedHandshake(test *testing.T) {
	service := buildPushService(test, platform.Dependencies{
		Store: pushStubStore{}, Jobs: pushStubJobs{}, Queue: &fake.Queue{},
		PushProtocols: map[string]platform.PushProtocol{"fake": fake.PushProtocol{Token: "test-token"}},
	}, "fake", forbiddenPushHandle)
	startTestService(test, service)
	request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, pushRoute, nil)
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Push-Handshake", "confirm")
	response := checkPushStatus(test, service, request, http.StatusOK)
	if got := response.Header().Get("X-Push-Confirmed"); got != "true" {
		test.Fatalf("X-Push-Confirmed = %q", got)
	}
}

type pushFailingQueue struct{ fake.Queue }

func (*pushFailingQueue) DeadLetter(context.Context, platform.Message, string) error {
	return platform.ErrUnavailable
}

func TestPushConsumerDelivery(test *testing.T) {
	for _, scenario := range []struct {
		name      string
		handle    error
		statuses  []int
		calls     int
		dead      int
		brokenDLQ bool
	}{
		{name: "duplicate", statuses: []int{200, 200}, calls: 1},
		{name: "transient", handle: platform.ErrUnavailable, statuses: []int{503, 503, 200}, calls: 3, dead: 1},
		{name: "poison", handle: ErrMalformed, statuses: []int{200}, calls: 1, dead: 1},
		{name: "failed dead letter", handle: ErrMalformed, statuses: []int{503}, calls: 1, brokenDLQ: true},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			pool := storetest.New(test)
			store := postgres.New(pool)
			queue := &fake.Queue{}
			var broker platform.Queue = queue
			if scenario.brokenDLQ {
				broker = &pushFailingQueue{}
			}
			calls := 0
			service := buildPushService(test, platform.Dependencies{
				Store: store, Queue: broker,
				Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}),
				PushProtocols: map[string]platform.PushProtocol{
					"cloudevents": &cloudevents.Protocol{Tokens: fake.Tokens{"valid": {UserID: "parking-data"}}},
				},
			}, "", func(_ context.Context, env Env, event forecast) error {
				calls++
				if env.Caller.Tenant != "berlin" {
					test.Fatalf("tenant = %q", env.Caller.Tenant)
				}
				if scenario.handle != nil {
					return scenario.handle
				}
				_, err := env.Tx.Put("parking-forecasts", event.Zone, event, platform.Absent)
				return err
			})
			startTestService(test, service)
			for index, want := range scenario.statuses {
				checkPushStatus(test, service, cloudPushRequest(test.Context(), "/parking", "1", "valid"), want)
				if index < len(scenario.statuses)-1 && len(queue.DeadLetters()) != 0 {
					test.Fatal("dead letter sent before the last attempt")
				}
			}
			if calls != scenario.calls || len(queue.DeadLetters()) != scenario.dead {
				test.Fatalf("Handle called %d times, dead letters: %+v", calls, queue.DeadLetters())
			}
			if scenario.handle == nil {
				var stored forecast
				if !readDocument(test, store, "berlin", "parking-forecasts", "zentrum", &stored) || stored.Zone != "zentrum" {
					test.Fatalf("forecast not committed: %+v", stored)
				}
			}
			if scenario.name == "transient" {
				// The same CloudEvents id from another source has a separate counter.
				checkPushStatus(test, service, cloudPushRequest(test.Context(), "/other-parking", "1", "valid"), http.StatusServiceUnavailable)
				if len(queue.DeadLetters()) != 1 {
					test.Fatal("another source shared the exhausted attempt count")
				}
				dead := queue.DeadLetters()[0].Message
				if dead.Attempt != 3 || dead.Topic != "parking.forecasts" || dead.TraceID == "" {
					test.Fatalf("dead letter metadata: %+v", dead)
				}
			}
		})
	}
}
