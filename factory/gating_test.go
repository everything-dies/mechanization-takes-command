package factory

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type regionSwitch func(string) bool

func (enabled regionSwitch) FeatureEnabled(feature string) bool { return enabled(feature) }

type inspectedQueue struct {
	platform.Queue
	inspect func(context.Context, string) (bool, error)
}

func (queue inspectedQueue) Exists(ctx context.Context, topic string) (bool, error) {
	return queue.inspect(ctx, topic)
}

// TestEnvironmentAndRegionGates checks deployment gates and their start-up logs.
func TestEnvironmentAndRegionGates(test *testing.T) {
	for _, scenario := range []struct {
		name        string
		environment platform.Environment
		enabled     bool
		reason      string
	}{
		{name: "default is prod", enabled: true, reason: "environment"},
		{name: "test route is enabled", environment: platform.EnvTest, enabled: true},
		{name: "region is disabled", environment: platform.EnvTest, reason: "region_disabled"},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			checks := 0
			logger := &fake.Logger{}
			dependencies := platform.Dependencies{
				Deployment: platform.Deployment{Region: "pt", Environment: scenario.environment},
				Logger:     logger,
				Config: regionSwitch(func(feature string) bool {
					checks++
					if feature != "seed" {
						test.Errorf("checked switch for %q", feature)
					}
					return scenario.enabled
				}),
			}
			instance, err := Build(dependencies, func(runtime *Runtime, instance *Service) error {
				return Serve(runtime, instance, Endpoint[struct{}, struct{}, struct{}]{
					Name: "seed", Route: "POST /seed", Environments: []platform.Environment{platform.EnvTest}, RegionSwitch: true,
					Validate:  func(struct{}) error { return nil },
					Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
					Steps:     func(context.Context, Env, struct{}, struct{}) (struct{}, error) { return struct{}{}, nil },
				})
			})
			if err != nil {
				test.Fatal(err)
			}
			if status := gatedResponse(test, instance, http.MethodPost, "/seed"); status != http.StatusNotFound || checks != 0 || len(logger.Lines) != 0 {
				test.Fatalf("Build exposed the feature or ran a gate: HTTP %d, checks %d, logs %v", status, checks, logger.Lines)
			}
			startTestService(test, instance)
			if scenario.reason != "environment" && checks != 1 || scenario.reason == "environment" && checks != 0 {
				test.Fatalf("Start checked the switch %d times", checks)
			}
			wantStatus := http.StatusUnauthorized
			if scenario.reason != "" {
				wantStatus = http.StatusNotFound
				environment := string(scenario.environment)
				if environment == "" {
					environment = "prod"
				}
				checkSkipLog(test, logger, "seed", environment, scenario.reason)
			}
			if status := gatedResponse(test, instance, http.MethodPost, "/seed"); status != wantStatus {
				test.Fatalf("after Start got HTTP %d, want %d", status, wantStatus)
			}
		})
	}
}

// TestGateSkipsEveryRouteAndSagaRecovery checks that disabled features stay inactive.
func TestGateSkipsEveryRouteAndSagaRecovery(test *testing.T) {
	dependencies := platform.Dependencies{Config: regionSwitch(func(string) bool { return false })}
	instance, err := Build(dependencies, func(runtime *Runtime, instance *Service) error {
		if err := ServeSaga(runtime, instance, SagaEndpoint[struct{}, struct{}, struct{}]{
			Name: "orders", Route: "POST /orders", RegionSwitch: true, Deadline: time.Second,
			Validate:  func(struct{}) error { return nil },
			Authorize: func(platform.Identity, struct{}) error { return nil },
			Begin:     func(platform.Identity, struct{}) struct{} { return struct{}{} },
			Steps:     []Step[struct{}]{{Name: "run", Do: func(context.Context, *struct{}) error { return nil }}},
			Finish:    func(context.Context, Env, string, struct{}) (struct{}, error) { return struct{}{}, nil },
		}); err != nil {
			return err
		}
		return instance.declare(featureMount{
			name: "tracked", regionSwitch: true,
			mount: func(active *Service) error {
				return errors.Join(active.route("POST /tracked", unexpectedRoute(test)), active.route("GET /tracked/{id}", unexpectedRoute(test)))
			},
		}, "POST /tracked", "GET /tracked/{id}")
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, instance)
	for _, route := range []struct{ method, path string }{
		{http.MethodPost, "/orders"}, {http.MethodPost, "/tracked"}, {http.MethodGet, "/tracked/one"},
	} {
		if status := gatedResponse(test, instance, route.method, route.path); status != http.StatusNotFound {
			test.Errorf("%s %s returned HTTP %d", route.method, route.path, status)
		}
	}
}

// TestQueueGating distinguishes a missing topic from a broker failure.
func TestQueueGating(test *testing.T) {
	brokerError := errors.New("broker unavailable")
	for _, scenario := range []struct {
		name                       string
		optional, exists, disabled bool
		brokerError                error
		startError                 string
		reason                     string
	}{
		{name: "present", exists: true},
		{name: "optional missing", optional: true, reason: "queue_missing"},
		{name: "required missing", startError: "is missing"},
		{name: "optional broker error", optional: true, brokerError: brokerError, startError: "checking topic"},
		{name: "disabled consumer skips inspection", disabled: true, brokerError: brokerError, reason: "region_disabled"},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			inspections := 0
			logger := &fake.Logger{}
			dependencies := platform.Dependencies{
				Deployment: platform.Deployment{Region: "pt"},
				Logger:     logger,
				Config:     regionSwitch(func(string) bool { return !scenario.disabled }),
				Queue: inspectedQueue{inspect: func(_ context.Context, topic string) (bool, error) {
					inspections++
					if topic != "events" {
						test.Errorf("inspected topic %q", topic)
					}
					return scenario.exists, scenario.brokerError
				}},
			}
			instance, err := Build(dependencies, func(runtime *Runtime, instance *Service) error {
				if err := instance.declare(featureMount{
					name: "health", mount: func(active *Service) error {
						return active.route("GET /health", func(writer http.ResponseWriter, _ *http.Request) {
							writer.WriteHeader(http.StatusNoContent)
						})
					},
				}, "GET /health"); err != nil {
					return err
				}
				return Subscribe(runtime, instance, Subscriber[struct{}]{
					Name: "import", Topic: "events", RegionSwitch: true, SkipMissingQueue: scenario.optional,
					Identify: func(struct{}) string { return "one" },
					Handle:   func(context.Context, Env, struct{}) error { return nil },
				})
			})
			if err != nil || inspections != 0 {
				test.Fatalf("Build returned %v with %d broker inspections", err, inspections)
			}
			err = instance.Start(test.Context())
			if scenario.startError != "" {
				if err == nil || !strings.Contains(err.Error(), scenario.startError) ||
					!strings.Contains(err.Error(), "import") || !strings.Contains(err.Error(), "events") {
					test.Fatalf("Start returned %v", err)
				}
				if scenario.brokerError != nil && !errors.Is(err, scenario.brokerError) {
					test.Fatalf("Start lost the broker error: %v", err)
				}
				if status := gatedResponse(test, instance, http.MethodGet, "/health"); status != http.StatusNotFound {
					test.Fatalf("failed Start published HTTP %d", status)
				}
			} else {
				if err != nil {
					test.Fatal(err)
				}
				if status := gatedResponse(test, instance, http.MethodGet, "/health"); status != http.StatusNoContent {
					test.Fatalf("successful Start returned HTTP %d", status)
				}
				_, subscribed := instance.Subscriptions["events"]
				if subscribed != scenario.exists {
					test.Fatalf("subscriptions after Start: %v", instance.Subscriptions)
				}
			}
			if scenario.disabled && inspections != 0 || !scenario.disabled && inspections != 1 {
				test.Fatalf("Start inspected the broker %d times", inspections)
			}
			if scenario.reason != "" {
				checkSkipLog(test, logger, "import", "prod", scenario.reason)
			}
			if err := instance.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
		})
	}
}

func checkSkipLog(test *testing.T, logger *fake.Logger, feature string, environment string, reason string) {
	test.Helper()
	if len(logger.Lines) != 1 {
		test.Fatalf("wanted one skip log, got %v", logger.Lines)
	}
	line := logger.Lines[0]
	if line.Event != "feature.skipped" || line.Fields["feature"] != feature || line.Fields["region"] != "pt" ||
		line.Fields["environment"] != environment || line.Fields["reason"] != reason {
		test.Fatalf("unexpected skip log: %+v", line)
	}
}

func gatedResponse(test *testing.T, instance Service, method string, path string) int {
	test.Helper()
	response := httptest.NewRecorder()
	instance.HTTP.ServeHTTP(response, httptest.NewRequestWithContext(test.Context(), method, path, nil))
	return response.Code
}

func unexpectedRoute(test *testing.T) http.HandlerFunc {
	return func(http.ResponseWriter, *http.Request) { test.Error("called a gated route") }
}
