package factory

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/cloudevents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
)

func TestPushFallbackAttemptsAreCityScoped(test *testing.T) {
	pool := storetest.New(test)
	queue := &fake.Queue{}
	service := buildPushService(test, platform.Dependencies{
		Store: postgres.New(pool), Queue: queue,
		Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}),
		PushProtocols: map[string]platform.PushProtocol{
			"cloudevents": &cloudevents.Protocol{Tokens: fake.Tokens{"valid": {UserID: "parking-data"}}},
		},
	}, "", unavailableForecast)
	startTestService(test, service)

	for _, city := range []string{"lisbon", "porto"} {
		for range forecastAttempts - 1 {
			checkPushStatus(test, service, cityCloudPushRequest(test.Context(), city, "/parking", "shared", "valid"), http.StatusServiceUnavailable)
		}
	}
	for _, city := range []string{"lisbon", "porto"} {
		checkPushStatus(test, service, cityCloudPushRequest(test.Context(), city, "/parking", "shared", "valid"), http.StatusOK)
	}
	assertCityDeadLetters(test, queue)
}

func unavailableForecast(context.Context, Env, forecast) error { return platform.ErrUnavailable }

func assertCityDeadLetters(test *testing.T, queue *fake.Queue) {
	test.Helper()
	dead := queue.DeadLetters()
	if len(dead) != 2 || dead[0].Message.Tenant != "lisbon" || dead[1].Message.Tenant != "porto" ||
		dead[0].Message.ID != dead[1].Message.ID || dead[0].Message.Attempt != forecastAttempts || dead[1].Message.Attempt != forecastAttempts {
		test.Fatalf("city dead letters: %v", dead)
	}
}

func TestPullFallbackAttemptsAreCityScopedAndRegisterCleanup(test *testing.T) {
	const topic = "parking.forecasts"
	const cleanupTimeout = 20 * time.Second
	const pollInterval = 20 * time.Millisecond
	pool := storetest.New(test)
	queue := &fake.Queue{Topics: map[string]bool{topic: true}}
	service, err := Build(platform.Dependencies{
		Store: postgres.New(pool), Queue: queue, Logger: &fake.Logger{},
		Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true}),
	}, func(runtime *Runtime, service *Service) error {
		return Subscribe(runtime, service, Subscriber[forecast]{
			Name: "zone-search-time", Topic: topic, Attempts: forecastAttempts,
			Identify: func(event forecast) string { return event.Zone },
			Handle:   unavailableForecast,
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)

	ctx, cancel := context.WithTimeout(test.Context(), cleanupTimeout)
	defer cancel()
	handler := service.Subscriptions[topic].Handler
	message := platform.Message{Topic: topic, ID: "shared", Body: []byte(`{"zone":"central"}`)}
	for _, city := range []string{"lisbon", "porto"} {
		message.Tenant = city
		for range forecastAttempts - 1 {
			if err := handler(ctx, message); !errors.Is(err, platform.ErrUnavailable) {
				test.Fatalf("%s delivery below limit: %v", city, err)
			}
		}
	}
	for _, city := range []string{"lisbon", "porto"} {
		message.Tenant = city
		if err := handler(ctx, message); err != nil {
			test.Fatalf("%s delivery at limit: %v", city, err)
		}
	}
	assertCityDeadLetters(test, queue)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		var complete bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM public.river_job
			WHERE queue = 'push_attempt_cleanup' AND state = 'completed')`).Scan(&complete)
		if err != nil {
			test.Fatal(err)
		}
		if complete {
			return
		}
		select {
		case <-ctx.Done():
			test.Fatal("attempt cleanup did not complete in the pull-only service")
		case <-ticker.C:
		}
	}
}

func TestUnresolvedTenantUsesEmptyAttemptScope(test *testing.T) {
	const topic = "parking.forecasts"
	pool := storetest.New(test)
	database := postgres.New(pool)
	queue := &fake.Queue{}
	runtime := New(platform.Dependencies{Store: database, Queue: queue, Logger: &fake.Logger{}})
	unresolved := runtime.Handler(Consumer{Topic: topic, Attempts: forecastAttempts,
		Tenant: func(context.Context, platform.Message) (string, error) { return "", platform.ErrUnavailable },
	})
	ctx := test.Context()
	message := platform.Message{Topic: topic, ID: "shared", Tenant: "lisbon"}
	if err := unresolved(ctx, message); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatal(err)
	}
	for tenant, want := range map[string]int{"": 2, "lisbon": 1} {
		got, err := database.RecordPushFailure(ctx, tenant, topic, message.ID)
		if got != want || err != nil {
			test.Fatalf("attempts in scope %q: %d, %v, want %d", tenant, got, err, want)
		}
	}
}
