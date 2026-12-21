package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type concurrencyStore struct{ pushStubStore }

func (concurrencyStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(concurrencyTx{})
}

type concurrencyTx struct{ platform.Tx }

func (concurrencyTx) Lock(string, string) error                     { return nil }
func (concurrencyTx) Get(string, string, any) (int64, error)        { return 0, platform.ErrNotFound }
func (concurrencyTx) Put(string, string, any, int64) (int64, error) { return 1, nil }

func serialDeliveryService(test *testing.T, queue *fake.Queue, push PushIngress, handle func(context.Context, Env, forecast) error) Service {
	test.Helper()
	deps := platform.Dependencies{
		Store: concurrencyStore{}, Queue: queue, Logger: &fake.Logger{}, Jobs: pushStubJobs{},
		PushProtocols: map[string]platform.PushProtocol{"fake": fake.PushProtocol{Token: "test-token"}},
	}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Subscribe(runtime, service, Subscriber[forecast]{
			Name: "zone-search-time", Topic: "parking.forecasts", Attempts: 1, Concurrency: 1, Push: push,
			Identify: func(event forecast) string { return event.Zone },
			Handle:   handle,
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	return service
}

func TestConsumerConcurrencyOneSerializesTwentyDeliveries(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		var active, calls atomic.Int32
		release := make(chan struct{})
		queue := &fake.Queue{Topics: map[string]bool{"parking.forecasts": true}}
		service := serialDeliveryService(test, queue, PushIngress{}, func(_ context.Context, _ Env, _ forecast) error {
			inFlight := active.Add(1)
			defer active.Add(-1)
			if inFlight != 1 {
				test.Errorf("Handle running concurrently: %d", inFlight)
			}
			calls.Add(1)
			<-release
			return nil
		})
		subscription := service.Subscriptions["parking.forecasts"]
		if subscription.Concurrency != 1 {
			test.Fatalf("subscription concurrency = %d, want 1", subscription.Concurrency)
		}
		var deliveries sync.WaitGroup
		for index := range 20 {
			deliveries.Go(func() {
				id := fmt.Sprintf("zone-%d", index)
				message := platform.Message{ID: id, Tenant: "berlin", Attempt: 1, Body: json.RawMessage(fmt.Sprintf(`{"zone":%q}`, id))}
				if err := subscription.Handler(test.Context(), message); err != nil {
					test.Error(err)
				}
			})
		}
		synctest.Wait()
		if count := active.Load(); count != 1 {
			test.Errorf("in-flight deliveries = %d, want 1", count)
		}
		close(release)
		deliveries.Wait()
		if calls.Load() != 20 || len(queue.DeadLetters()) != 0 {
			test.Fatalf("Handle calls = %d, dead letters = %v", calls.Load(), queue.DeadLetters())
		}
	})
}

func TestConsumerCanceledSlotWaitRetriesPullAndPush(test *testing.T) {
	for _, ingress := range []string{"pull", "push"} {
		test.Run(ingress, func(test *testing.T) {
			synctest.Test(test, func(test *testing.T) {
				var calls atomic.Int32
				release := make(chan struct{})
				queue := &fake.Queue{Topics: map[string]bool{"parking.forecasts": true}}
				var push PushIngress
				if ingress == "push" {
					push = PushIngress{Route: "POST " + pushRoute, Protocol: "fake"}
				}
				service := serialDeliveryService(test, queue, push, func(_ context.Context, _ Env, _ forecast) error {
					calls.Add(1)
					<-release
					return nil
				})
				deliver := func(ctx context.Context, id string, wantRetry bool) {
					message := fmt.Sprintf(`{"id":%q,"tenant":"berlin","attempt":1,"body":{"zone":%q}}`, id, id)
					if ingress == "push" {
						request := httptest.NewRequestWithContext(ctx, http.MethodPost, pushRoute, strings.NewReader(message))
						request.Header.Set("Authorization", "Bearer test-token")
						response := httptest.NewRecorder()
						service.HTTP.ServeHTTP(response, request)
						if (wantRetry && response.Code != http.StatusServiceUnavailable) || (!wantRetry && response.Code != http.StatusOK) {
							test.Errorf("%s push delivery returned %d (want retry: %t)", id, response.Code, wantRetry)
						}
						return
					}
					pull := platform.Message{ID: id, Tenant: "berlin", Attempt: 1, Body: json.RawMessage(fmt.Sprintf(`{"zone":%q}`, id))}
					err := service.Subscriptions["parking.forecasts"].Handler(ctx, pull)
					if (wantRetry && !errors.Is(err, context.Canceled)) || (!wantRetry && err != nil) {
						test.Errorf("%s pull delivery returned %v (want retry: %t)", id, err, wantRetry)
					}
				}
				var deliveries sync.WaitGroup
				deliveries.Go(func() { deliver(test.Context(), "first", false) })
				synctest.Wait()
				ctx, cancel := context.WithCancel(test.Context())
				deliveries.Go(func() { deliver(ctx, "second", true) })
				synctest.Wait()
				cancel()
				synctest.Wait()
				if calls.Load() != 1 || len(queue.DeadLetters()) != 0 {
					test.Errorf("before redelivery: Handle calls = %d, dead letters = %v", calls.Load(), queue.DeadLetters())
				}
				close(release)
				deliveries.Wait()
				deliver(test.Context(), "second", false)
				if calls.Load() != 2 {
					test.Errorf("Handle calls after redelivery = %d, want 2", calls.Load())
				}
			})
		})
	}
}
