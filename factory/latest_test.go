package factory

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
)

const assetTopic = "asset-registry.facilities"
const assetConsumer = "sync-parking-facilities"
const latestAttempts = 3

type facilitySnapshot struct {
	Key      string
	At       time.Time
	Capacity int
}

func facilityMessage(test *testing.T, id, tenant string, snapshot facilitySnapshot) platform.Message {
	test.Helper()
	body, err := json.Marshal(snapshot)
	if err != nil {
		test.Fatal(err)
	}
	return platform.Message{ID: id, Tenant: tenant, Attempt: 1, Topic: assetTopic, Body: body}
}

func latestSubscription(test *testing.T, deps platform.Dependencies, handle func(context.Context, Env, facilitySnapshot) error) platform.Handler {
	test.Helper()
	deps.Jobs = pushStubJobs{}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Subscribe(runtime, service, Subscriber[facilitySnapshot]{
			Name: assetConsumer, Topic: assetTopic, Attempts: latestAttempts,
			Stamp:  func(event facilitySnapshot) (string, time.Time) { return event.Key, event.At },
			Poison: func(error) bool { return true },
			Handle: handle,
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	return service.Subscriptions[assetTopic].Handler
}

func assertFacilityStamp(test *testing.T, admin *pgxpool.Pool, tenant string, want time.Time) {
	test.Helper()
	var stored time.Time
	err := admin.QueryRow(test.Context(), `
		SELECT stamped_at FROM public.consumer_stamps
		WHERE tenant = $1 AND consumer = $2 AND key = 'garage'`, tenant, assetConsumer).Scan(&stored)
	if err != nil || !stored.Equal(want) {
		test.Fatalf("watermark for %s = %v, %v; want %v", tenant, stored, err, want)
	}
}

func TestLatestAppliesOnlyNewerFacilitySnapshots(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	store, queue, logger := postgres.New(pool), &fake.Queue{Topics: map[string]bool{assetTopic: true}}, &fake.Logger{}
	calls := 0
	handler := latestSubscription(test, platform.Dependencies{Store: store, Queue: queue, Logger: logger},
		func(_ context.Context, env Env, event facilitySnapshot) error {
			calls++
			_, err := env.Tx.Put("asset-registry-facilities", event.Key, event.Capacity, platform.Any)
			return err
		})
	base := time.Date(2026, 6, 10, 8, 0, 0, 0, time.UTC)
	for _, fixture := range []struct {
		id, tenant, outcome string
		at, wantStamp       time.Time
		capacity, wantValue int
		wantCalls           int
	}{
		{"first", "berlin", "handled", base, base, 30, 30, 1},
		{"newer", "berlin", "handled", base.Add(2 * time.Microsecond), base.Add(2 * time.Microsecond), 40, 40, 2},
		{"older", "berlin", "stale", base, base.Add(2 * time.Microsecond), 20, 40, 2},
		{"equal", "berlin", "stale", base.Add(2 * time.Microsecond), base.Add(2 * time.Microsecond), 25, 40, 2},
		{"sub-microsecond", "berlin", "stale", base.Add(2900 * time.Nanosecond), base.Add(2 * time.Microsecond), 50, 40, 2},
		{"other-city", "lisbon", "handled", base, base, 20, 20, 3},
	} {
		message := facilityMessage(test, fixture.id, fixture.tenant, facilitySnapshot{"garage", fixture.at, fixture.capacity})
		if err := handler(test.Context(), message); err != nil {
			test.Fatalf("%s: %v", fixture.id, err)
		}
		if outcome := logger.Lines[len(logger.Lines)-1].Fields["outcome"]; outcome != fixture.outcome || calls != fixture.wantCalls {
			test.Fatalf("%s: outcome %v, Handle calls %d; want %s and %d", fixture.id, outcome, calls, fixture.outcome, fixture.wantCalls)
		}
		var capacity int
		if !readDocument(test, store, fixture.tenant, "asset-registry-facilities", "garage", &capacity) || capacity != fixture.wantValue {
			test.Fatalf("%s: stored capacity %d, want %d", fixture.id, capacity, fixture.wantValue)
		}
		assertFacilityStamp(test, admin, fixture.tenant, fixture.wantStamp)
	}
	if dead := queue.DeadLetters(); len(dead) != 0 {
		test.Fatalf("unexpected dead letters: %v", dead)
	}
}

func TestLatestDeadLettersMalformedStamps(test *testing.T) {
	queue := &fake.Queue{Topics: map[string]bool{assetTopic: true}}
	handler := latestSubscription(test, platform.Dependencies{Store: concurrencyStore{}, Queue: queue, Logger: &fake.Logger{}},
		func(_ context.Context, _ Env, _ facilitySnapshot) error {
			test.Error("Handle ran for a malformed stamp")
			return nil
		})
	for _, fixture := range []struct {
		id       string
		snapshot facilitySnapshot
	}{
		{"no-key", facilitySnapshot{At: time.Now()}},
		{"no-time", facilitySnapshot{Key: "garage"}},
	} {
		message := facilityMessage(test, fixture.id, "berlin", fixture.snapshot)
		if err := handler(test.Context(), message); err != nil {
			test.Fatal(err)
		}
		dead := queue.DeadLetters()
		if len(dead) == 0 || dead[len(dead)-1].Message.ID != fixture.id || dead[len(dead)-1].Reason != safeReason(ErrMalformed) {
			test.Fatalf("%s was not dead-lettered as malformed: %v", fixture.id, dead)
		}
	}
}

type stampRaceKey struct{}

type stampRaceStore struct {
	platform.Store
	snapshotReady, committed chan struct{}
}

func (store stampRaceStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		if ctx.Value(stampRaceKey{}) != nil {
			close(store.snapshotReady)
			select {
			case <-store.committed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return work(tx)
	})
}

func TestLatestConflictingDeliveryRetriesThenBecomesStale(test *testing.T) {
	pool := storetest.New(test)
	store := stampRaceStore{Store: postgres.New(pool), snapshotReady: make(chan struct{}), committed: make(chan struct{})}
	queue := &fake.Queue{Topics: map[string]bool{assetTopic: true}}
	var calls atomic.Int32
	entered := make(chan struct{})
	handler := latestSubscription(test, platform.Dependencies{Store: store, Queue: queue, Logger: &fake.Logger{}},
		func(ctx context.Context, env Env, event facilitySnapshot) error {
			if calls.Add(1) == 1 {
				close(entered)
				select {
				case <-store.snapshotReady:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			_, err := env.Tx.Put("asset-registry-facilities", event.Key, event.Capacity, platform.Any)
			return err
		})
	at := time.Date(2026, 6, 10, 8, 0, 0, 0, time.UTC)
	first := facilityMessage(test, "first", "berlin", facilitySnapshot{"garage", at, 40})
	second := facilityMessage(test, "second", "berlin", facilitySnapshot{"garage", at, 20})
	second.Attempt = latestAttempts
	ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		defer close(store.committed)
		result <- handler(ctx, first)
	}()
	select {
	case <-entered:
	case err := <-result:
		test.Fatalf("first delivery finished before Handle: %v", err)
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	err := handler(context.WithValue(ctx, stampRaceKey{}, true), second)
	if winnerErr := <-result; winnerErr != nil {
		test.Fatal(winnerErr)
	}
	if err != nil || len(queue.DeadLetters()) != 1 || queue.DeadLetters()[0].Message.ID != second.ID {
		test.Fatalf("concurrent delivery at the limit should dead-letter, got %v and dead letters %v", err, queue.DeadLetters())
	}
	second.Attempt++
	if err := handler(ctx, second); err != nil || calls.Load() != 1 {
		test.Fatalf("redelivery should be stale, got %v and %d Handle calls", err, calls.Load())
	}
	var capacity int
	if !readDocument(test, store, "berlin", "asset-registry-facilities", "garage", &capacity) || capacity != 40 {
		test.Fatalf("stored capacity %d, want 40", capacity)
	}
	assertFacilityStamp(test, storetest.Admin(test, pool), "berlin", at)
}

func TestLatestConflictsUseAttemptBudget(test *testing.T) {
	queue := &fake.Queue{Topics: map[string]bool{assetTopic: true}}
	database := newPostgresStore(test)
	conflict := true
	handled := 0
	handler := latestSubscription(test, platform.Dependencies{Store: database, Queue: queue, Logger: &fake.Logger{}},
		func(_ context.Context, _ Env, _ facilitySnapshot) error {
			if conflict {
				return platform.ErrRetryTransaction
			}
			handled++
			return nil
		})
	ctx := test.Context()
	event := facilitySnapshot{Key: "garage", At: time.Now()}
	recovering := facilityMessage(test, "recovering", "lisbon", event)
	recovering.Attempt = 0
	if err := handler(ctx, recovering); !errors.Is(err, platform.ErrConflict) || len(queue.DeadLetters()) != 0 {
		test.Fatalf("first conflict: %v, dead letters: %v", err, queue.DeadLetters())
	}
	conflict = false
	if err := handler(ctx, recovering); err != nil || handled != 1 || len(queue.DeadLetters()) != 0 {
		test.Fatalf("recovered redelivery: %v, handled: %d, dead letters: %v", err, handled, queue.DeadLetters())
	}
	conflict = true
	event.Key = "riverside"
	persistent := facilityMessage(test, "persistent", "lisbon", event)
	persistent.Attempt = 0
	for range latestAttempts - 1 {
		if err := handler(ctx, persistent); !errors.Is(err, platform.ErrConflict) || len(queue.DeadLetters()) != 0 {
			test.Fatalf("conflict below limit: %v, dead letters: %v", err, queue.DeadLetters())
		}
	}
	if err := handler(ctx, persistent); err != nil {
		test.Fatalf("conflict at limit: %v", err)
	}
	if dead := queue.DeadLetters(); len(dead) != 1 || dead[0].Message.ID != persistent.ID || dead[0].Message.Attempt != latestAttempts {
		test.Fatalf("dead letters at the limit: %v", dead)
	}
}

func TestConsumerPrepareRacingDeliveries(test *testing.T) {
	for _, mode := range []string{"once", "latest"} {
		test.Run(mode, func(test *testing.T) {
			pool := storetest.New(test)
			store := postgres.New(pool)
			queue := &fake.Queue{Topics: map[string]bool{assetTopic: true}}
			deps := platform.Dependencies{Store: store, Queue: queue, Jobs: pushStubJobs{}, Logger: &fake.Logger{}}
			entered, resume := make(chan struct{}), make(chan struct{})
			var prepared, handled atomic.Int32
			service, err := Build(deps, func(runtime *Runtime, service *Service) error {
				sub := Subscriber[facilitySnapshot]{
					Name: assetConsumer, Topic: assetTopic, Attempts: latestAttempts,
					Prepare: PrepareWork(runtime.Deps.Logger, func(ctx context.Context, logger platform.Logger, event facilitySnapshot) (int, error) {
						if logger != deps.Logger {
							return 0, errors.New("missing services")
						}
						switch prepared.Add(1) {
						case 1:
							close(entered)
							select {
							case <-resume:
							case <-ctx.Done():
								return 0, ctx.Err()
							}
						case 2:
							return 0, platform.ErrUnavailable
						}
						return event.Capacity + 1, nil
					}, func(_ context.Context, env Env, event facilitySnapshot, capacity int) error {
						handled.Add(1)
						_, err := env.Tx.Put("asset-registry-facilities", event.Key, capacity, platform.Any)
						return err
					}),
				}
				if mode == "once" {
					sub.Identify = func(event facilitySnapshot) string { return event.Key }
				} else {
					sub.Stamp = func(event facilitySnapshot) (string, time.Time) { return event.Key, event.At }
				}
				return Subscribe(runtime, service, sub)
			})
			if err != nil {
				test.Fatal(err)
			}
			startTestService(test, service)
			handler := service.Subscriptions[assetTopic].Handler
			ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
			defer cancel()
			at := time.Date(2026, 6, 10, 8, 0, 0, 0, time.UTC)
			first := facilityMessage(test, "first", "berlin", facilitySnapshot{"garage", at, 20})
			second := facilityMessage(test, "second", "berlin", facilitySnapshot{"garage", at.Add(time.Second), 40})
			done := make(chan error, 1)
			go func() { done <- handler(ctx, first) }()
			select {
			case <-entered:
			case err := <-done:
				test.Fatalf("first delivery finished before Prepare: %v", err)
			case <-ctx.Done():
				test.Fatal(ctx.Err())
			}
			if err := handler(ctx, second); !errors.Is(err, platform.ErrUnavailable) || handled.Load() != 0 {
				test.Fatalf("failed Prepare: %v, Handle calls %d", err, handled.Load())
			}
			second.Attempt++
			if err := handler(ctx, second); err != nil {
				test.Fatal(err)
			}
			close(resume)
			if err := <-done; err != nil {
				test.Fatal(err)
			}
			var capacity int
			if !readDocument(test, store, "berlin", "asset-registry-facilities", "garage", &capacity) ||
				capacity != 41 || handled.Load() != 1 || prepared.Load() != 3 || len(queue.DeadLetters()) != 0 {
				test.Fatalf("capacity=%d, prepared=%d, handled=%d, dead letters=%v", capacity, prepared.Load(), handled.Load(), queue.DeadLetters())
			}
			if mode == "latest" {
				assertFacilityStamp(test, storetest.Admin(test, pool), "berlin", at.Add(time.Second))
			}
		})
	}
}
