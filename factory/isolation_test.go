package factory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type isolationStore struct {
	platform.Store
	transactions atomic.Int64
}

// Transaction counts attempted transactions without giving the author a transaction.
func (store *isolationStore) Transaction(context.Context, platform.TxOptions, func(platform.Tx) error) error {
	store.transactions.Add(1)
	return errors.New("unexpected store transaction")
}

// TestAReservedTenantNeverReachesAnAuthor checks ingress and direct runtime entry points.
func TestAReservedTenantNeverReachesAnAuthor(test *testing.T) {
	for _, scope := range []struct{ name, tenant string }{{"empty", ""}, {"regional", platform.EveryTenant}} {
		test.Run(scope.name, func(test *testing.T) {
			database := &isolationStore{}
			queue := &fake.Queue{Topics: map[string]bool{"consume": true, "project": true}}
			caller := platform.Identity{Tenant: scope.tenant}
			dependencies := platform.Dependencies{
				Store: database, Queue: queue, Logger: &fake.Logger{}, Clock: fake.NewClock(),
				Tokens: fake.Tokens{"verified": caller},
			}
			var calls atomic.Int64
			called := func() { calls.Add(1) }
			validate := func(struct{}) error { called(); return nil }
			authorize := func(platform.Identity, struct{}, struct{}) error { called(); return nil }
			endpoint := Endpoint[struct{}, struct{}, struct{}]{
				Name: "http", Route: "POST /http", Validate: validate, Authorize: authorize,
				Steps: func(context.Context, Env, struct{}, struct{}) (struct{}, error) { called(); return struct{}{}, nil },
			}
			idempotent := endpoint
			idempotent.Name, idempotent.Route, idempotent.Idempotent = "once", "POST /once", true
			idempotent.Same = func(struct{}) any { called(); return nil }
			background := endpoint
			background.Name, background.Route, background.Steps = "background", "POST /background", nil
			background.Capacity = &Capacity{Waiting: 1, Workers: 1}
			background.Process = func(context.Context, Env, struct{}) error { called(); return nil }
			steps := []Step[struct{}]{{Name: "step", Do: func(context.Context, *struct{}) error { called(); return nil }}}

			var runtime *Runtime
			instance, err := Build(dependencies, func(active *Runtime, instance *Service) error {
				runtime = active
				return errors.Join(
					Serve(active, instance, endpoint),
					Serve(active, instance, idempotent),
					Serve(active, instance, background),
					Subscribe(active, instance, Subscriber[struct{}]{
						Name: "consumer", Topic: "consume",
						Identify: func(struct{}) string { called(); return "event" },
						Handle:   func(context.Context, Env, struct{}) error { called(); return nil },
						Poison:   func(error) bool { called(); return true },
					}),
					Follow(active, instance, Projection[struct{}, struct{}]{
						Name: "projection", Topic: "project", View: "views",
						Order:   func(struct{}) (string, int64) { called(); return "view", 1 },
						Project: func(struct{}, struct{}) (struct{}, error) { called(); return struct{}{}, nil },
						Poison:  func(error) bool { called(); return true },
					}),
					ServeSaga(active, instance, SagaEndpoint[struct{}, struct{}, struct{}]{
						Name: "saga", Route: "POST /saga", Deadline: time.Minute, Steps: steps, Validate: validate,
						Authorize: func(platform.Identity, struct{}) error { called(); return nil },
						Begin:     func(platform.Identity, struct{}) struct{} { called(); return struct{}{} },
						Finish:    func(context.Context, Env, string, struct{}) (struct{}, error) { called(); return struct{}{}, nil },
					}),
				)
			})
			if err != nil {
				test.Fatal(err)
			}
			// Start recovers sagas against PostgreSQL before the sentinel observes request transactions.
			runtime.Deps.Store = newPostgresStore(test)
			startTestService(test, instance)
			runtime.Deps.Store = database
			runner, err := Register(runtime, Saga[struct{}]{
				Name: "direct", Deadline: time.Minute, Steps: steps,
				Finish: func(context.Context, platform.Tx, string, struct{}) (int, any, error) {
					called()
					return http.StatusCreated, nil, nil
				},
			})
			if err != nil {
				test.Fatal(err)
			}
			request := func(test *testing.T, path string) {
				test.Helper()
				request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, path, strings.NewReader("{}"))
				request.Header.Set("Authorization", "Bearer verified")
				request.Header.Set("Idempotency-Key", "order")
				response := httptest.NewRecorder()
				instance.HTTP.ServeHTTP(response, request)
				if response.Code != http.StatusForbidden {
					test.Errorf("HTTP status = %d, want 403", response.Code)
				}
			}
			deliver := func(test *testing.T, topic string) {
				test.Helper()
				before := len(queue.DeadLetters())
				message := platform.Message{ID: "event", Tenant: scope.tenant, Body: json.RawMessage("{}"), Attempt: 1}
				err := instance.Subscriptions[topic].Handler(test.Context(), message)
				letters := queue.DeadLetters()
				if err != nil || len(letters) != before+1 || letters[before].Reason != ErrNoTenant.Error() {
					test.Errorf("expected a reserved tenant dead letter: %v, %v", err, letters)
				}
			}
			for _, path := range []struct {
				name string
				run  func(*testing.T)
			}{
				{"http", func(test *testing.T) { request(test, "/http") }},
				{"idempotent-http", func(test *testing.T) { request(test, "/once") }},
				{"background-http", func(test *testing.T) { request(test, "/background") }},
				{"consumer", func(test *testing.T) { deliver(test, "consume") }},
				{"projection", func(test *testing.T) { deliver(test, "project") }},
				{"saga-http", func(test *testing.T) { request(test, "/saga") }},
				{"background-work", func(test *testing.T) {
					if err := background.process(runtime, Services{}, job[struct{}]{caller: caller}); !errors.Is(err, errReservedTenant) {
						test.Errorf("background error = %v", err)
					}
				}},
				{"idempotent-work", func(test *testing.T) {
					_, _, err := runtime.Once(test.Context(), scope.tenant, "once", "order", "", func(platform.Tx) (int, any, error) {
						called()
						return http.StatusOK, nil, nil
					})
					if !errors.Is(err, errReservedTenant) {
						test.Errorf("idempotent error = %v", err)
					}
				}},
				{"saga-work", func(test *testing.T) {
					if _, _, err := runner.Run(test.Context(), scope.tenant, "order", "", struct{}{}); !errors.Is(err, errReservedTenant) {
						test.Errorf("saga error = %v", err)
					}
				}},
			} {
				test.Run(path.name, func(test *testing.T) {
					calls.Store(0)
					database.transactions.Store(0)
					path.run(test)
					if calls.Load() != 0 || database.transactions.Load() != 0 {
						test.Errorf("reserved tenant reached %d contracts and opened %d transactions", calls.Load(), database.transactions.Load())
					}
				})
			}
		})
	}
}

// TestIsolationContractCannotAccessBookkeeping checks every document method on the author's transaction.
func TestIsolationContractCannotAccessBookkeeping(test *testing.T) {
	database := newPostgresStore(test)
	runtime := New(platform.Dependencies{Store: database})
	_, _, err := runtime.Once(test.Context(), "lisbon", "endpoint", "key", "", func(tx platform.Tx) (int, any, error) {
		for _, table := range []string{sagaTable, handledTable, idempotencyTable} {
			var value any
			_, putError := tx.Put(table, "forged", true, platform.Absent)
			_, getError := tx.Get(table, "forged", &value)
			for _, err := range []error{
				putError, getError, tx.Delete(table, "forged"), tx.Lock(table, "forged"),
				tx.Scan(table, "", func(string, json.RawMessage) bool { test.Error("reserved scan reached its callback"); return false }),
			} {
				if !errors.Is(err, platform.ErrRejected) {
					test.Errorf("reserved document %s returned %v", table, err)
				}
			}
		}
		return http.StatusOK, nil, nil
	})
	if err != nil {
		test.Fatal(err)
	}
}

// TestIsolationSagaRejectsMismatchedTenant checks the row's tenant on both saga paths.
func TestIsolationSagaRejectsMismatchedTenant(test *testing.T) {
	database := newPostgresStore(test)
	clock := fake.NewClock()
	runtime := New(platform.Dependencies{Store: database, Clock: clock, Logger: &fake.Logger{}})
	called := func() { test.Error("mismatched saga ran a contract") }
	runner, err := Register(runtime, Saga[struct{}]{
		Name: "order", Deadline: time.Minute,
		Steps: []Step[struct{}]{{Name: "step", Do: func(context.Context, *struct{}) error { called(); return nil }}},
		Finish: func(context.Context, platform.Tx, string, struct{}) (int, any, error) {
			called()
			return http.StatusCreated, nil, nil
		},
	})
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	record := sagaRecord{
		ID: "saga-id", Saga: "order", Key: "first", Tenant: "porto", Status: sagaRunning,
		Deadline: clock.Now().Add(time.Minute), State: map[string]json.RawMessage{},
	}
	err = database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		_, writeError := tx.Put(sagaTable, "order/first", record, platform.Absent)
		return writeError
	})
	if err != nil {
		test.Fatal(err)
	}
	test.Run("run", func(test *testing.T) {
		if _, _, err := runner.Run(ctx, "lisbon", "first", "", struct{}{}); !errors.Is(err, errSagaTenantMismatch) {
			test.Errorf("run error = %v", err)
		}
	})
	test.Run("recovery", func(test *testing.T) {
		if err := runtime.Recover(ctx); !errors.Is(err, errSagaTenantMismatch) {
			test.Errorf("recovery error = %v", err)
		}
	})
}
