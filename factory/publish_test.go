package factory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestAFailedPublishRollsBackTheTransaction(test *testing.T) {
	firstFailure := errors.New("first enqueue failed")
	secondFailure := errors.New("second enqueue failed")
	for _, scenario := range []struct {
		name        string
		path        string
		returnError bool
		marshal     bool
	}{
		{name: "HTTP", path: "http"},
		{name: "idempotent HTTP", path: "once"},
		{name: "background work ignores error", path: "background"},
		{name: "background work returns error", path: "background", returnError: true},
		{name: "consumer", path: "consumer"},
		{name: "saga Finish", path: "saga"},
		{name: "background work ignores JSON encoding error", path: "background", marshal: true},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			pool := storetest.New(test)
			store := postgres.New(pool)
			dependencies := platform.Dependencies{
				Store: publishFailureStore{store, map[string]error{"first": firstFailure, "second": secondFailure}},
				Clock: fake.NewClock(), Logger: &fake.Logger{},
				Tokens: fake.Tokens{"member": {UserID: "member", Tenant: "acme"}},
				Queue:  &fake.Queue{Topics: map[string]bool{"consume": true}},
			}
			work := func(env Env) error {
				if _, err := env.Tx.Put("business", "write", true, platform.Absent); err != nil {
					test.Fatal(err)
				}
				if err := env.Publish("staged", "event"); err != nil {
					test.Fatal(err)
				}
				var err error
				if scenario.marshal {
					err = env.Publish("first", make(chan int))
					var unsupported *json.UnsupportedTypeError
					if !errors.As(err, &unsupported) {
						test.Errorf("first Publish returned %v, want a JSON encoding error", err)
					}
				} else {
					err = env.Publish("first", "event")
					if !errors.Is(err, firstFailure) {
						test.Errorf("first Publish returned %v, want %v", err, firstFailure)
					}
				}
				if scenario.returnError {
					return err
				}
				if err := env.Publish("second", "event"); !errors.Is(err, secondFailure) {
					test.Errorf("second Publish returned %v, want %v", err, secondFailure)
				}
				return nil
			}
			var runtime *Runtime
			instance, err := Build(dependencies, func(created *Runtime, instance *Service) error {
				runtime = created
				instance.FeatureEvents["example"] = []string{"staged", "first", "second"}
				switch scenario.path {
				case "consumer":
					return Subscribe(runtime, instance, Subscriber[struct{}]{
						Name: "example", Topic: "consume", Attempts: 3,
						Identify: func(struct{}) string { return "event" },
						Handle:   func(_ context.Context, env Env, _ struct{}) error { return work(env) },
					})
				case "saga":
					return ServeSaga(runtime, instance, SagaEndpoint[struct{}, struct{}, string]{
						Name: "example", Route: "POST /example", Deadline: time.Second,
						Validate:  func(struct{}) error { return nil },
						Authorize: func(platform.Identity, struct{}) error { return nil },
						Begin:     func(platform.Identity, struct{}) struct{} { return struct{}{} },
						Steps:     []Step[struct{}]{{Name: "prepare", Do: func(context.Context, *struct{}) error { return nil }}},
						Finish: func(_ context.Context, env Env, _ string, _ struct{}) (string, error) {
							return "success answer", work(env)
						},
					})
				case "background":
					return nil
				default:
					return Serve(runtime, instance, Endpoint[struct{}, struct{}, string]{
						Name: "example", Route: "POST /example", Idempotent: scenario.path == "once",
						Validate:  func(struct{}) error { return nil },
						Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
						Steps: func(_ context.Context, env Env, _, _ struct{}) (string, error) {
							return "success answer", work(env)
						},
					})
				}
			})
			if err != nil {
				test.Fatal(err)
			}
			startTestService(test, instance)
			switch scenario.path {
			case "background":
				endpoint := Endpoint[struct{}, struct{}, struct{}]{
					Name:    "example",
					Process: func(_ context.Context, env Env, _ struct{}) error { return work(env) },
				}
				err := endpoint.process(runtime, Services{}, job[struct{}]{caller: platform.Identity{Tenant: "acme"}})
				if scenario.marshal {
					var unsupported *json.UnsupportedTypeError
					if !errors.As(err, &unsupported) {
						test.Errorf("transaction returned %v, want the JSON encoding error", err)
					}
				} else if !errors.Is(err, firstFailure) {
					test.Errorf("transaction returned %v, want %v", err, firstFailure)
				}
			case "consumer":
				handler := instance.Subscriptions["consume"].Handler
				if err := handler(test.Context(), platform.Message{ID: "event", Tenant: "acme", Attempt: 1, Body: json.RawMessage("{}")}); !errors.Is(err, firstFailure) {
					test.Errorf("consumer returned %v, want %v", err, firstFailure)
				}
				if count := documentCount(test, store, "acme", handledTable); count != 0 {
					test.Errorf("consumer stored %d deduplication records", count)
				}
			default:
				request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/example", nil)
				request.Header.Set("Authorization", "Bearer member")
				request.Header.Set("Idempotency-Key", "key")
				reply := httptest.NewRecorder()
				instance.HTTP.ServeHTTP(reply, request)
				if reply.Code != http.StatusInternalServerError {
					test.Errorf("HTTP returned %d: %s", reply.Code, reply.Body.String())
				}
			}
			if scenario.path == "once" {
				if count := documentCount(test, store, "acme", idempotencyTable); count != 0 {
					test.Errorf("idempotent HTTP stored %d answers", count)
				}
			}
			if scenario.path == "saga" {
				var record sagaRecord
				if !readDocument(test, store, "acme", sagaTable, "example/key", &record) ||
					record.Status != sagaCompensated || record.FailureStatus != http.StatusInternalServerError ||
					record.AnswerStatus != 0 || len(record.Answer) != 0 || record.AnswerJSON != "" {
					test.Errorf("saga stored an incorrect failure record: %+v", record)
				}
			}
			if count := documentCount(test, store, "acme", "business"); count != 0 {
				test.Errorf("the transaction committed %d business writes after a failed Publish", count)
			}
			if messages := outboxMessages(test, pool, "staged"); len(messages) != 0 {
				test.Errorf("the transaction committed messages staged before the failed Publish: %v", messages)
			}
		})
	}
}

type publishFailureStore struct {
	platform.Store
	failures map[string]error
}

func (store publishFailureStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	if options.ReadOnly {
		return store.Store.Transaction(ctx, options, work)
	}
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		return work(publishFailureTransaction{tx, store.failures})
	})
}

type publishFailureTransaction struct {
	platform.Tx
	failures map[string]error
}

func (tx publishFailureTransaction) Publish(topic string, message platform.Message) error {
	if failure := tx.failures[topic]; failure != nil {
		return failure
	}
	return tx.Tx.Publish(topic, message)
}
