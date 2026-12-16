package factory

import (
	"context"
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

func TestAFailedPublishRollsBackTheTransaction(test *testing.T) {
	firstFailure := errors.New("first enqueue failed")
	secondFailure := errors.New("second enqueue failed")
	for _, scenario := range []struct {
		name        string
		returnError bool
	}{
		{name: "author returns error", returnError: true},
		{name: "author ignores error"},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			transaction := &refusingPublishTransaction{failures: []error{firstFailure, secondFailure}}
			store := &publishTestStore{transaction: transaction}
			runtime := New(platform.Dependencies{Store: store, Logger: &fake.Logger{}})
			endpoint := Endpoint[struct{}, struct{}, struct{}]{
				Process: func(_ context.Context, env Env, _ struct{}) error {
					err := env.Publish("first", "event")
					if !errors.Is(err, firstFailure) {
						test.Errorf("first Publish returned %v, want %v", err, firstFailure)
					}
					if scenario.returnError {
						return err
					}
					if err := env.Publish("second", "event"); !errors.Is(err, secondFailure) {
						test.Errorf("second Publish returned %v, want %v", err, secondFailure)
					}
					return nil
				},
			}
			err := endpoint.process(runtime, Services{}, job[struct{}]{})
			if !errors.Is(err, firstFailure) {
				test.Errorf("transaction returned %v, want %v", err, firstFailure)
			}
			if store.committed {
				test.Error("the transaction committed after a failed Publish")
			}
		})
	}
}

type refusingPublishTransaction struct {
	platform.Tx
	failures []error
}

func (transaction *refusingPublishTransaction) Publish(string, platform.Message) error {
	failure := transaction.failures[0]
	transaction.failures = transaction.failures[1:]
	return failure
}

type publishTestStore struct {
	platform.Store
	transaction platform.Tx
	committed   bool
}

func (store *publishTestStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	err := work(store.transaction)
	store.committed = err == nil
	return err
}
