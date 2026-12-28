package syncdrivergroups

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"example.com/checkout/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type store struct{ platform.Store }

func (store) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(tx{})
}

type tx struct{ platform.Tx }

func (tx) Lock(string, string) error                     { return nil }
func (tx) Get(string, string, any) (int64, error)        { return 0, platform.ErrNotFound }
func (tx) Put(string, string, any, int64) (int64, error) { return 1, nil }

func TestGeneratedDeliveryRetriesDriverSchemaNotFound(test *testing.T) {
	const topic = "driver-schema.groups"
	const outsideAttempts = 2
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			writer.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(writer, `{"code":"not_found","message":"group not ready"}`)
			return
		}
		_, _ = io.WriteString(writer, `{"id":"commuters","revision":"1","name":"Commuters"}`)
	}))
	defer server.Close()
	client, err := app.NewDriverSchema(server.URL)
	if err != nil {
		test.Fatal(err)
	}
	queue := &fake.Queue{Topics: map[string]bool{topic: true}}
	service, err := factory.BuildWithServices(platform.Dependencies{
		Store: store{}, Queue: queue, Clock: fake.NewClock(), Logger: &fake.Logger{},
	}, app.Services{DriverSchema: client}, Mount)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	defer func() {
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	}()
	message := platform.Message{Topic: topic, ID: "delivery", Tenant: "lisbon", Attempt: 1, Body: []byte(`{"group":"commuters"}`)}
	err = service.Subscriptions[topic].Handler(test.Context(), message)
	if err != nil || calls.Load() != outsideAttempts || len(queue.DeadLetters()) != 0 {
		test.Fatalf("delivery: %v, outside attempts: %d, dead letters: %v", err, calls.Load(), queue.DeadLetters())
	}
	if factory.DefaultTransient(platform.ErrNotFound) || !Transient(errors.Join(platform.ErrNotFound)) {
		test.Fatal("the declared retry decision must differ from the default")
	}
}
