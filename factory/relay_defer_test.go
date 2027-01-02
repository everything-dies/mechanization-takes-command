package factory

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

type relayDeferStore struct {
	lookupErr error
	loadErr   error
	finishErr error
}

func (s *relayDeferStore) Pending(context.Context) ([]string, error) { return nil, nil }

func (s *relayDeferStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(&relayDeferTx{store: s})
}

type relayDeferTx struct {
	store *relayDeferStore
}

func (*relayDeferTx) Get(string, string, any) (int64, error)                        { return 0, platform.ErrNotFound }
func (*relayDeferTx) Scan(string, string, func(string, json.RawMessage) bool) error { return nil }
func (*relayDeferTx) Put(string, string, any, int64) (int64, error)                 { return 1, nil }
func (*relayDeferTx) Delete(string, string) error                                   { return nil }
func (*relayDeferTx) Lock(string, string) error                                     { return nil }
func (*relayDeferTx) Publish(string, platform.Message) error                        { return nil }

func (tx *relayDeferTx) DeliveryTenant(context.Context, platform.JobRef, string, string) (string, error) {
	if tx.store.lookupErr != nil {
		return "", tx.store.lookupErr
	}
	return "lisbon", nil
}

func (tx *relayDeferTx) LoadDelivery(context.Context, platform.JobRef, string) (platform.Delivery, platform.Outbound, string, error) {
	if tx.store.loadErr != nil {
		return platform.Delivery{}, platform.Outbound{}, "", tx.store.loadErr
	}
	return platform.Delivery{ID: "del-1", MessageID: "msg-1", Sink: "webhook"},
		platform.Outbound{ID: "msg-1", Topic: "orders", Tenant: "lisbon", TraceID: "tr-1"},
		"pending", nil
}

func (tx *relayDeferTx) FinishDelivery(context.Context, platform.JobRef, string, int, string) error {
	return tx.store.finishErr
}

type relayDeferJobs struct{}

func (*relayDeferJobs) Insert(context.Context, platform.Tx, platform.JobSpec) (platform.JobRef, error) {
	return platform.JobRef{}, nil
}
func (*relayDeferJobs) State(context.Context, platform.Tx, platform.JobRef) (platform.JobState, error) {
	return platform.JobState{}, nil
}
func (*relayDeferJobs) FenceAttempt(context.Context, platform.Tx, platform.JobRef, int) error {
	return nil
}
func (*relayDeferJobs) Complete(context.Context, platform.Tx, platform.JobRef) error { return nil }
func (*relayDeferJobs) Start(context.Context) error                                  { return nil }
func (*relayDeferJobs) Stop(context.Context) error                                   { return nil }

type relayCountingSink struct {
	err   error
	calls int
}

func (s *relayCountingSink) Send(context.Context, platform.Outbound, platform.Delivery) error {
	s.calls++
	return s.err
}

func TestRelayDefersOnTransientStoreErrors(t *testing.T) {
	job := platform.JobRef{ID: 42, Queue: "webhook"}

	t.Run("transient lookup error defers without calling sink", func(t *testing.T) {
		sink := &relayCountingSink{}
		rt := New(platform.Dependencies{Store: &relayDeferStore{lookupErr: platform.ErrRetryTransaction}, Jobs: &relayDeferJobs{}})
		err := rt.relay(t.Context(), sink, job, "del-1", 5, 5, time.Second)
		if !errors.Is(err, platform.ErrDeferJob) {
			t.Fatalf("got %v, want ErrDeferJob", err)
		}
		if sink.calls != 0 {
			t.Fatalf("sink called %d times, want 0", sink.calls)
		}
	})

	t.Run("transient load error defers without calling sink", func(t *testing.T) {
		sink := &relayCountingSink{}
		rt := New(platform.Dependencies{Store: &relayDeferStore{loadErr: platform.ErrUnavailable}, Jobs: &relayDeferJobs{}})
		err := rt.relay(t.Context(), sink, job, "del-1", 5, 5, time.Second)
		if !errors.Is(err, platform.ErrDeferJob) {
			t.Fatalf("got %v, want ErrDeferJob", err)
		}
		if sink.calls != 0 {
			t.Fatalf("sink called %d times, want 0", sink.calls)
		}
	})

	t.Run("transient finish error after successful send defers instead of exhausting", func(t *testing.T) {
		sink := &relayCountingSink{}
		rt := New(platform.Dependencies{Store: &relayDeferStore{finishErr: platform.ErrUnavailable}, Jobs: &relayDeferJobs{}})
		err := rt.relay(t.Context(), sink, job, "del-1", 5, 5, time.Second)
		if !errors.Is(err, platform.ErrDeferJob) {
			t.Fatalf("got %v, want ErrDeferJob", err)
		}
		if sink.calls != 1 {
			t.Fatalf("sink called %d times, want 1", sink.calls)
		}
	})

	t.Run("transient sink error still returns ErrUnavailable to consume attempt", func(t *testing.T) {
		sink := &relayCountingSink{err: platform.ErrUnavailable}
		rt := New(platform.Dependencies{Store: &relayDeferStore{}, Jobs: &relayDeferJobs{}})
		err := rt.relay(t.Context(), sink, job, "del-1", 1, 5, time.Second)
		if !errors.Is(err, platform.ErrUnavailable) {
			t.Fatalf("got %v, want ErrUnavailable", err)
		}
		if sink.calls != 1 {
			t.Fatalf("sink called %d times, want 1", sink.calls)
		}
	})
}
