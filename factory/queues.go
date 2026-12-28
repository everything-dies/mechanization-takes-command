package factory

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// ---- Consumers (rules 10, 18, 21, 22) -------------------------------------------------------------------------

type deliveryWork = func(context.Context, platform.Tx, platform.Message) error

// Consumer says how the build consumes one topic with Identify or Stamp, Handle and Poison.
type Consumer struct {
	name         string
	push         bool
	Topic        string
	Attempts     int // deliveries before a message goes to the dead letter queue
	Concurrency  int
	semaphore    *semaphore.Weighted
	Identify     func(platform.Message) string
	Stamp        func(platform.Message) (string, time.Time)
	Tenant       func(context.Context, platform.Message) (string, error)
	Shared       []string
	Handle       func(ctx context.Context, tx platform.Tx, message platform.Message) error
	prepare      func(context.Context, platform.Message) (deliveryWork, error)
	file         bool
	prepareFlow  func(*Consumer)
	completeFlow func(context.Context, string) error
	Poison       func(err error) bool
}

// ErrNoTenant marks a message that goes to the dead letter queue at once because it lacks a city tenant.
var ErrNoTenant = errors.New("the message has no tenant")

const handledTable = documents.Handled

// Handler returns the queue or push delivery handler for the topic. It limits in-flight
// deliveries and commits Handle with its deduplication marker or watermark in the city's transaction.
func (runtime *Runtime) Handler(consumer Consumer) platform.Handler {
	if consumer.Concurrency > 0 {
		consumer.semaphore = semaphore.NewWeighted(int64(consumer.Concurrency))
	}
	scope := featureScope{name: consumer.name, shared: consumer.Shared}
	if consumer.Stamp != nil {
		// Overlapping watermark writes must retry against a fresh snapshot.
		scope.isolation = platform.RepeatableRead
	}
	return func(ctx context.Context, message platform.Message) error {
		if message.TraceID == "" {
			message.TraceID = NewID()
		}
		ctx = runtime.metricContext(platform.WithTrace(ctx, message.TraceID), scope)
		started := time.Now()
		outcome, err := runtime.consume(ctx, consumer, &message)
		metricOutcome := outcome
		switch outcome {
		case "stale":
			metricOutcome = outcomeSkipped
		case "already handled":
			metricOutcome = outcomeDuplicate
		case "dead letter":
			metricOutcome = "dead"
		}
		runtime.recordUnit(ctx, started, "message", metricOutcome)
		status := 0
		if consumer.push {
			status = pushStatus(err)
		}
		runtime.Log(ctx, "consume "+consumer.Topic, message.Tenant, status, map[string]any{"message": message.ID, "attempt": message.Attempt, "outcome": outcome})
		return err
	}
}

func (runtime *Runtime) consume(ctx context.Context, consumer Consumer, message *platform.Message) (string, error) {
	if consumer.semaphore != nil {
		if err := consumer.semaphore.Acquire(ctx, 1); err != nil {
			return "retry", err
		}
		defer consumer.semaphore.Release(1)
	}
	if consumer.prepareFlow != nil {
		consumer.prepareFlow(&consumer)
	}
	if consumer.Tenant != nil {
		tenant, err := consumer.Tenant(ctx, *message)
		if err != nil {
			if _, field := errors.AsType[platform.FieldError](err); field {
				return runtime.deadLetter(ctx, *message, err)
			}
			if _, field := errors.AsType[*platform.FieldError](err); field {
				return runtime.deadLetter(ctx, *message, ErrMalformed)
			}
			message.Tenant = ""
			return runtime.consumerFailure(ctx, consumer, message, err)
		}
		message.Tenant = tenant
	}
	if !validTenant(message.Tenant) {
		return runtime.deadLetter(ctx, *message, ErrNoTenant)
	}
	key := message.ID
	var at time.Time
	if consumer.Stamp != nil {
		key, at = consumer.Stamp(*message)
		if key == "" || at.IsZero() {
			return runtime.deadLetter(ctx, *message, ErrMalformed)
		}
	} else if consumer.Identify != nil {
		key = consumer.Identify(*message)
	}
	var err error
	if consumer.prepare != nil && !consumer.file {
		consumer.Handle, err = consumer.prepare(ctx, *message)
		if err != nil {
			return runtime.consumerFailure(ctx, consumer, message, err)
		}
	}
	switch {
	case consumer.completeFlow != nil:
		err = consumer.completeFlow(ctx, message.Tenant)
	case consumer.Stamp != nil:
		err = runtime.consumeLatest(ctx, consumer, *message, key, at)
	case consumer.file:
		err = runtime.consumeFile(ctx, consumer, *message, key)
	default:
		err = runtime.consumeOnce(ctx, consumer, *message, key)
	}
	switch {
	case err == nil:
		return "handled", nil
	case errors.Is(err, errStale):
		return "stale", nil
	case errors.Is(err, errHandled):
		return "already handled", nil
	case errors.Is(err, errRegionalBusy), errors.Is(err, platform.ErrRegionalLockLost), errors.Is(err, ErrNewerStateVersion):
		return "retry", err
	default:
		return runtime.consumerFailure(ctx, consumer, message, err)
	}
}

func (runtime *Runtime) consumeOnce(ctx context.Context, consumer Consumer, message platform.Message, id string) error {
	return runtime.transaction(ctx, message.Tenant, func(tx *traced) error {
		name := consumer.Topic + "/" + id
		if err := tx.raw.Lock(handledTable, name); err != nil {
			return err
		}
		var seen bool
		if _, err := tx.raw.Get(handledTable, name, &seen); err == nil {
			return errHandled
		} else if !errors.Is(err, platform.ErrNotFound) {
			return err
		}
		if err := consumer.Handle(ctx, tx, message); err != nil {
			return err
		}
		_, err := tx.raw.Put(handledTable, name, true, platform.Absent)
		return err
	})
}

var errRegionalBusy = fmt.Errorf("%w: regional lock is busy", platform.ErrUnavailable)

func (runtime *Runtime) consumeFile(ctx context.Context, consumer Consumer, message platform.Message, id string) error {
	locker, ok := runtime.Deps.Store.(regionalLocker)
	if !ok {
		return fmt.Errorf("%w: file consumption requires regional lock support", platform.ErrUnavailable)
	}
	acquired, err := locker.WithRegionalLock(ctx, runtime.Deps.Region, consumer.name, func(preparation context.Context) error {
		var err error
		consumer.Handle, err = consumer.prepare(preparation, message)
		return err
	}, func(commit context.Context) error {
		return runtime.consumeOnce(commit, consumer, message, id)
	})
	if err == nil && !acquired {
		return errRegionalBusy
	}
	return err
}

type regionalLocker interface {
	WithRegionalLock(context.Context, string, string, func(context.Context) error, func(context.Context) error) (bool, error)
}

func (runtime *Runtime) consumeLatest(ctx context.Context, consumer Consumer, message platform.Message, key string, at time.Time) error {
	return runtime.transaction(ctx, message.Tenant, func(tx *traced) error {
		stamps, ok := tx.raw.(interface {
			AdvanceConsumerStamp(consumer, key string, at time.Time) (bool, error)
		})
		if !ok {
			return fmt.Errorf("%w: latest mode requires consumer watermark support", platform.ErrUnavailable)
		}
		advanced, err := stamps.AdvanceConsumerStamp(cmp.Or(consumer.name, consumer.Topic), key, at.Truncate(time.Microsecond))
		if err != nil {
			return err
		}
		if !advanced {
			return errStale
		}
		return consumer.Handle(ctx, tx, message)
	})
}

func (runtime *Runtime) consumerFailure(ctx context.Context, consumer Consumer, message *platform.Message, err error) (string, error) {
	conflict := consumer.Stamp != nil && errors.Is(err, platform.ErrConflict)
	if !conflict && consumer.Poison != nil && consumer.Poison(err) {
		return runtime.deadLetter(ctx, *message, err)
	}
	if store, ok := runtime.Deps.Store.(pushAttemptStore); ok && message.Attempt == 0 {
		attempt, countError := store.RecordPushFailure(ctx, message.Tenant, consumer.Topic, message.ID)
		if countError != nil {
			return "retry", countError
		}
		message.Attempt = attempt
	}
	if message.Attempt >= max(consumer.Attempts, 1) {
		return runtime.deadLetter(ctx, *message, err)
	}
	return "retry", err
}

func (runtime *Runtime) registerConsumer(service *Service, consumer Consumer, push PushIngress, feature featureMount, routes ...string) error {
	if consumer.Topic == "" {
		return fmt.Errorf("feature %q needs a topic", feature.name)
	}
	if slices.ContainsFunc(service.features, func(existing featureMount) bool { return existing.topic == consumer.Topic }) {
		return fmt.Errorf("two features consume %s", consumer.Topic)
	}
	feature.topic = consumer.Topic
	feature.fileConsumer = consumer.file
	if push != (PushIngress{}) {
		return runtime.registerPush(service, consumer, push, feature, routes...)
	}
	service.Subscriptions[consumer.Topic] = platform.Subscription{Topic: consumer.Topic, Concurrency: consumer.Concurrency, Handler: runtime.Handler(consumer)}
	return service.declare(feature, routes...)
}

var errHandled = errors.New("already handled")
var errStale = errors.New("stale")

func (runtime *Runtime) deadLetter(ctx context.Context, message platform.Message, cause error) (string, error) {
	if err := runtime.Deps.Queue.DeadLetter(ctx, message, safeReason(cause)); err != nil {
		return "retry", err
	}
	runtime.recordAbsorbed(ctx, "dead-letter")
	return "dead letter", nil
}

// safeReason keeps the error's kind, never its details (rule 20).
func safeReason(err error) string {
	status, message := Answer(err)
	if errors.Is(err, ErrNoTenant) {
		return ErrNoTenant.Error()
	}
	return fmt.Sprintf("%d: %s", status, message)
}

// ---- Projections (rule 19) ------------------------------------------------------------------------------------

// Event is one change a read model follows. Sequence orders the events of one key, from 1.
type Event struct {
	Key      string          `json:"key"`
	Sequence int64           `json:"sequence"`
	Body     json.RawMessage `json:"body"`
}

type view struct {
	Applied int64           `json:"applied"`
	Value   json.RawMessage `json:"value"`
	Waiting map[int64]Event `json:"waiting,omitempty"`
}

// Project applies an event to the read model of its key, once and in order. An event that arrives early waits
// inside the view until the events before it arrive; an event already applied is skipped. project is the feature's
// contract: it turns the current value and one event into the next value.
func Project[V any](tx platform.Tx, table string, event Event, project func(current V, event Event) (V, error)) error {
	_, err := projectEvent(tx, table, event, project)
	return err
}

func projectEvent[V any](tx platform.Tx, table string, event Event, project func(current V, event Event) (V, error)) (bool, error) {
	var stored view
	version, err := tx.Get(table, event.Key, &stored)
	if errors.Is(err, platform.ErrNotFound) {
		version = platform.Absent
	} else if err != nil {
		return false, err
	}
	if event.Sequence <= stored.Applied {
		return false, nil
	}
	if stored.Waiting == nil {
		stored.Waiting = map[int64]Event{}
	}
	stored.Waiting[event.Sequence] = event
	for {
		next, ok := stored.Waiting[stored.Applied+1]
		if !ok {
			break
		}
		var current V
		if len(stored.Value) > 0 {
			if decodeError := json.Unmarshal(stored.Value, &current); decodeError != nil {
				return false, decodeError
			}
		}
		updated, projectionError := project(current, next)
		if projectionError != nil {
			return false, projectionError
		}
		encoded, encodingError := json.Marshal(updated)
		if encodingError != nil {
			return false, encodingError
		}
		stored.Value = encoded
		stored.Applied++
		delete(stored.Waiting, stored.Applied)
	}
	_, err = tx.Put(table, event.Key, stored, version)
	return err == nil, err
}

// Read returns a read model's current value.
func Read[V any](tx platform.ReadTx, table string, key string) (V, int64, error) {
	var stored view
	var value V
	if _, err := tx.Get(table, key, &stored); err != nil {
		return value, 0, err
	}
	if len(stored.Value) > 0 {
		if err := json.Unmarshal(stored.Value, &value); err != nil {
			return value, 0, err
		}
	}
	return value, stored.Applied, nil
}
