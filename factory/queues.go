package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// ---- Consumers (rules 10, 18, 21, 22) -------------------------------------------------------------------------

// Consumer says how the build consumes one topic. Identify, Handle and Poison are the feature's contracts.
type Consumer struct {
	name     string
	push     bool
	Topic    string
	Attempts int // deliveries before a message goes to the dead letter queue
	Identify func(platform.Message) string
	Tenant   func(platform.Message) (string, error)
	Shared   []string
	Handle   func(ctx context.Context, tx platform.Tx, message platform.Message) error
	Poison   func(err error) bool
}

// ErrNoTenant marks a message that goes to the dead letter queue at once because it lacks a city tenant.
var ErrNoTenant = errors.New("the message has no tenant")

const handledTable = documents.Handled

// Handler returns the platform handler that the build registers for the topic. For each delivery:
// the trace id comes from the message (or a new one); a message already handled is acknowledged and skipped;
// otherwise Handle runs inside one transaction scoped to the message's tenant, and the message is marked handled in
// the same transaction, so a crash cannot mark it without the change. A failure that Poison names, or the last
// allowed attempt, moves the message to the dead letter queue and acknowledges it, so it never blocks the next ones.
func (runtime *Runtime) Handler(consumer Consumer) platform.Handler {
	return func(ctx context.Context, message platform.Message) error {
		if message.TraceID == "" {
			message.TraceID = NewID()
		}
		ctx = platform.WithTrace(ctx, message.TraceID)
		return runtime.deliver(ctx, consumer, &message)
	}
}

func (runtime *Runtime) deliver(ctx context.Context, consumer Consumer, message *platform.Message) error {
	outcome, err := runtime.consume((featureScope{name: consumer.name, shared: consumer.Shared}).context(ctx), consumer, message)
	status := 0
	if consumer.push {
		status = pushStatus(err)
	}
	runtime.Log(ctx, "consume "+consumer.Topic, message.Tenant, status, map[string]any{"message": message.ID, "attempt": message.Attempt, "outcome": outcome})
	return err
}

func (runtime *Runtime) consume(ctx context.Context, consumer Consumer, message *platform.Message) (string, error) {
	if consumer.Tenant != nil {
		tenant, err := consumer.Tenant(*message)
		if err != nil {
			if _, field := errors.AsType[platform.FieldError](err); field {
				return runtime.deadLetter(ctx, *message, err)
			}
			if _, field := errors.AsType[*platform.FieldError](err); field {
				return runtime.deadLetter(ctx, *message, ErrMalformed)
			}
			return runtime.consumerFailure(ctx, consumer, message, err)
		}
		message.Tenant = tenant
	}
	if !validTenant(message.Tenant) {
		return runtime.deadLetter(ctx, *message, ErrNoTenant)
	}
	id := message.ID
	if consumer.Identify != nil {
		id = consumer.Identify(*message)
	}
	err := runtime.transaction(ctx, message.Tenant, func(tx *traced) error {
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
		if err := consumer.Handle(ctx, tx, *message); err != nil {
			return err
		}
		_, err := tx.raw.Put(handledTable, name, true, platform.Absent)
		return err
	})
	switch {
	case err == nil:
		return "handled", nil
	case errors.Is(err, errHandled):
		return "already handled", nil
	default:
		return runtime.consumerFailure(ctx, consumer, message, err)
	}
}

func (runtime *Runtime) consumerFailure(ctx context.Context, consumer Consumer, message *platform.Message, err error) (string, error) {
	if consumer.Poison != nil && consumer.Poison(err) {
		return runtime.deadLetter(ctx, *message, err)
	}
	if consumer.push && message.Attempt == 0 {
		attempt, countError := runtime.Deps.Store.(pushAttemptStore).RecordPushFailure(ctx, consumer.Topic, message.ID)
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

func (runtime *Runtime) registerConsumer(service *Service, consumer Consumer, push PushIngress, feature featureMount) error {
	if consumer.Topic == "" {
		return fmt.Errorf("feature %q needs a topic", feature.name)
	}
	if slices.ContainsFunc(service.features, func(existing featureMount) bool { return existing.topic == consumer.Topic }) {
		return fmt.Errorf("two features consume %s", consumer.Topic)
	}
	feature.topic = consumer.Topic
	if push != (PushIngress{}) {
		return runtime.registerPush(service, consumer, push, feature)
	}
	service.Subscriptions[consumer.Topic] = platform.Subscription{Topic: consumer.Topic, Handler: runtime.Handler(consumer)}
	return service.declare(feature)
}

var errHandled = errors.New("already handled")

func (runtime *Runtime) deadLetter(ctx context.Context, message platform.Message, cause error) (string, error) {
	if err := runtime.Deps.Queue.DeadLetter(ctx, message, safeReason(cause)); err != nil {
		return "retry", err
	}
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
