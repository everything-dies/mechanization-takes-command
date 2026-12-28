package factory

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/store"
	"go.opentelemetry.io/otel/attribute"
)

// ---- What a contract receives -----------------------------------------------------------------------------------

// Env gives a contract the current transaction, caller and scoped capabilities.
type Env struct {
	Tx     platform.Tx
	Caller platform.Identity
	Flags  Flags
	Clock  platform.Clock
	replay *replayScope
}

// Preparation binds one attempt's outside result to its transactional work.
type Preparation[T any] func(context.Context, T) (func(context.Context, Env, T) error, error)

// PrepareWork keeps the prepared value local to one invocation of Process or Handle.
func PrepareWork[T, P, D any](services D, prepare func(context.Context, D, T) (P, error), work func(context.Context, Env, T, P) error) Preparation[T] {
	return func(ctx context.Context, input T) (func(context.Context, Env, T) error, error) {
		prepared, err := prepare(ctx, services, input)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, env Env, input T) error {
			return work(ctx, env, input, prepared)
		}, nil
	}
}

// ResultPreparation binds an outside result to one tracked attempt.
type ResultPreparation[I, O any] func(context.Context, I) (func(context.Context, Env, I) (O, error), error)

// PrepareResult runs Prepare once before the retryable Process transaction.
func PrepareResult[I, P, D, O any](services D, prepare func(context.Context, D, I) (P, error), work func(context.Context, Env, I, P) (O, error)) ResultPreparation[I, O] {
	return func(ctx context.Context, input I) (func(context.Context, Env, I) (O, error), error) {
		prepared, err := prepare(ctx, services, input)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, env Env, input I) (O, error) {
			return work(ctx, env, input, prepared)
		}, nil
	}
}

// ReadEnv gives a snapshot contract a transaction opened with read-only options.
type ReadEnv struct {
	Tx platform.ReadTx
}

// NewID returns a new id for a resource.
func (Env) NewID() string { return NewID() }

// Region returns the deployment region for this transaction.
func (env Env) Region() string {
	if tx, ok := env.Tx.(*traced); ok {
		return tx.runtime.Deps.Region
	}
	return ""
}

// Publish sends an event when the transaction commits, and never if it rolls back (rule 6). The event carries the
// trace id and the tenant (rules 4, 21).
func (env Env) Publish(topic string, body any) error {
	encoded, err := json.Marshal(body)
	message := platform.Message{Body: encoded}
	if transaction, ok := env.Tx.(*traced); ok {
		if topic == auditTopic {
			record, audited := body.(auditRecord)
			if !audited {
				err = fmt.Errorf("%w: audit is reserved for the runtime", platform.ErrRejected)
			}
			message.ID = record.ID
		}
		return transaction.publish(topic, message, err)
	}
	if err != nil {
		return err
	}
	return env.Tx.Publish(topic, message)
}

// traced adds message metadata and remembers errors that must abort the transaction.
type traced struct {
	store.RelationalAccess
	raw             platform.Tx
	ctx             context.Context
	tenant          string
	shared          []string
	feature         string
	runtime         *Runtime
	publishMutex    sync.Mutex
	deliveryIDs     []string
	firstStageError error
	wroteBusiness   atomic.Bool
}

func (tx *traced) recordRows(table, operation string, count int64) {
	tx.runtime.count(tx.ctx, "store_rows_total", count, attribute.String("table", table), attribute.String("operation", operation))
}

// CheckTableWrite restricts shared table writes and keeps regional work outside city tables.
func (tx *traced) CheckTableWrite(table string, tenant bool) error {
	switch {
	case tenant && tx.tenant == "":
		return fmt.Errorf("%w: %s requires a city tenant", platform.ErrRejected, table)
	case !tenant && !slices.Contains(tx.shared, table):
		return fmt.Errorf("%w: shared table %q is not declared by this feature", platform.ErrRejected, table)
	default:
		tx.wroteBusiness.Store(true)
		return nil
	}
}

// CheckTableRowWrite refuses tenant writes outside the deployment region.
func (tx *traced) CheckTableRowWrite(table string, row any) error {
	if table != "tenants" {
		return nil
	}
	if tenant, ok := row.(store.Tenant); ok && tenant.Region == tx.runtime.Deps.Region {
		return nil
	}
	err := fmt.Errorf("%w: tenant region must match deployment region", platform.ErrRejected)
	tx.publishMutex.Lock()
	defer tx.publishMutex.Unlock()
	if tx.firstStageError == nil {
		tx.firstStageError = err
	}
	return err
}

func (tx *traced) checkDocumentName(table string) error {
	if tx.tenant == "" {
		return fmt.Errorf("%w: documents require a city tenant", platform.ErrRejected)
	}
	if documents.Reserved(table) {
		return fmt.Errorf("%w: document name %q is reserved for the runtime", platform.ErrRejected, table)
	}
	return nil
}

// Get reads a document outside the runtime's namespaces.
func (tx *traced) Get(table string, key string, value any) (int64, error) {
	if err := tx.checkDocumentName(table); err != nil {
		return 0, err
	}
	version, err := tx.raw.Get(table, key, value)
	if err == nil {
		tx.recordRows("documents", "read", 1)
	}
	return version, err
}

// Scan visits documents outside the runtime's namespaces.
func (tx *traced) Scan(table string, prefix string, each func(string, json.RawMessage) bool) error {
	if err := tx.checkDocumentName(table); err != nil {
		return err
	}
	var read int64
	err := tx.raw.Scan(table, prefix, func(key string, body json.RawMessage) bool {
		read++
		return each(key, body)
	})
	tx.recordRows("documents", "read", read)
	return err
}

// Put writes a document outside the runtime's namespaces.
func (tx *traced) Put(table string, key string, value any, expected int64) (int64, error) {
	if err := tx.checkDocumentName(table); err != nil {
		return 0, err
	}
	version, err := tx.raw.Put(table, key, value, expected)
	if err == nil {
		tx.wroteBusiness.Store(true)
		tx.recordRows("documents", "written", 1)
	}
	return version, err
}

// Delete removes a document outside the runtime's namespaces.
func (tx *traced) Delete(table string, key string) error {
	if err := tx.checkDocumentName(table); err != nil {
		return err
	}
	var err error
	if counted, ok := tx.raw.(interface {
		DeleteDocumentRows(string, string) (int64, error)
	}); ok {
		var deleted int64
		deleted, err = counted.DeleteDocumentRows(table, key)
		if err == nil {
			tx.recordRows("documents", "written", deleted)
		}
	} else {
		err = tx.raw.Delete(table, key)
	}
	if err == nil {
		tx.wroteBusiness.Store(true)
	}
	return err
}

// Lock locks a document outside the runtime's namespaces.
func (tx *traced) Lock(table string, key string) error {
	if err := tx.checkDocumentName(table); err != nil {
		return err
	}
	return tx.raw.Lock(table, key)
}

func (tx *traced) Publish(topic string, message platform.Message) error {
	var err error
	if topic == auditTopic {
		err = fmt.Errorf("%w: audit is reserved for the runtime", platform.ErrRejected)
	}
	return tx.publish(topic, message, err)
}

func (tx *traced) publish(topic string, message platform.Message, err error) error {
	tx.publishMutex.Lock()
	defer tx.publishMutex.Unlock()
	if err == nil {
		if tx.tenant == "" && topic != auditTopic {
			err = errReservedTenant
		} else {
			if message.ID == "" {
				message.ID = NewID()
			}
			if message.TraceID == "" {
				message.TraceID = platform.TraceID(tx.ctx)
			}
			message.Topic = topic
			message.Tenant = tx.tenant
			if message.Tenant == "" {
				message.Tenant = regionalTenant
			}
			message.Region = tx.runtime.Deps.Region
			err = tx.stageEvent(message)
			if err == nil && topic != auditTopic {
				tx.wroteBusiness.Store(true)
			}
		}
	}
	if tx.firstStageError == nil {
		tx.firstStageError = err
	}
	return err
}

func (tx *traced) stageEvent(message platform.Message) error {
	sinks := tx.runtime.outboxRoutes[message.Topic]
	if message.Topic != auditTopic {
		events := tx.runtime.featureEvents[tx.feature]
		if !slices.Contains(events, message.Topic) {
			return fmt.Errorf("%w: event %q is not declared by this feature", platform.ErrRejected, message.Topic)
		}
	}
	if err := tx.raw.Publish(message.Topic, message); err != nil {
		return err
	}
	if len(sinks) == 0 {
		return nil
	}
	outbox, ok := tx.raw.(platform.OutboxTx)
	if !ok {
		return fmt.Errorf("%w: mapped events require a transactional outbox", platform.ErrRejected)
	}
	for _, sink := range sinks {
		delivery := platform.Delivery{ID: NewID(), MessageID: message.ID, Sink: sink}
		if err := outbox.InsertDelivery(tx.ctx, delivery, tx.runtime.outboxAttempts[sink]); err != nil {
			return err
		}
		tx.deliveryIDs = append(tx.deliveryIDs, delivery.ID)
	}
	return nil
}

// ---- Policies per dependency ----------------------------------------------------------------------------------

// DefaultPolicy is the policy of a dependency that feature.json does not name.
func DefaultPolicy(dependency string) Policy {
	return Policy{Dependency: dependency, Attempts: 3, Base: 100 * time.Millisecond, Max: 2 * time.Second,
		Timeout: 2 * time.Second, Failures: 5, Cooldown: 30 * time.Second}
}

func policyOf(policies map[string]Policy, dependency string) Policy {
	return mergePolicy(DefaultPolicy(dependency), policies[dependency])
}
