package factory

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
)

// ---- What a contract receives -----------------------------------------------------------------------------------

// Env gives a contract the current transaction, caller and scoped capabilities.
type Env struct {
	Tx     platform.Tx
	Caller platform.Identity
	Flags  Flags
	Services
}

// ReadEnv gives a snapshot contract a transaction opened with read-only options.
type ReadEnv struct {
	Tx platform.ReadTx
}

// NewID returns a new id for a resource.
func (Env) NewID() string { return NewID() }

// Publish sends an event when the transaction commits, and never if it rolls back (rule 6). The event carries the
// trace id and the tenant (rules 4, 21).
func (env Env) Publish(topic string, body any) error {
	encoded, err := json.Marshal(body)
	message := platform.Message{Body: encoded}
	if transaction, ok := env.Tx.(*traced); ok {
		return transaction.publish(topic, message, err)
	}
	if err != nil {
		return err
	}
	return env.Tx.Publish(topic, message)
}

// traced adds message metadata and remembers the first enqueue error.
type traced struct {
	store.RelationalAccess
	raw               platform.Tx
	ctx               context.Context
	tenant            string
	shared            []string
	runtime           *Runtime
	publishMutex      sync.Mutex
	firstPublishError error
}

// CheckTableWrite restricts shared table writes and keeps regional work outside city tables.
func (tx *traced) CheckTableWrite(table string, tenant bool) error {
	switch {
	case tenant && tx.tenant == "":
		return fmt.Errorf("%w: %s requires a city tenant", platform.ErrRejected, table)
	case !tenant && !slices.Contains(tx.shared, table):
		return fmt.Errorf("%w: shared table %q is not declared by this feature", platform.ErrRejected, table)
	default:
		return nil
	}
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
	return tx.raw.Get(table, key, value)
}

// Scan visits documents outside the runtime's namespaces.
func (tx *traced) Scan(table string, prefix string, each func(string, json.RawMessage) bool) error {
	if err := tx.checkDocumentName(table); err != nil {
		return err
	}
	return tx.raw.Scan(table, prefix, each)
}

// Put writes a document outside the runtime's namespaces.
func (tx *traced) Put(table string, key string, value any, expected int64) (int64, error) {
	if err := tx.checkDocumentName(table); err != nil {
		return 0, err
	}
	return tx.raw.Put(table, key, value, expected)
}

// Delete removes a document outside the runtime's namespaces.
func (tx *traced) Delete(table string, key string) error {
	if err := tx.checkDocumentName(table); err != nil {
		return err
	}
	return tx.raw.Delete(table, key)
}

// Lock locks a document outside the runtime's namespaces.
func (tx *traced) Lock(table string, key string) error {
	if err := tx.checkDocumentName(table); err != nil {
		return err
	}
	return tx.raw.Lock(table, key)
}

func (tx *traced) Publish(topic string, message platform.Message) error {
	return tx.publish(topic, message, nil)
}

func (tx *traced) publish(topic string, message platform.Message, err error) error {
	tx.publishMutex.Lock()
	defer tx.publishMutex.Unlock()
	if err == nil {
		if tx.tenant == "" {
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
			message.Region = tx.runtime.Deps.Region
			err = tx.stageEvent(message)
		}
	}
	if tx.firstPublishError == nil {
		tx.firstPublishError = err
	}
	return err
}

func (tx *traced) stageEvent(message platform.Message) error {
	if err := tx.raw.Publish(message.Topic, message); err != nil {
		return err
	}
	sinks := tx.runtime.outboxRoutes[message.Topic]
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
