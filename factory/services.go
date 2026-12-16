package factory

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// ---- What a contract receives -----------------------------------------------------------------------------------

// Services contains the clock and the outside service handles supplied by generation.
type Services struct {
	Clock platform.Clock
}

// Env gives a contract the current transaction, caller and scoped capabilities.
type Env struct {
	Tx     platform.Tx
	Caller platform.Identity
	Files  platform.Files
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
	platform.Tx
	ctx               context.Context
	tenant            string
	publishMutex      sync.Mutex
	firstPublishError error
}

// RelationalRows forwards the internal backend through the transaction wrapper.
func (tx *traced) RelationalRows(access relational.Access) relational.Rows {
	return relational.Open(tx.Tx, access)
}

func (tx *traced) Publish(topic string, message platform.Message) error {
	return tx.publish(topic, message, nil)
}

func (tx *traced) publish(topic string, message platform.Message, err error) error {
	tx.publishMutex.Lock()
	defer tx.publishMutex.Unlock()
	if err == nil {
		if message.ID == "" {
			message.ID = NewID()
		}
		if message.TraceID == "" {
			message.TraceID = platform.TraceID(tx.ctx)
		}
		message.Topic = topic
		message.Tenant = tx.tenant
		err = tx.Tx.Publish(topic, message)
	}
	if tx.firstPublishError == nil {
		tx.firstPublishError = err
	}
	return err
}

// ---- Policies per dependency ----------------------------------------------------------------------------------

// DefaultPolicy is the policy of a dependency that feature.json does not name.
func DefaultPolicy(dependency string) Policy {
	return Policy{Dependency: dependency, Attempts: 3, Base: 100 * time.Millisecond, Max: 2 * time.Second,
		Timeout: 2 * time.Second, Failures: 5, Cooldown: 30 * time.Second}
}

func policyOf(policies map[string]Policy, dependency string) Policy {
	policy, found := policies[dependency]
	if !found {
		return DefaultPolicy(dependency)
	}
	policy.Dependency = dependency
	return policy
}
