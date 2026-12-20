package platform

import (
	"context"
	"time"
)

// Outbound is an immutable event staged for delivery in the business transaction.
type Outbound struct {
	ID        string
	Topic     string
	Region    string
	Tenant    string
	TraceID   string
	Body      []byte
	CreatedAt time.Time
}

// Delivery identifies one event's delivery to one sink and its current attempt.
type Delivery struct {
	ID        string
	MessageID string
	Sink      string
	Attempt   int
	Replay    int
}

// DeliveryKey is the outside identity of an event and its destination.
func (event Outbound) DeliveryKey(delivery Delivery) string {
	if delivery.Sink == "" {
		return event.ID
	}
	return event.ID + ":" + delivery.Sink
}

// OutboxTx stages a delivery and its job in the transaction that staged the event.
type OutboxTx interface {
	InsertDelivery(ctx context.Context, delivery Delivery, attempts int) error
}

// ReplayTx locks an original delivery in the transaction's city and assigns its next replay number.
type ReplayTx interface {
	OutboxTx
	LockReplay(ctx context.Context, id, sink, region string) (Delivery, error)
}

// RelayTx reads and finalizes an outbox delivery inside a store transaction.
type RelayTx interface {
	DeliveryTenant(ctx context.Context, job JobRef, id string, region string) (string, error)
	LoadDelivery(ctx context.Context, job JobRef, id string) (Delivery, Outbound, string, error)
	FinishDelivery(ctx context.Context, job JobRef, id string, attempt int, code string) error
}

// RelayJobs registers each sink's worker before the job adapter starts.
type RelayJobs interface {
	Jobs
	RegisterRelay(queue string, workers int, work func(ctx context.Context, job JobRef, id string, attempt, limit int, persistTimeout time.Duration) error) error
}

// Sink sends a delivery with at most one transport attempt per job.
type Sink interface {
	Send(ctx context.Context, event Outbound, delivery Delivery) error
}

// Sinks resolves the runtime's registered delivery destinations.
type Sinks interface {
	Lookup(name string) (Sink, bool)
}

// DeliveryState is the recorded status of a delivery.
type DeliveryState struct {
	DeliveryID string
	State      string
	Attempts   int
	UpdatedAt  time.Time
	ErrorCode  string
}

// Deliveries reads delivery status within a tenant's scope.
type Deliveries interface {
	Status(ctx context.Context, tenant string, deliveryID string) (DeliveryState, error)
}

// OutboxAlert describes one unsent delivery selected for an operational alert.
type OutboxAlert struct {
	Tenant, EventID, DeliveryID, Sink, State, ErrorCode, TraceID string
	Age                                                          time.Duration
}

// OutboxUpkeepStore reports committed alert claims and removes eligible sent events.
type OutboxUpkeepStore interface {
	UpkeepOutbox(ctx context.Context, region string, now time.Time, retainSent, alertAfter, alertEvery time.Duration, report func(OutboxAlert)) error
}

// OutboxUpkeepJobs registers the regional upkeep worker before the job adapter starts.
type OutboxUpkeepJobs interface {
	RegisterOutboxUpkeep(every time.Duration, work func(context.Context) error) error
}
