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

// Sink sends a delivery with at most one transport attempt per job.
type Sink interface {
	Send(ctx context.Context, event Outbound, delivery Delivery) error
}

// Sinks resolves the runtime's registered delivery destinations.
type Sinks interface {
	Lookup(name string) (Sink, bool)
}

// OutboxTx stages events and replays within the same transaction as the business write.
type OutboxTx interface {
	Enqueue(ctx context.Context, event Outbound, destinations []string) error
	Replay(ctx context.Context, deliveryIDs []string) error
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
