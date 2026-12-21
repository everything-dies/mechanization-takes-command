package platform

import (
	"context"
	"encoding/json"
	"net/http"
)

// Message is one queue message. Delivery is at least once: the same message may arrive more than once.
type Message struct {
	ID      string          `json:"id"`
	Topic   string          `json:"topic"`
	Body    json.RawMessage `json:"body"`
	TraceID string          `json:"traceId"`
	Tenant  string          `json:"tenant"`
	Region  string          `json:"-"`       // regional outbox metadata
	Attempt int             `json:"attempt"` // 1 on the first delivery
}

// Handler consumes one message. A nil error acknowledges it. An error asks for a redelivery.
type Handler func(ctx context.Context, message Message) error

// Queue inspects topics, sends messages and keeps the dead letters.
type Queue interface {
	QueueInspector
	Publish(ctx context.Context, topic string, message Message) error
	// DeadLetter moves a message out of the topic for good, with a reason, so later messages are not blocked.
	DeadLetter(ctx context.Context, message Message, reason string) error
}

// Webhook is one request to a partner's webhook address.
type Webhook struct {
	Headers map[string]string `json:"headers"`
	Body    []byte            `json:"body"`
}

// PartnerCredentials describes inbound verification and identifies the partner's tenant and grants.
type PartnerCredentials struct {
	ID      string
	Tenant  string
	Grants  map[string][]string
	Secrets []string
	Active  bool
}

// Partners looks up partner credentials and sends partner webhooks.
type Partners interface {
	Lookup(ctx context.Context, partnerID string) (PartnerCredentials, bool, error)
	Send(ctx context.Context, partner string, webhook Webhook) error
}

// PushHandshake carries the details needed to confirm a push subscription.
type PushHandshake struct {
	ConfirmURL  string
	Challenge   []byte
	ContentType string
}

// PushEnvelope holds a subscription handshake or a delivered message.
type PushEnvelope struct {
	Handshake *PushHandshake
	Message   Message
}

// PushProtocol verifies and unwraps push requests and confirms subscriptions.
type PushProtocol interface {
	// Decode returns ErrUnauthenticated for invalid authentication or ErrMalformedPush for a malformed envelope.
	Decode(ctx context.Context, request *http.Request) (PushEnvelope, error)
	// Confirm writes the entire handshake response. Return an error before writing the response.
	// An OPTIONS request has no decoded handshake.
	Confirm(ctx context.Context, request *http.Request, handshake *PushHandshake, response http.ResponseWriter) error
}

// Subscription describes a pull consumer. Zero concurrency selects the broker default.
type Subscription struct {
	Topic       string
	Concurrency int
	Handler     Handler
}

// QueueInspector reports whether a topic or subscription exists in the region.
type QueueInspector interface {
	Exists(ctx context.Context, topic string) (bool, error)
}
