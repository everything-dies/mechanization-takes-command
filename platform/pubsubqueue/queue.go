// Package pubsubqueue adapts Google Pub/Sub subscriptions to platform.Queue.
package pubsubqueue

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	gcp "cloud.google.com/go/pubsub/v2"
	pubsubapi "cloud.google.com/go/pubsub/v2/apiv1"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/googleapis/gax-go/v2"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/batcher"
	"gocloud.dev/pubsub/gcppubsubv2"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type noRetry struct{}

func (noRetry) Retry(error) (time.Duration, bool) { return 0, false }

// Queue is a Pub/Sub queue adapter. Topic names are also subscription names.
type Queue struct {
	client          *gcp.Client
	deadLetterTopic string
	mu              sync.Mutex
	topics          map[string]*pubsub.Topic
}

var _ platform.Queue = (*Queue)(nil)

// New creates a Pub/Sub client with RPC retries disabled.
func New(ctx context.Context, project, deadLetterTopic string, options ...option.ClientOption) (*Queue, error) {
	singleAttempt := []gax.CallOption{gax.WithRetry(func() gax.Retryer { return noRetry{} })}
	config := &gcp.ClientConfig{
		TopicAdminCallOptions: &pubsubapi.TopicAdminCallOptions{Publish: singleAttempt},
		SubscriptionAdminCallOptions: &pubsubapi.SubscriptionAdminCallOptions{
			GetSubscription: singleAttempt, Acknowledge: singleAttempt, ModifyAckDeadline: singleAttempt, StreamingPull: singleAttempt,
		},
	}
	options = append(options[:len(options):len(options)], option.WithGRPCDialOption(grpc.WithDisableRetry()))
	client, err := gcp.NewClientWithConfig(ctx, project, config, options...)
	if err != nil {
		return nil, err
	}
	return &Queue{client: client, deadLetterTopic: deadLetterTopic, topics: make(map[string]*pubsub.Topic)}, nil
}

// Exists checks for the subscription named by topic.
func (queue *Queue) Exists(ctx context.Context, topic string) (bool, error) {
	if !strings.HasPrefix(topic, "projects/") {
		topic = "projects/" + queue.client.Project() + "/subscriptions/" + topic
	}
	_, err := queue.client.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{Subscription: topic})
	if status.Code(err) == codes.NotFound {
		return false, nil
	}
	return err == nil, err
}

// Message converts a Go CDK delivery to the platform envelope.
func Message(received *pubsub.Message) platform.Message {
	return platform.Message{ID: received.LoggableID, Body: received.Body, Tenant: received.Metadata["tenant"], TraceID: received.Metadata["trace-id"]}
}

// OpenSubscription opens a Go CDK subscription for a topic-named subscription.
func (queue *Queue) OpenSubscription(topic string) *pubsub.Subscription {
	return gcppubsubv2.OpenSubscription(queue.client, topic, nil)
}

// Publish sends the body and its envelope attributes to topic.
func (queue *Queue) Publish(ctx context.Context, topic string, message platform.Message) error {
	return queue.send(ctx, topic, message, nil)
}

// DeadLetter publishes the original message with the safe reason from the consumer.
func (queue *Queue) DeadLetter(ctx context.Context, message platform.Message, reason string) error {
	return queue.send(ctx, queue.deadLetterTopic, message, &reason)
}

func (queue *Queue) send(ctx context.Context, name string, message platform.Message, reason *string) error {
	queue.mu.Lock()
	if queue.topics == nil {
		queue.mu.Unlock()
		return net.ErrClosed
	}
	topic := queue.topics[name]
	if topic == nil {
		topic = gcppubsubv2.OpenTopic(queue.client, name, &gcppubsubv2.TopicOptions{
			BatcherOptions: batcher.Options{MaxBatchSize: 1},
		})
		queue.topics[name] = topic
	}
	queue.mu.Unlock()
	metadata := map[string]string{"tenant": message.Tenant, "trace-id": message.TraceID, "message-id": message.ID}
	if reason != nil {
		metadata["reason"] = *reason
	}
	return topic.Send(ctx, &pubsub.Message{Body: message.Body, Metadata: metadata})
}

// Close drains publishers and closes the client after Run has returned.
func (queue *Queue) Close(ctx context.Context) error {
	queue.mu.Lock()
	topics := queue.topics
	queue.topics = nil
	queue.mu.Unlock()
	if topics == nil {
		return nil
	}
	var err error
	for _, topic := range topics {
		err = errors.Join(err, topic.Shutdown(ctx))
		var publisher *gcp.Publisher
		if topic.As(&publisher) {
			publisher.Stop()
		}
	}
	return errors.Join(err, queue.client.Close())
}
