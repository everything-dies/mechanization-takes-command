// Package outbox provides the transports for outbox deliveries.
package outbox

import (
	"context"
	"errors"
	"time"

	gcp "cloud.google.com/go/pubsub/v2"
	pubsubapi "cloud.google.com/go/pubsub/v2/apiv1"
	"github.com/IBM/sarama"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/googleapis/gax-go/v2"
	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/batcher"
	"gocloud.dev/pubsub/gcppubsubv2"
	"gocloud.dev/pubsub/kafkapubsub"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const messageIDKey = "message-id"

// TopicSink publishes events to one push or broker topic.
type TopicSink struct {
	topic   *pubsub.Topic
	push    *gcp.Client
	breaker *factory.Breaker
	policy  factory.Policy
}

var _ platform.Sink = (*TopicSink)(nil)

// OpenPush opens a Cloud Pub/Sub topic with a dedicated single-attempt publisher.
func OpenPush(ctx context.Context, project, topic string, timeout time.Duration, failures int, cooldown time.Duration, options ...option.ClientOption) (*TopicSink, error) {
	config := &gcp.ClientConfig{TopicAdminCallOptions: &pubsubapi.TopicAdminCallOptions{
		// The publisher's retry wrapper delegates to this retryer and requires it to be non-nil.
		Publish: []gax.CallOption{gax.WithRetry(func() gax.Retryer { return noPublishRetry{} })},
	}}
	options = append(options[:len(options):len(options)], option.WithGRPCDialOption(grpc.WithDisableRetry()))
	client, err := gcp.NewClientWithConfig(ctx, project, config, options...)
	if err != nil {
		return nil, err
	}
	destination := gcppubsubv2.OpenTopic(client, topic, &gcppubsubv2.TopicOptions{
		BatcherOptions: batcher.Options{MaxBatchSize: 1},
	})
	return &TopicSink{topic: destination, push: client, policy: factory.Policy{Timeout: timeout}, breaker: factory.NewBreaker(failures, cooldown)}, nil
}

type noPublishRetry struct{}

func (noPublishRetry) Retry(error) (time.Duration, bool) { return 0, false }

// OpenBroker opens a Kafka topic with producer retries disabled. A nil config uses driver defaults.
func OpenBroker(brokers []string, config *sarama.Config, topic string, timeout time.Duration, failures int, cooldown time.Duration) (*TopicSink, error) {
	if config == nil {
		config = kafkapubsub.MinimalConfig()
	}
	policy := *config
	policy.Producer.Retry.Max = 0
	policy.Producer.RequiredAcks = sarama.WaitForAll
	policy.Producer.Return.Successes = true
	policy.Producer.Return.Errors = true
	destination, err := kafkapubsub.OpenTopic(brokers, &policy, topic, &kafkapubsub.TopicOptions{
		KeyName:        messageIDKey,
		BatcherOptions: batcher.Options{MaxBatchSize: 1},
	})
	if err != nil {
		return nil, err
	}
	return &TopicSink{topic: destination, policy: factory.Policy{Timeout: timeout}, breaker: factory.NewBreaker(failures, cooldown)}, nil
}

// Send waits for the result of publishing the event to the configured topic.
func (sink *TopicSink) Send(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
	message := &pubsub.Message{
		Body: event.Body,
		Metadata: map[string]string{
			messageIDKey: event.DeliveryKey(delivery),
			"event-id":   event.ID,
			"sink":       delivery.Sink,
			"event":      event.Topic,
			"region":     event.Region,
			"tenant":     event.Tenant,
			"trace-id":   event.TraceID,
		},
	}
	_, err := factory.RunService(platform.WithTrace(ctx, event.TraceID), sink.policy, sink.breaker, false, func(callCtx context.Context) (struct{}, error) {
		return struct{}{}, topicError(sink.topic.Send(callCtx, message))
	})
	if errors.Is(err, factory.ErrBreakerOpen) {
		return platform.ErrUnavailable
	}
	return err
}

func topicError(err error) error {
	if err == nil {
		return nil
	}
	var batch sarama.ProducerErrors
	if errors.As(err, &batch) && len(batch) == 1 {
		err = batch[0].Unwrap()
	}
	var brokerError sarama.KError
	if errors.As(err, &brokerError) {
		switch brokerError {
		case sarama.ErrTopicAuthorizationFailed, sarama.ErrClusterAuthorizationFailed, sarama.ErrSASLAuthenticationFailed,
			sarama.ErrInvalidTopic, sarama.ErrMessageSizeTooLarge, sarama.ErrMessageSetSizeTooLarge,
			sarama.ErrInvalidRecord, sarama.ErrInvalidRequest, sarama.ErrPolicyViolation:
			return platform.ErrRejected
		case sarama.ErrRequestTimedOut:
			return platform.ErrTimeout
		default:
			return platform.ErrUnavailable
		}
	}
	switch gcerrors.Code(err) {
	case gcerrors.DeadlineExceeded, gcerrors.Canceled:
		return platform.ErrTimeout
	case gcerrors.InvalidArgument, gcerrors.PermissionDenied, gcerrors.FailedPrecondition, gcerrors.NotFound, gcerrors.Unimplemented:
		return platform.ErrRejected
	}
	if status.Code(err) == codes.Unauthenticated {
		return platform.ErrRejected
	}
	return platform.ErrUnavailable
}

// Close drains the topic and closes its transport.
func (sink *TopicSink) Close(ctx context.Context) error {
	err := sink.topic.Shutdown(ctx)
	if sink.push == nil {
		return err
	}
	var publisher *gcp.Publisher
	if sink.topic.As(&publisher) {
		publisher.Stop()
	}
	return errors.Join(err, sink.push.Close())
}
