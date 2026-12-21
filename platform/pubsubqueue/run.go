package pubsubqueue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	gcp "cloud.google.com/go/pubsub/v2"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"golang.org/x/sync/errgroup"
)

// Run serves the subscriptions enabled by service Start until ctx ends or a receive fails.
func (queue *Queue) Run(ctx context.Context, subscriptions map[string]platform.Subscription) error {
	if len(subscriptions) == 0 {
		<-ctx.Done()
		return nil
	}
	group, receiveCtx := errgroup.WithContext(ctx)
	for _, subscription := range subscriptions {
		group.Go(func() error { return queue.run(receiveCtx, subscription) })
	}
	return group.Wait()
}

func (queue *Queue) run(ctx context.Context, subscription platform.Subscription) (err error) {
	source := queue.OpenSubscription(subscription.Topic)
	if subscription.Concurrency > 0 {
		var subscriber *gcp.Subscriber
		if source.As(&subscriber) {
			// Limit messages before the Go CDK driver buffers them.
			subscriber.ReceiveSettings.MaxOutstandingMessages = subscription.Concurrency
		}
	}
	handleCtx, cancel := context.WithCancel(ctx)
	var handlers sync.WaitGroup
	defer func() {
		cancel()
		handlers.Wait()
		shutdown, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		err = errors.Join(err, source.Shutdown(shutdown))
	}()
	for {
		received, receiveErr := source.Receive(ctx)
		if receiveErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("receive %q: %w", subscription.Topic, receiveErr)
		}
		handlers.Go(func() {
			message := Message(received)
			message.Topic = subscription.Topic
			var raw *gcp.Message
			if received.As(&raw) && raw.DeliveryAttempt != nil {
				message.Attempt = *raw.DeliveryAttempt
			}
			if handleCtx.Err() != nil || subscription.Handler(handleCtx, message) != nil {
				received.Nack()
			} else {
				received.Ack()
			}
		})
	}
}
