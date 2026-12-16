package fake

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// DeadLetter is a message the broker removed along with the reason.
type DeadLetter struct {
	Message platform.Message
	Reason  string
}

// Queue records dead letters sent to the outside broker.
type Queue struct {
	mutex sync.Mutex
	dead  []DeadLetter
}

// Exists reports that the test broker has no provisioned topics.
func (*Queue) Exists(context.Context, string) (bool, error) { return false, nil }

// Publish rejects delivery, which is outside the dead-letter fixture.
func (*Queue) Publish(context.Context, string, platform.Message) error {
	return errors.New("the dead-letter fixture does not deliver messages")
}

// DeadLetter records the message and the reason it was removed.
func (queue *Queue) DeadLetter(_ context.Context, message platform.Message, reason string) error {
	queue.mutex.Lock()
	defer queue.mutex.Unlock()
	queue.dead = append(queue.dead, DeadLetter{message, reason})
	return nil
}

// DeadLetters returns the messages removed by the broker in arrival order.
func (queue *Queue) DeadLetters() []DeadLetter {
	queue.mutex.Lock()
	defer queue.mutex.Unlock()
	return slices.Clone(queue.dead)
}
