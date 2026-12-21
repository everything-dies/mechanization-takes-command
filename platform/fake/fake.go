// Package fake provides test doubles for platform time, identity, queues and logging.
package fake

import (
	"context"
	"sync"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Clock is a clock that tests can advance without waiting for wall time.
type Clock struct {
	mutex      sync.Mutex
	now        time.Time
	controlled bool
	waiters    map[*Waiter]time.Time
	// Sleeps records the durations passed to Sleep.
	Sleeps []time.Duration
}

// NewClock returns a clock at a fixed time.
func NewClock() *Clock { return &Clock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)} }

// NewControlledClock returns a clock whose Sleep calls wait for an explicit Advance.
func NewControlledClock() *Clock {
	clock := NewClock()
	clock.controlled = true
	return clock
}

// Now returns the current test time.
func (clock *Clock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.now
}

// Sleep records the wait and advances the clock automatically unless it is controlled.
func (clock *Clock) Sleep(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clock.mutex.Lock()
	clock.Sleeps = append(clock.Sleeps, duration)
	if !clock.controlled {
		clock.advance(duration)
		clock.mutex.Unlock()
		return nil
	}
	waiter := clock.newWaiter(duration)
	clock.mutex.Unlock()
	defer waiter.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waiter.Done():
		return ctx.Err()
	}
}

// Advance moves the clock forward.
func (clock *Clock) Advance(duration time.Duration) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.advance(duration)
}

func (clock *Clock) advance(duration time.Duration) {
	clock.now = clock.now.Add(duration)
	for waiter, deadline := range clock.waiters {
		if !deadline.After(clock.now) {
			delete(clock.waiters, waiter)
			close(waiter.done)
		}
	}
}

// Waiter is a stoppable notification for a deadline on a fake clock.
type Waiter struct {
	clock *Clock
	done  chan struct{}
}

// NewWaiter registers a notification for duration after the current fake time.
func (clock *Clock) NewWaiter(duration time.Duration) *Waiter {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.newWaiter(duration)
}

func (clock *Clock) newWaiter(duration time.Duration) *Waiter {
	waiter := &Waiter{clock: clock, done: make(chan struct{})}
	if duration <= 0 {
		close(waiter.done)
		return waiter
	}
	if clock.waiters == nil {
		clock.waiters = make(map[*Waiter]time.Time)
	}
	clock.waiters[waiter] = clock.now.Add(duration)
	return waiter
}

// Done closes when the fake clock reaches the deadline.
func (waiter *Waiter) Done() <-chan struct{} { return waiter.done }

// Stop prevents the notification and reports whether it was still pending.
func (waiter *Waiter) Stop() bool {
	clock := waiter.clock
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	_, pending := clock.waiters[waiter]
	delete(clock.waiters, waiter)
	return pending
}

// ---- Tokens ------------------------------------------------------------------------------------------------------

// Tokens is a fixed table of tokens.
type Tokens map[string]platform.Identity

// Verify returns the identity for a token in the table.
func (tokens Tokens) Verify(ctx context.Context, token string) (platform.Identity, error) {
	if err := ctx.Err(); err != nil {
		return platform.Identity{}, err
	}
	identity, ok := tokens[token]
	if !ok {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	return identity, nil
}

// Partners is a fixed table of inbound partner credentials.
type Partners map[string]platform.PartnerCredentials

// Lookup returns the configured partner, including its rotated secrets and grants.
func (partners Partners) Lookup(ctx context.Context, id string) (platform.PartnerCredentials, bool, error) {
	if err := ctx.Err(); err != nil {
		return platform.PartnerCredentials{}, false, err
	}
	partner, ok := partners[id]
	return partner, ok, nil
}

// Send accepts outbound partner messages in tests.
func (Partners) Send(ctx context.Context, _ string, _ platform.Webhook) error { return ctx.Err() }

// ---- Logger ------------------------------------------------------------------------------------------------------

// Line is one log line.
type Line struct {
	TraceID string
	Event   string
	Fields  map[string]any
}

// Logger records every line.
type Logger struct {
	mutex sync.Mutex
	Lines []Line
}

// Log records an event and its trace.
func (logger *Logger) Log(ctx context.Context, event string, fields map[string]any) {
	logger.mutex.Lock()
	defer logger.mutex.Unlock()
	logger.Lines = append(logger.Lines, Line{platform.TraceID(ctx), event, fields})
}
