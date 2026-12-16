// Package fake provides test doubles for platform time, tokens and logging.
package fake

import (
	"context"
	"sync"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Clock is a clock the tests move. Sleep moves it forward at once, and records the wait.
type Clock struct {
	mutex  sync.Mutex
	now    time.Time
	Sleeps []time.Duration
}

// NewClock returns a clock at a fixed time.
func NewClock() *Clock { return &Clock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)} }

// Now returns the current test time.
func (clock *Clock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.now
}

// Sleep advances the clock by duration when the context is active.
func (clock *Clock) Sleep(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.Sleeps = append(clock.Sleeps, duration)
	clock.now = clock.now.Add(duration)
	return nil
}

// Advance moves the clock forward.
func (clock *Clock) Advance(duration time.Duration) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.now = clock.now.Add(duration)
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
