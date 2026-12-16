package factory

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/maypok86/otter/v2"
	"golang.org/x/time/rate"
)

// ---- Rate limits (rule 16) ------------------------------------------------------------------------------------

// RetryAfter is the 429 answer: the caller may try again after Seconds.
type RetryAfter struct{ Seconds int }

func (retry RetryAfter) Error() string {
	return fmt.Sprintf("too many requests; retry after %d seconds", retry.Seconds)
}

// Limiter keeps one bounded token bucket per tenant and caller for a feature.
type Limiter struct {
	clock   platform.Clock
	rate    rate.Limit
	burst   int
	buckets *otter.Cache[callerKey, *rate.Limiter]
}

type callerKey struct{ tenant, apiKey, user, partner string }

type limiterClock struct{ platform.Clock }

func (clock limiterClock) NowNano() int64 {
	if clock.Clock == nil {
		return 0
	}
	return clock.Now().UnixNano()
}

// Entries expire when the cache is used, so no wall-clock ticker is needed.
func (limiterClock) Tick(time.Duration) <-chan time.Time { return nil }

const maximumLimiterEntries = 10_000

// Limiter returns the replica's limiter for a feature, made on first use.
func (runtime *Runtime) Limiter(feature string, requestsPerSecond float64, burst int) *Limiter {
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	if runtime.limiters[feature] == nil {
		options := &otter.Options[callerKey, *rate.Limiter]{
			MaximumSize: maximumLimiterEntries,
			Clock:       limiterClock{runtime.Deps.Clock},
		}
		refillNanos := math.Ceil(float64(burst) / requestsPerSecond * float64(time.Second))
		if refillNanos < float64(math.MaxInt64) {
			options.ExpiryCalculator = otter.ExpiryWriting[callerKey, *rate.Limiter](time.Duration(max(1, refillNanos)))
		}
		runtime.limiters[feature] = &Limiter{
			clock: runtime.Deps.Clock, rate: rate.Limit(requestsPerSecond), burst: burst,
			buckets: otter.Must(options),
		}
	}
	return runtime.limiters[feature]
}

// Allow takes one token from the caller's bucket, or returns RetryAfter.
func (limiter *Limiter) Allow(identity platform.Identity) error {
	if limiter.clock == nil {
		return platform.ErrUnavailable
	}
	key := callerKey{tenant: identity.Tenant, apiKey: identity.APIKey}
	if identity.APIKey == "" {
		key.user, key.partner = identity.UserID, identity.Partner
	}
	var err error
	// Compute serializes the reservation and its cancellation and renews expiry even on a refusal.
	limiter.buckets.Compute(key, func(bucket *rate.Limiter, found bool) (*rate.Limiter, otter.ComputeOp) {
		if !found {
			bucket = rate.NewLimiter(limiter.rate, limiter.burst)
		}
		now := limiter.clock.Now()
		if bucket.TokensAt(now) < 1 || !bucket.AllowN(now, 1) {
			reservation := bucket.ReserveN(now, 1)
			delay := reservation.DelayFrom(now)
			reservation.CancelAt(now)
			err = RetryAfter{Seconds: max(1, int(math.Ceil(delay.Seconds())))}
		}
		return bucket, otter.WriteOp
	})
	return err
}

// ---- Bounded work (rule 17) -----------------------------------------------------------------------------------

// ErrFull means the buffer is full. The caller gets 503 and must send the item again. Nothing accepted is lost.
var ErrFull = Status{503, "the service is busy; send it again later"}

// Workers process items in the background, with a buffer of a fixed size. Submit never waits: a full buffer
// refuses the item at once. Stop waits until every accepted item is processed.
type Workers[T any] struct {
	items     chan T
	group     sync.WaitGroup
	count     int
	process   func(context.Context, T) error
	mutex     sync.Mutex
	accepting bool
	closed    bool
	Errors    []error
}

// NewWorkers starts count workers with a buffer of capacity items.
func NewWorkers[T any](capacity int, count int, process func(context.Context, T) error) *Workers[T] {
	workers := newWorkers(capacity, count, process)
	workers.start()
	return workers
}

func newWorkers[T any](capacity int, count int, process func(context.Context, T) error) *Workers[T] {
	return &Workers[T]{items: make(chan T, capacity), count: max(count, 1), process: process}
}

func (workers *Workers[T]) start() {
	workers.mutex.Lock()
	defer workers.mutex.Unlock()
	workers.accepting = true
	for range workers.count {
		workers.group.Go(func() {
			for item := range workers.items {
				if err := workers.process(context.Background(), item); err != nil {
					workers.mutex.Lock()
					workers.Errors = append(workers.Errors, err)
					workers.mutex.Unlock()
				}
			}
		})
	}
}

// Submit accepts an item, or refuses it with ErrFull.
func (workers *Workers[T]) Submit(item T) error {
	workers.mutex.Lock()
	defer workers.mutex.Unlock()
	if !workers.accepting {
		return errors.New("the workers are stopped")
	}
	select {
	case workers.items <- item:
		return nil
	default:
		return ErrFull
	}
}

// Stop processes every accepted item, then ends the workers.
func (workers *Workers[T]) Stop() {
	workers.close()
	workers.wait()
}

func (workers *Workers[T]) close() {
	workers.mutex.Lock()
	defer workers.mutex.Unlock()
	if !workers.closed {
		workers.accepting = false
		workers.closed = true
		close(workers.items)
	}
}

func (workers *Workers[T]) wait() { workers.group.Wait() }
