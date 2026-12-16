package fake

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// TestControlledClockWaits proves that fake time, cancellation and stopping control waits.
func TestControlledClockWaits(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		clock := NewControlledClock()
		start := clock.Now()
		completed := make(chan error, 1)
		go func() { completed <- clock.Sleep(test.Context(), time.Hour) }()
		synctest.Wait()
		clock.Advance(59 * time.Minute)
		synctest.Wait()
		select {
		case err := <-completed:
			test.Fatalf("wait completed early: %v", err)
		default:
		}
		clock.Advance(time.Minute)
		if err := <-completed; err != nil || !clock.Now().Equal(start.Add(time.Hour)) {
			test.Fatalf("wait completed at %v with %v", clock.Now(), err)
		}

		ctx, cancel := context.WithCancel(test.Context())
		defer cancel()
		go func() { completed <- clock.Sleep(ctx, time.Hour) }()
		synctest.Wait()
		cancel()
		if err := <-completed; !errors.Is(err, context.Canceled) {
			test.Fatalf("cancelled wait returned %v", err)
		}

		stopped := clock.NewWaiter(time.Hour)
		firing := clock.NewWaiter(time.Hour)
		if !stopped.Stop() {
			test.Fatal("pending waiter could not be stopped")
		}
		clock.Advance(time.Hour)
		select {
		case <-firing.Done():
		default:
			test.Fatal("waiter did not fire at its deadline")
		}
		select {
		case <-stopped.Done():
			test.Fatal("stopped waiter fired")
		default:
		}
	})
}
