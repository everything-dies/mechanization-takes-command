package factory

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type cursorTestLeases struct {
	platform.ScheduleStore
	after *string
}

func (leases *cursorTestLeases) SaveSweepCursor(ctx context.Context, _ platform.Lease, after *string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	leases.after = after
	return nil
}

func TestSweepSavesProgressOnDeadline(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		clock := fake.NewClock()
		leases := &cursorTestLeases{}
		runtime := New(platform.Dependencies{Clock: clock, Schedules: leases})
		ctx, cancel := context.WithTimeout(test.Context(), time.Second)
		defer cancel()
		_, err := runtime.sweep(ctx, test.Context(), platform.Lease{}, clock.Now().Add(time.Second),
			func(*string) ([]string, bool, error) { return []string{"slow", "next"}, false, nil },
			func(key string) (bool, error) {
				if key != "slow" {
					test.Errorf("called %q after the deadline", key)
				}
				<-ctx.Done()
				return true, ctx.Err()
			})
		if !errors.Is(err, context.DeadlineExceeded) || leases.after == nil || *leases.after != "slow" {
			test.Fatalf("sweep returned %v, checkpoint = %v", err, leases.after)
		}
	})
}
