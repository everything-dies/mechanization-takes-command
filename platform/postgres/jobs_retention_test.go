package postgres

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/riverqueue/river"
)

// A flow removes its old runs in its own sweep. So its queue must not start an hourly job that has nothing to do.
func TestTrackedQueueWithoutRetention(test *testing.T) {
	jobs := NewWorkerJobs(nil, river.Config{})
	work := func(context.Context, platform.JobRef, string, string, int) error { return nil }
	for queue, prune := range map[string]func(context.Context) error{
		"review-tariffs": nil, "rollback-tariffs": func(context.Context) error { return nil },
	} {
		if err := jobs.RegisterTracked(queue, 1, time.Second, work, prune); err != nil {
			test.Fatal(err)
		}
	}
	if queues := slices.Sorted(maps.Keys(jobs.tracked)); !slices.Equal(queues, []string{"review-tariffs", "rollback-tariffs"}) {
		test.Errorf("tracked queues = %v, want both", queues)
	}
	if queues := slices.Collect(maps.Keys(jobs.prune)); !slices.Equal(queues, []string{"rollback-tariffs"}) {
		test.Errorf("queues with retention = %v, want only rollback-tariffs", queues)
	}
}

func TestRiverDiscardedAndCancelledRetention(test *testing.T) {
	jobs := NewWorkerJobs(nil, river.Config{})
	const retention = 11 * 24 * time.Hour
	if err := jobs.RetainDiscarded(retention); err != nil {
		test.Fatal(err)
	}
	if discarded, cancelled := jobs.config.DiscardedJobRetentionPeriod, jobs.config.CancelledJobRetentionPeriod; discarded != retention || cancelled != retention {
		test.Fatalf("River retention: discarded = %s, cancelled = %s, want both %s", discarded, cancelled, retention)
	}
}
