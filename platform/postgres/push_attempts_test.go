package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
)

func TestPushAttemptCleanup(test *testing.T) {
	const topic = "parking.forecasts"
	pool := storetest.New(test, `INSERT INTO public.push_attempts (topic, message_id, failures, updated_at)
		VALUES ('parking.forecasts', 'old', 1, statement_timestamp() - interval '8 days'),
		       ('parking.forecasts', 'active', 1, statement_timestamp())`)
	ctx, cancel := context.WithTimeout(test.Context(), 20*time.Second)
	defer cancel()

	jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true})
	if err := jobs.RegisterPushAttemptCleanup(); err != nil {
		test.Fatal(err)
	}
	if err := jobs.Start(ctx); err != nil {
		test.Fatal(err)
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := jobs.Stop(stop); err != nil {
			test.Error(err)
		}
	}()

	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		var complete bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM public.river_job
			WHERE queue = 'push_attempt_cleanup' AND state = 'completed')`).Scan(&complete)
		if err != nil {
			test.Fatal(err)
		}
		if complete {
			break
		}
		select {
		case <-ctx.Done():
			test.Fatal("cleanup job did not complete")
		case <-tick.C:
		}
	}

	store := postgres.New(pool)
	for id, want := range map[string]int{"old": 1, "active": 2} {
		got, err := store.RecordPushFailure(ctx, topic, id)
		if err != nil || got != want {
			test.Errorf("failure count for %s = %d, %v, want %d", id, got, err, want)
		}
	}
}
