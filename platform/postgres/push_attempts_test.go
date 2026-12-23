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
	pool := storetest.New(test, `INSERT INTO public.push_attempts (tenant, topic, message_id, failures, updated_at)
		SELECT tenant, 'parking.forecasts', id, 1, updated_at
		FROM (VALUES (''), ('lisbon'), ('porto')) AS scopes(tenant)
		CROSS JOIN (VALUES ('old', statement_timestamp() - interval '8 days'),
		                   ('active', statement_timestamp())) AS attempts(id, updated_at)`)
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
	for _, tenant := range []string{"", "lisbon", "porto"} {
		for id, want := range map[string]int{"old": 1, "active": 2} {
			got, err := store.RecordPushFailure(ctx, tenant, topic, id)
			if err != nil || got != want {
				test.Errorf("failure count for %q/%s = %d, %v, want %d", tenant, id, got, err, want)
			}
		}
	}
}
