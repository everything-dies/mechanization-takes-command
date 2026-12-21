package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// RecordPushFailure atomically increments the fallback count for a push or pull delivery.
func (store *Store) RecordPushFailure(ctx context.Context, topic string, id string) (int, error) {
	var failures int
	err := store.pool.QueryRow(ctx, `
		INSERT INTO public.push_attempts (topic, message_id, failures, updated_at)
		VALUES ($1, $2, 1, statement_timestamp())
		ON CONFLICT (topic, message_id) DO UPDATE
		SET failures = push_attempts.failures + 1,
		    updated_at = GREATEST(push_attempts.updated_at, EXCLUDED.updated_at)
		RETURNING failures`, topic, id).Scan(&failures)
	return failures, mapError(err)
}

const pushAttemptQueue = "push_attempt_cleanup"

type pushAttemptCleanupArgs struct{}

func (pushAttemptCleanupArgs) Kind() string { return pushAttemptQueue }

type pushAttemptCleanupWorker struct {
	river.WorkerDefaults[pushAttemptCleanupArgs]
	pool *pgxpool.Pool
}

func (worker *pushAttemptCleanupWorker) Work(ctx context.Context, _ *river.Job[pushAttemptCleanupArgs]) error {
	_, err := worker.pool.Exec(ctx, `
		DELETE FROM public.push_attempts WHERE updated_at < statement_timestamp() - interval '7 days'`)
	return mapError(err)
}

// RegisterPushAttemptCleanup installs periodic deletion of expired delivery counts.
func (jobs *Jobs) RegisterPushAttemptCleanup() error {
	if jobs.config == nil || jobs.client != nil {
		return errors.New("push attempt cleanup requires NewWorkerJobs before Start")
	}
	if _, exists := jobs.config.Queues[pushAttemptQueue]; exists {
		return errors.New("push attempt cleanup queue is already registered")
	}
	if jobs.config.Workers == nil {
		jobs.config.Workers = river.NewWorkers()
	}
	if err := river.AddWorkerSafely(jobs.config.Workers, &pushAttemptCleanupWorker{pool: jobs.pool}); err != nil {
		return err
	}
	jobs.config.Queues[pushAttemptQueue] = river.QueueConfig{MaxWorkers: 1}
	if !jobs.config.LeaderElectionDisabled {
		jobs.config.PeriodicJobs = append(jobs.config.PeriodicJobs, river.NewPeriodicJob(river.PeriodicInterval(time.Hour),
			func() (river.JobArgs, *river.InsertOpts) {
				return pushAttemptCleanupArgs{}, &river.InsertOpts{Queue: pushAttemptQueue}
			}, &river.PeriodicJobOpts{ID: pushAttemptQueue, RunOnStart: true}))
	}
	return nil
}
