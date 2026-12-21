package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// ClaimPartnerSignature atomically records a verified, still-current signature.
func (store *Store) ClaimPartnerSignature(ctx context.Context, partner string, signature []byte, expiresAt time.Time) (bool, error) {
	// PostgreSQL stores microseconds. Round up to retain the claim through the whole window.
	expiresAt = expiresAt.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
	result, err := store.pool.Exec(ctx, `
		INSERT INTO public.partner_signatures (partner, signature, expires_at)
		SELECT $1::text, $2::bytea, $3::timestamptz WHERE $3 >= statement_timestamp()
		ON CONFLICT DO NOTHING`, partner, signature, expiresAt)
	return result.RowsAffected() == 1, mapError(err)
}

const partnerSignatureQueue = "partner_signature_cleanup"

type partnerSignatureCleanupArgs struct{}

func (partnerSignatureCleanupArgs) Kind() string { return partnerSignatureQueue }

type partnerSignatureCleanupWorker struct {
	river.WorkerDefaults[partnerSignatureCleanupArgs]
	pool *pgxpool.Pool
}

func (worker *partnerSignatureCleanupWorker) Work(ctx context.Context, _ *river.Job[partnerSignatureCleanupArgs]) error {
	_, err := worker.pool.Exec(ctx, `
		DELETE FROM public.partner_signatures WHERE expires_at < statement_timestamp()`)
	return mapError(err)
}

// RegisterPartnerSignatureCleanup installs the replay store's periodic cleanup.
func (jobs *Jobs) RegisterPartnerSignatureCleanup() error {
	if jobs.config == nil || jobs.client != nil {
		return errors.New("partner signature cleanup requires NewWorkerJobs before Start")
	}
	if _, exists := jobs.config.Queues[partnerSignatureQueue]; exists {
		return errors.New("partner signature cleanup queue is already registered")
	}
	if jobs.config.Workers == nil {
		jobs.config.Workers = river.NewWorkers()
	}
	if err := river.AddWorkerSafely(jobs.config.Workers, &partnerSignatureCleanupWorker{pool: jobs.pool}); err != nil {
		return err
	}
	jobs.config.Queues[partnerSignatureQueue] = river.QueueConfig{MaxWorkers: 1}
	if !jobs.config.LeaderElectionDisabled {
		jobs.config.PeriodicJobs = append(jobs.config.PeriodicJobs, river.NewPeriodicJob(river.PeriodicInterval(time.Hour),
			func() (river.JobArgs, *river.InsertOpts) {
				return partnerSignatureCleanupArgs{}, &river.InsertOpts{Queue: partnerSignatureQueue}
			}, &river.PeriodicJobOpts{ID: partnerSignatureQueue, RunOnStart: true}))
	}
	return nil
}
