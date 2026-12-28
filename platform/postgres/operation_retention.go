package postgres

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

const expiredOperations = "region = $1 AND feature = $2 AND state IN ('succeeded', 'failed') AND finished_at <= $3"

// PruneExpired removes expired operations and their matching acceptances in a city-scoped commit.
func (Operations) PruneExpired(ctx context.Context, store platform.Store, region, feature string, cutoff time.Time) error {
	var tenants []string
	type checkpoints struct {
		Tenant string
		Keys   []string
	}
	var expired []checkpoints
	err := store.Transaction(ctx, platform.TxOptions{Tenant: platform.EveryTenant, ReadOnly: true}, func(tx platform.Tx) error {
		backend, err := operationTransaction(tx)
		if err != nil {
			return err
		}
		rows, err := backend.transaction.native.Query(ctx,
			"SELECT DISTINCT tenant FROM public.tracked_operations WHERE "+expiredOperations, region, feature, cutoff)
		if err != nil {
			return mapError(err)
		}
		var collectError error
		tenants, collectError = pgx.CollectRows(rows, pgx.RowTo[string])
		if collectError != nil || !slices.Contains(tenants, platform.RegionalTenant) {
			return mapError(collectError)
		}
		rows, err = backend.transaction.native.Query(ctx, `
            SELECT d.tenant, array_agg(d.key) FROM public.documents d
            JOIN (SELECT id FROM public.tracked_operations WHERE `+expiredOperations+` AND tenant=$4) op
              ON d.key = $2 || '/' || op.id
            WHERE d.name = $5 GROUP BY d.tenant`, region, feature, cutoff, platform.RegionalTenant, documents.Fanout)
		if err != nil {
			return mapError(err)
		}
		expired, collectError = pgx.CollectRows(rows, pgx.RowToStructByPos[checkpoints])
		return mapError(collectError)
	})
	if err != nil {
		return err
	}
	// Keep the regional record until every city has pruned its checkpoints.
	for _, group := range expired {
		err := store.Transaction(ctx, platform.TxOptions{Tenant: group.Tenant}, func(tx platform.Tx) error {
			backend, err := operationTransaction(tx)
			if err != nil {
				return err
			}
			_, err = backend.transaction.native.Exec(ctx, "DELETE FROM public.documents WHERE name=$1 AND key=ANY($2)", documents.Fanout, group.Keys)
			return mapError(err)
		})
		if err != nil {
			return err
		}
	}
	for _, tenant := range tenants {
		err := store.Transaction(ctx, platform.TxOptions{Tenant: tenant}, func(tx platform.Tx) error {
			backend, err := operationTransaction(tx)
			if err != nil {
				return err
			}
			// Older acceptances store the response under body; new acceptances use bodyJSON.
			_, err = backend.transaction.native.Exec(ctx, `
				WITH expired AS (
					DELETE FROM public.tracked_operations WHERE `+expiredOperations+` AND tenant = $4 RETURNING id
				)
				DELETE FROM public.documents AS acceptance USING expired
				WHERE acceptance.tenant = $4 AND acceptance.name = $5 AND starts_with(acceptance.key, $2 || '/')
					AND COALESCE(NULLIF(acceptance.doc->>'bodyJSON', '')::jsonb, acceptance.doc->'body')->>'operation' = expired.id`,
				region, feature, cutoff, tenant, documents.Idempotency)
			return mapError(err)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

const retentionQueue = "tracked_retention"

type retentionArgs struct {
	Feature string `json:"feature"`
}

func (retentionArgs) Kind() string { return retentionQueue }

type retentionWorker struct {
	river.WorkerDefaults[retentionArgs]
	jobs *Jobs
}

func (worker *retentionWorker) Work(ctx context.Context, job *river.Job[retentionArgs]) error {
	prune := worker.jobs.prune[job.Args.Feature]
	if prune == nil {
		return river.JobCancel(platform.ErrRejected)
	}
	return prune(ctx)
}

func (jobs *Jobs) registerRetentionWorker() error {
	if _, exists := jobs.config.Queues[retentionQueue]; exists {
		return fmt.Errorf("job queue %q is already registered", retentionQueue)
	}
	jobs.config.Queues[retentionQueue] = river.QueueConfig{MaxWorkers: 1}
	if err := river.AddWorkerSafely(jobs.config.Workers, &retentionWorker{jobs: jobs}); err != nil {
		return err
	}
	if !jobs.config.LeaderElectionDisabled {
		for _, feature := range slices.Sorted(maps.Keys(jobs.prune)) {
			jobs.config.PeriodicJobs = append(jobs.config.PeriodicJobs, river.NewPeriodicJob(river.PeriodicInterval(time.Hour),
				func() (river.JobArgs, *river.InsertOpts) {
					return retentionArgs{Feature: feature}, &river.InsertOpts{Queue: retentionQueue}
				}, &river.PeriodicJobOpts{ID: retentionQueue + "_" + feature, RunOnStart: true}))
		}
	}
	return nil
}
