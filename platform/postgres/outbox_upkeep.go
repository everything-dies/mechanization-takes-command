package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

const outboxUpkeepPage = 100

var _ platform.OutboxUpkeepStore = (*Store)(nil)
var _ platform.OutboxUpkeepJobs = (*Jobs)(nil)

// UpkeepOutbox processes bounded pages in city-scoped write transactions.
func (store *Store) UpkeepOutbox(ctx context.Context, region string, now time.Time, retainSent, alertAfter, alertEvery time.Duration, report func(platform.OutboxAlert)) error {
	if region == "" || retainSent <= 0 || alertAfter <= 0 || alertEvery <= 0 || report == nil {
		return fmt.Errorf("%w: invalid outbox upkeep settings", platform.ErrRejected)
	}
	now = now.Truncate(time.Microsecond)
	var after string
	for {
		var tenants []string
		err := store.Transaction(ctx, platform.TxOptions{Tenant: platform.EveryTenant, ReadOnly: true}, func(tx platform.Tx) error {
			rows, err := tx.(*transaction).native.Query(ctx, `
				SELECT DISTINCT tenant FROM public.outbox_messages
				WHERE region = $1 AND tenant > $2 ORDER BY tenant LIMIT $3`, region, after, outboxUpkeepPage)
			if err != nil {
				return err
			}
			tenants, err = pgx.CollectRows(rows, pgx.RowTo[string])
			return err
		})
		if err != nil {
			return err
		}
		for _, tenant := range tenants {
			for {
				var alerts []platform.OutboxAlert
				var candidates int
				err := store.Transaction(ctx, platform.TxOptions{Tenant: tenant}, func(tx platform.Tx) error {
					transaction := tx.(*transaction)
					var err error
					alerts, err = transaction.claimOutboxAlerts(ctx, region, now, alertAfter, alertEvery)
					if err != nil {
						return err
					}
					candidates, err = transaction.pruneOutboxEvents(ctx, region, now.Add(-retainSent))
					return err
				})
				if err != nil {
					return err
				}
				for _, alert := range alerts {
					report(alert)
				}
				if len(alerts) < outboxUpkeepPage && candidates < outboxUpkeepPage {
					break
				}
			}
			after = tenant
		}
		if len(tenants) < outboxUpkeepPage {
			return nil
		}
	}
}

func (transaction *transaction) claimOutboxAlerts(ctx context.Context, region string, now time.Time, alertAfter, alertEvery time.Duration) ([]platform.OutboxAlert, error) {
	rows, err := transaction.native.Query(ctx, `
		WITH candidates AS (
			SELECT delivery.id, delivery.message_id, event.trace_id,
			       COALESCE(delivery.created_at, event.created_at) AS created_at
			FROM public.outbox_deliveries AS delivery
			JOIN public.outbox_messages AS event ON (event.tenant, event.id) = (delivery.tenant, delivery.message_id)
			WHERE delivery.tenant = $1 AND event.region = $2 AND delivery.state <> 'sent'
			  AND COALESCE(delivery.created_at, event.created_at) < $3
			  AND (delivery.alerted_at IS NULL OR delivery.alerted_at <= $4)
			ORDER BY created_at, delivery.id LIMIT $5 FOR UPDATE OF delivery SKIP LOCKED
		)
		UPDATE public.outbox_deliveries AS delivery SET alerted_at = $6
		FROM candidates WHERE delivery.tenant = $1 AND delivery.id = candidates.id
		RETURNING delivery.tenant, candidates.message_id, delivery.id, delivery.sink,
		          delivery.state, delivery.error_code, candidates.trace_id, candidates.created_at`,
		transaction.tenant, region, now.Add(-alertAfter), now.Add(-alertEvery), outboxUpkeepPage, now)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (platform.OutboxAlert, error) {
		var alert platform.OutboxAlert
		var created time.Time
		err := row.Scan(&alert.Tenant, &alert.EventID, &alert.DeliveryID, &alert.Sink, &alert.State, &alert.ErrorCode, &alert.TraceID, &created)
		alert.Age = now.Sub(created)
		return alert, err
	})
}

const fullySent = `
	EXISTS (SELECT 1 FROM public.outbox_deliveries d WHERE d.tenant = event.tenant AND d.message_id = event.id)
	AND NOT EXISTS (SELECT 1 FROM public.outbox_deliveries d
	                WHERE d.tenant = event.tenant AND d.message_id = event.id AND d.state <> 'sent')`

func (transaction *transaction) pruneOutboxEvents(ctx context.Context, region string, cutoff time.Time) (int, error) {
	rows, err := transaction.native.Query(ctx, `
		SELECT event.id FROM public.outbox_messages AS event
		WHERE event.tenant = $1 AND event.region = $2 AND event.created_at < $3 AND `+fullySent+`
		ORDER BY event.created_at, event.id LIMIT $4 FOR UPDATE OF event SKIP LOCKED`,
		transaction.tenant, region, cutoff, outboxUpkeepPage)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	// Recheck after locking the events so a concurrently committed replay can keep its event.
	_, err = transaction.native.Exec(ctx, `
		WITH eligible AS (
			SELECT event.id FROM public.outbox_messages AS event
			WHERE event.tenant = $1 AND event.id = ANY($2) AND `+fullySent+`
		), removed AS (
			DELETE FROM public.outbox_deliveries AS delivery USING eligible
			WHERE delivery.tenant = $1 AND delivery.message_id = eligible.id
		)
		DELETE FROM public.outbox_messages AS event USING eligible
		WHERE event.tenant = $1 AND event.id = eligible.id`, transaction.tenant, ids)
	return len(ids), err
}

const outboxUpkeepQueue = "outbox_upkeep"

type outboxUpkeepArgs struct{}

func (outboxUpkeepArgs) Kind() string { return outboxUpkeepQueue }

type outboxUpkeepWorker struct {
	river.WorkerDefaults[outboxUpkeepArgs]
	work func(context.Context) error
}

func (worker *outboxUpkeepWorker) Work(ctx context.Context, _ *river.Job[outboxUpkeepArgs]) error {
	return worker.work(ctx)
}

// RegisterOutboxUpkeep installs the worker and its leader-scheduled periodic job.
func (jobs *Jobs) RegisterOutboxUpkeep(every time.Duration, work func(context.Context) error) error {
	if jobs.config == nil || jobs.client != nil {
		return errors.New("outbox upkeep requires NewWorkerJobs before Start")
	}
	if every <= 0 || work == nil {
		return fmt.Errorf("%w: invalid outbox upkeep worker", platform.ErrRejected)
	}
	if _, exists := jobs.config.Queues[outboxUpkeepQueue]; exists {
		return fmt.Errorf("job queue %q is already registered", outboxUpkeepQueue)
	}
	if jobs.config.Workers == nil {
		jobs.config.Workers = river.NewWorkers()
	}
	if err := river.AddWorkerSafely(jobs.config.Workers, &outboxUpkeepWorker{work: work}); err != nil {
		return err
	}
	jobs.config.Queues[outboxUpkeepQueue] = river.QueueConfig{MaxWorkers: 1}
	if !jobs.config.LeaderElectionDisabled {
		jobs.config.PeriodicJobs = append(jobs.config.PeriodicJobs, river.NewPeriodicJob(river.PeriodicInterval(every),
			func() (river.JobArgs, *river.InsertOpts) {
				return outboxUpkeepArgs{}, &river.InsertOpts{Queue: outboxUpkeepQueue}
			}, &river.PeriodicJobOpts{ID: outboxUpkeepQueue, RunOnStart: true}))
	}
	return nil
}
