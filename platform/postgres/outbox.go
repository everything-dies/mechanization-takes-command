package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/riverqueue/river"
)

const outboxDeliveryKind = "outbox_delivery"

type outboxJobArguments struct {
	DeliveryID string `json:"deliveryId"`
}

func (outboxJobArguments) Kind() string { return outboxDeliveryKind }

var _ platform.OutboxTx = (*transaction)(nil)
var _ platform.ReplayTx = (*transaction)(nil)
var _ platform.RelayTx = (*transaction)(nil)
var _ platform.RelayJobs = (*Jobs)(nil)
var _ platform.Deliveries = (*Store)(nil)

// Status returns the durable delivery state and reconciles failures recorded by River.
func (store *Store) Status(ctx context.Context, tenant string, deliveryID string) (platform.DeliveryState, error) {
	if tenant == "" || tenant == platform.EveryTenant || deliveryID == "" {
		return platform.DeliveryState{}, platform.ErrNotFound
	}
	var status platform.DeliveryState
	// Read both records from one snapshot so a concurrent send cannot split the outcome.
	err := store.Transaction(ctx, platform.TxOptions{Tenant: tenant, ReadOnly: true, Isolation: platform.RepeatableRead}, func(tx platform.Tx) error {
		var job platform.JobRef
		if queryError := tx.(*transaction).native.QueryRow(ctx, `
			SELECT delivery.id, delivery.state, delivery.attempts, COALESCE(delivery.updated_at, event.created_at),
			       delivery.error_code, delivery.job_id, delivery.sink
			FROM public.outbox_deliveries AS delivery
			JOIN public.outbox_messages AS event ON (event.tenant, event.id) = (delivery.tenant, delivery.message_id)
			WHERE delivery.tenant = $1 AND delivery.id = $2`, tenant, deliveryID).
			Scan(&status.DeliveryID, &status.State, &status.Attempts, &status.UpdatedAt, &status.ErrorCode, &job.ID, &job.Queue); queryError != nil {
			return queryError
		}
		if status.State != "pending" && status.Attempts > 0 {
			return nil
		}
		var jobs Jobs
		jobState, stateError := jobs.State(ctx, tx, job)
		if errors.Is(stateError, platform.ErrNotFound) {
			if status.State == "pending" {
				status.State, status.ErrorCode = "failed", "failed"
			}
			return nil
		}
		if stateError != nil {
			return stateError
		}
		status.Attempts = jobState.Attempts
		if status.State == "pending" && (jobState.State == "discarded" || jobState.State == "cancelled") {
			status.State, status.ErrorCode = "failed", jobState.State
		}
		return nil
	})
	if err != nil {
		return platform.DeliveryState{}, err
	}
	return status, nil
}

func (transaction *transaction) InsertDelivery(ctx context.Context, delivery platform.Delivery, attempts int) error {
	// Reserve the job ID first so the delivery always has a job reference.
	job, err := InsertJob(ctx, transaction, platform.JobSpec{
		Kind: outboxDeliveryKind, Queue: delivery.Sink, RecordID: delivery.ID, Attempts: attempts,
	})
	if err != nil {
		return err
	}
	_, err = transaction.native.Exec(ctx, `
		INSERT INTO public.outbox_deliveries (id, message_id, sink, replay_number, job_id)
		VALUES ($1, $2, $3, $4, $5)`,
		delivery.ID, delivery.MessageID, delivery.Sink, delivery.Replay, job.ID)
	return mapError(err)
}

func (transaction *transaction) LockReplay(ctx context.Context, id, sink, region string) (platform.Delivery, error) {
	return transaction.LockReplaySince(ctx, id, sink, region, time.Time{})
}

func (transaction *transaction) LockReplaySince(ctx context.Context, id, sink, region string, cutoff time.Time) (platform.Delivery, error) {
	delivery := platform.Delivery{Sink: sink}
	// Lock the event before the delivery so retention cannot remove it during a replay.
	err := transaction.native.QueryRow(ctx, `
		SELECT event.id
		FROM public.outbox_deliveries AS original
		JOIN public.outbox_messages AS event ON (event.tenant, event.id) = (original.tenant, original.message_id)
		WHERE original.tenant = $1 AND original.id = $2 AND original.sink = $3
		  AND original.replay_number = 0 AND event.region = $4 AND original.created_at >= $5
		FOR KEY SHARE OF event`, transaction.tenant, id, sink, region, cutoff).Scan(&delivery.MessageID)
	if err != nil {
		return delivery, mapError(err)
	}
	// Advance the row version so a concurrent resend with an older snapshot retries.
	result, err := transaction.native.Exec(ctx, `
		UPDATE public.outbox_deliveries SET job_id = job_id
		WHERE tenant = $1 AND id = $2 AND sink = $3 AND message_id = $4 AND replay_number = 0`,
		transaction.tenant, id, sink, delivery.MessageID)
	if err != nil {
		return delivery, mapError(err)
	}
	if result.RowsAffected() != 1 {
		return delivery, platform.ErrNotFound
	}
	err = transaction.native.QueryRow(ctx, `
		SELECT max(replay_number) + 1 FROM public.outbox_deliveries
		WHERE tenant = $1 AND message_id = $2 AND sink = $3`,
		transaction.tenant, delivery.MessageID, sink).Scan(&delivery.Replay)
	return delivery, mapError(err)
}

func (transaction *transaction) DeliveryTenant(ctx context.Context, job platform.JobRef, id string, region string) (string, error) {
	var tenant string
	err := transaction.native.QueryRow(ctx, `
		SELECT delivery.tenant
		FROM public.outbox_deliveries AS delivery
		JOIN public.outbox_messages AS event ON (event.tenant, event.id) = (delivery.tenant, delivery.message_id)
		WHERE delivery.job_id = $1 AND delivery.id = $2 AND delivery.sink = $3 AND event.region = $4`,
		job.ID, id, job.Queue, region).Scan(&tenant)
	return tenant, mapError(err)
}

func (transaction *transaction) LoadDelivery(ctx context.Context, job platform.JobRef, id string) (platform.Delivery, platform.Outbound, string, error) {
	var delivery platform.Delivery
	var event platform.Outbound
	var state string
	err := transaction.native.QueryRow(ctx, `
		SELECT delivery.id, delivery.sink, delivery.replay_number, delivery.state,
		       event.id, event.topic, event.region, event.tenant, event.trace_id, event.body_bytes, event.created_at
		FROM public.outbox_deliveries AS delivery
		JOIN public.outbox_messages AS event ON (event.tenant, event.id) = (delivery.tenant, delivery.message_id)
		WHERE delivery.tenant = $1 AND delivery.job_id = $2 AND delivery.id = $3 AND delivery.sink = $4`,
		transaction.tenant, job.ID, id, job.Queue).Scan(&delivery.ID, &delivery.Sink, &delivery.Replay, &state,
		&event.ID, &event.Topic, &event.Region, &event.Tenant, &event.TraceID, &event.Body, &event.CreatedAt)
	delivery.MessageID = event.ID
	return delivery, event, state, mapError(err)
}

func (transaction *transaction) FinishDelivery(ctx context.Context, job platform.JobRef, id string, attempt int, code string) error {
	// The caller uses repeatable read so a River job write detects a superseded attempt.
	var jobs Jobs
	jobState, err := jobs.State(ctx, transaction, job)
	if err != nil {
		return err
	}
	if jobState.State != "running" || jobState.Attempts != attempt {
		return platform.ErrConflict
	}
	state := "sent"
	if code != "" {
		if err = jobs.FenceAttempt(ctx, transaction, job, attempt); err != nil {
			return err
		}
		state = "failed"
	}
	result, err := transaction.native.Exec(ctx, `
		UPDATE public.outbox_deliveries
		SET state = $1, error_code = $2, attempts = $7, updated_at = statement_timestamp()
		WHERE tenant = $3 AND id = $4 AND job_id = $5 AND sink = $6 AND state = 'pending'`,
		state, code, transaction.tenant, id, job.ID, job.Queue, attempt)
	if err != nil {
		return mapError(err)
	}
	if result.RowsAffected() != 1 {
		return platform.ErrConflict
	}
	return nil
}

func (jobs *Jobs) RegisterRelay(queue string, workers int, work func(context.Context, platform.JobRef, string, int, int, time.Duration) error) error {
	if jobs.config == nil || jobs.client != nil {
		return errors.New("relay workers require NewWorkerJobs before Start")
	}
	if _, exists := jobs.config.Queues[queue]; exists {
		return fmt.Errorf("job queue %q is already registered", queue)
	}
	if len(jobs.relay) == 0 {
		if jobs.config.Workers == nil {
			jobs.config.Workers = river.NewWorkers()
		}
		if err := river.AddWorkerSafely(jobs.config.Workers, &relayWorker{jobs: jobs}); err != nil {
			return err
		}
		jobs.relay = make(map[string]func(context.Context, platform.JobRef, string, int, int, time.Duration) error)
	}
	jobs.config.Queues[queue] = river.QueueConfig{MaxWorkers: workers}
	jobs.relay[queue] = work
	return nil
}

type relayWorker struct {
	river.WorkerDefaults[outboxJobArguments]
	jobs *Jobs
}

func (worker *relayWorker) Work(ctx context.Context, job *river.Job[outboxJobArguments]) error {
	work := worker.jobs.relay[job.Queue]
	if work == nil || job.Args.DeliveryID == "" {
		return river.JobCancel(platform.ErrRejected)
	}
	ref := platform.JobRef{ID: job.ID, Queue: job.Queue}
	err := work(withJobAttempt(ctx, ref, job.Attempt), ref, job.Args.DeliveryID, job.Attempt, job.MaxAttempts, worker.persistTimeout())
	switch {
	case err == nil:
		return nil
	case errors.Is(err, platform.ErrDeferJob):
		return river.JobSnooze(10 * time.Second)
	case errors.Is(err, platform.ErrRejected):
		return river.JobCancel(platform.ErrRejected)
	default:
		return platform.ErrUnavailable
	}
}

func (worker *relayWorker) persistTimeout() time.Duration {
	if timeout := worker.jobs.config.JobTimeout; timeout > 0 {
		return timeout
	}
	return river.JobTimeoutDefault
}
