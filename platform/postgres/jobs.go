package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

// Jobs adapts the configured River client to platform.Jobs.
type Jobs struct {
	client  *river.Client[pgx.Tx]
	pool    *pgxpool.Pool
	config  *river.Config
	tracked map[string]func(context.Context, platform.JobRef, string, string, int) error
	relay   map[string]func(context.Context, platform.JobRef, string, int, int, time.Duration) error
	prune   map[string]func(context.Context) error
}

var _ platform.TrackedJobs = (*Jobs)(nil)

// NewJobs wraps the River client configured for this service's registered workers.
func NewJobs(client *river.Client[pgx.Tx]) *Jobs { return &Jobs{client: client} }

// NewWorkerJobs configures a River client that receives generated workers before Start.
func NewWorkerJobs(pool *pgxpool.Pool, config river.Config) *Jobs {
	config.Schema = "public"
	config.Queues = maps.Clone(config.Queues)
	config.PeriodicJobs = slices.Clone(config.PeriodicJobs)
	if config.Queues == nil {
		config.Queues = make(map[string]river.QueueConfig)
	}
	return &Jobs{pool: pool, config: &config, tracked: make(map[string]func(context.Context, platform.JobRef, string, string, int) error),
		prune: make(map[string]func(context.Context) error)}
}

// RetainDiscarded sets retention for terminal dispatch failures before workers start.
func (jobs *Jobs) RetainDiscarded(retention time.Duration) error {
	if jobs.config == nil || jobs.client != nil {
		return errors.New("job retention requires NewWorkerJobs before Start")
	}
	jobs.config.DiscardedJobRetentionPeriod = retention
	jobs.config.CancelledJobRetentionPeriod = retention
	return nil
}

func (jobs *Jobs) RegisterTracked(queue string, workers int, timeout time.Duration,
	work func(context.Context, platform.JobRef, string, string, int) error, prune func(context.Context) error) error {
	if jobs.config == nil || jobs.client != nil {
		return errors.New("tracked workers require NewWorkerJobs before Start")
	}
	if _, exists := jobs.config.Queues[queue]; exists {
		return fmt.Errorf("job queue %q is already registered", queue)
	}
	jobs.config.Queues[queue] = river.QueueConfig{MaxWorkers: workers}
	jobs.tracked[queue] = work
	if prune != nil {
		jobs.prune[queue] = prune
	}
	if (jobs.config.RescueStuckJobsAfter == 0 && timeout >= time.Hour) ||
		(jobs.config.RescueStuckJobsAfter > 0 && timeout >= jobs.config.RescueStuckJobsAfter) {
		jobs.config.RescueStuckJobsAfter = timeout + time.Minute
	}
	return nil
}

func (jobs *Jobs) Insert(ctx context.Context, tx platform.Tx, spec platform.JobSpec) (platform.JobRef, error) {
	return InsertJob(ctx, tx, spec)
}

func (jobs *Jobs) State(ctx context.Context, tx platform.Tx, reference platform.JobRef) (platform.JobState, error) {
	backend, err := jobTransaction(tx, reference)
	if err != nil {
		return platform.JobState{}, err
	}
	client := jobs.client
	if client == nil {
		client, err = transactionalJobs()
		if err != nil {
			return platform.JobState{}, err
		}
	}
	row, err := client.JobGetTx(ctx, backend.transaction.native, reference.ID)
	if err != nil {
		if errors.Is(err, river.ErrNotFound) {
			return platform.JobState{}, platform.ErrNotFound
		}
		return platform.JobState{}, mapError(err)
	}
	if row.Queue != reference.Queue {
		return platform.JobState{}, fmt.Errorf("%w: job queue does not match reference", platform.ErrRejected)
	}
	state := platform.JobState{State: string(row.State), Attempts: row.Attempt, MaxAttempts: row.MaxAttempts}
	if row.AttemptedAt != nil {
		state.AttemptedAt = *row.AttemptedAt
	}
	if row.FinalizedAt != nil {
		state.FinalizedAt = *row.FinalizedAt
	}
	return state, nil
}

func (*Jobs) FenceAttempt(ctx context.Context, tx platform.Tx, reference platform.JobRef, attempt int) error {
	backend, err := jobTransaction(tx, reference)
	if err != nil {
		return err
	}
	client, err := transactionalJobs()
	if err != nil {
		return err
	}
	// Under repeatable read the write detects a rescue since State, leaving cancellation and discard to River.
	row, err := client.JobUpdateTx(ctx, backend.transaction.native, reference.ID, nil)
	if err != nil {
		return mapError(err)
	}
	if row.Queue != reference.Queue || row.State != "running" || row.Attempt != attempt {
		return platform.ErrConflict
	}
	return nil
}

func (jobs *Jobs) Complete(ctx context.Context, tx platform.Tx, reference platform.JobRef) error {
	backend, err := jobTransaction(tx, reference)
	if err != nil {
		return err
	}
	row, err := jobs.client.JobGetTx(ctx, backend.transaction.native, reference.ID)
	if err != nil {
		if errors.Is(err, river.ErrNotFound) {
			return platform.ErrNotFound
		}
		return mapError(err)
	}
	if row.Queue != reference.Queue {
		return fmt.Errorf("%w: job queue does not match reference", platform.ErrRejected)
	}
	if row.State != "running" {
		return fmt.Errorf("%w: job is not running", platform.ErrConflict)
	}
	if attempt, ok := ctx.Value(jobAttemptKey{}).(jobAttempt); ok &&
		(attempt.ref != reference || attempt.number != row.Attempt) {
		return platform.ErrConflict
	}
	completed, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, backend.transaction.native, &river.Job[jobArguments]{JobRow: row})
	if err != nil {
		return mapError(err)
	}
	if completed.State != "completed" {
		return platform.ErrConflict
	}
	return nil
}

func (jobs *Jobs) Start(ctx context.Context) error {
	if jobs.config != nil {
		if jobs.client != nil {
			return errors.New("job workers are already configured")
		}
		if len(jobs.config.Queues) == 0 {
			return nil
		}
		if len(jobs.tracked) != 0 {
			if jobs.config.Workers == nil {
				jobs.config.Workers = river.NewWorkers()
			}
			if err := jobs.registerRiverWorker(); err != nil {
				return err
			}
			if len(jobs.prune) != 0 {
				if err := jobs.registerRetentionWorker(); err != nil {
					return err
				}
			}
		}
		client, err := river.NewClient(riverpgxv5.New(jobs.pool), jobs.config)
		if err != nil {
			return err
		}
		jobs.client = client
	}
	return jobs.client.Start(ctx)
}

func (jobs *Jobs) Stop(ctx context.Context) error {
	if jobs.client == nil {
		return nil
	}
	return jobs.client.Stop(ctx)
}

func (jobs *Jobs) registerRiverWorker() (err error) {
	defer func() {
		if failure := recover(); failure != nil {
			err = fmt.Errorf("register tracked worker: %v", failure)
		}
	}()
	args := trackedJobArguments{aliases: make([]string, 0, len(jobs.tracked))}
	// Recover work admitted before tracked workers shared a job kind.
	for queue := range jobs.tracked {
		args.aliases = append(args.aliases, queue+"_process")
	}
	river.AddWorkerArgs(jobs.config.Workers, args, &trackedWorker{jobs: jobs})
	return nil
}

type trackedJobArguments struct {
	jobArguments
	aliases []string
}

func (trackedJobArguments) Kind() string { return platform.TrackedJobKind }

func (args trackedJobArguments) KindAliases() []string { return args.aliases }

type jobAttemptKey struct{}

type jobAttempt struct {
	ref    platform.JobRef
	number int
}

func withJobAttempt(ctx context.Context, ref platform.JobRef, number int) context.Context {
	return context.WithValue(ctx, jobAttemptKey{}, jobAttempt{ref: ref, number: number})
}

type trackedWorker struct {
	river.WorkerDefaults[trackedJobArguments]
	jobs *Jobs
}

func (*trackedWorker) Timeout(job *river.Job[trackedJobArguments]) time.Duration {
	return max(0, job.Args.Timeout)
}

func (worker *trackedWorker) Work(ctx context.Context, job *river.Job[trackedJobArguments]) error {
	work := worker.jobs.tracked[job.Queue]
	if work == nil || job.Args.Tenant == "" || job.Args.RecordID == "" {
		return river.JobCancel(platform.ErrRejected)
	}
	ref := platform.JobRef{ID: job.ID, Queue: job.Queue}
	err := work(withJobAttempt(ctx, ref, job.Attempt), ref, job.Args.Tenant, job.Args.RecordID, job.Attempt)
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

func jobTransaction(tx platform.Tx, reference platform.JobRef) (relationalTransaction, error) {
	backend, ok := relational.Open(tx, relational.Key()).(relationalTransaction)
	if !ok {
		return relationalTransaction{}, fmt.Errorf("%w: job operation requires a PostgreSQL transaction", platform.ErrRejected)
	}
	if reference.ID <= 0 || reference.Queue == "" {
		return relationalTransaction{}, fmt.Errorf("%w: invalid job reference", platform.ErrRejected)
	}
	return backend, nil
}
