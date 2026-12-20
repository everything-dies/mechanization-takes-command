package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

func (jobArguments) Kind() string { return "service_contracts_work" }

// Jobs adapts the configured River client to platform.Jobs.
type Jobs struct {
	client *river.Client[pgx.Tx]
}

var _ platform.Jobs = (*Jobs)(nil)

// NewJobs wraps the River client configured for this service's registered workers.
func NewJobs(client *river.Client[pgx.Tx]) *Jobs { return &Jobs{client: client} }

func (jobs *Jobs) Insert(ctx context.Context, tx platform.Tx, spec platform.JobSpec) (platform.JobRef, error) {
	return InsertJob(ctx, tx, spec)
}

func (jobs *Jobs) State(ctx context.Context, tx platform.Tx, reference platform.JobRef) (platform.JobState, error) {
	backend, err := jobTransaction(tx, reference)
	if err != nil {
		return platform.JobState{}, err
	}
	row, err := jobs.client.JobGetTx(ctx, backend.transaction.native, reference.ID)
	if err != nil {
		if errors.Is(err, river.ErrNotFound) {
			return platform.JobState{}, platform.ErrNotFound
		}
		return platform.JobState{}, mapError(err)
	}
	if row.Queue != reference.Queue {
		return platform.JobState{}, fmt.Errorf("%w: job queue does not match reference", platform.ErrRejected)
	}
	state := platform.JobState{State: string(row.State), Attempts: row.Attempt}
	if row.AttemptedAt != nil {
		state.AttemptedAt = *row.AttemptedAt
	}
	if row.FinalizedAt != nil {
		state.FinalizedAt = *row.FinalizedAt
	}
	return state, nil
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
	_, err = river.JobCompleteTx[*riverpgxv5.Driver](ctx, backend.transaction.native, &river.Job[jobArguments]{JobRow: row})
	return mapError(err)
}

func (jobs *Jobs) Start(ctx context.Context) error { return jobs.client.Start(ctx) }

func (jobs *Jobs) Stop(ctx context.Context) error { return jobs.client.Stop(ctx) }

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
