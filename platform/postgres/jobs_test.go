package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

const contractJobKind = "service_contracts_work"

type contractJobArgs struct {
	Tenant   string `json:"tenant"`
	RecordID string `json:"recordId"`
}

func (contractJobArgs) Kind() string { return contractJobKind }

type contractWorker struct {
	river.WorkerDefaults[contractJobArgs]
	database *postgres.Store
	jobs     *postgres.Jobs
	done     chan error
}

func (worker *contractWorker) Work(ctx context.Context, job *river.Job[contractJobArgs]) error {
	err := worker.database.Transaction(ctx, platform.TxOptions{Tenant: job.Args.Tenant}, func(tx platform.Tx) error {
		return worker.jobs.Complete(ctx, tx, platform.JobRef{ID: job.ID, Queue: job.Queue})
	})
	if err != nil {
		worker.done <- err
		return err
	}
	err = worker.database.Transaction(ctx, platform.TxOptions{Tenant: job.Args.Tenant}, func(tx platform.Tx) error {
		return worker.jobs.Complete(ctx, tx, platform.JobRef{ID: job.ID, Queue: job.Queue})
	})
	worker.done <- err
	return nil
}

func TestJobAdapterContract(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	database := postgres.New(pool)
	queue := "job-contract"
	done := make(chan error, 1)
	workers := river.NewWorkers()
	worker := &contractWorker{database: database, done: done}
	river.AddWorker(workers, worker)
	client, clientError := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues:  map[string]river.QueueConfig{queue: {MaxWorkers: 1}},
		Workers: workers,
	})
	if clientError != nil {
		test.Fatal(clientError)
	}
	jobs := postgres.NewJobs(client)
	worker.jobs = jobs
	if startError := jobs.Start(ctx); startError != nil {
		test.Fatal(startError)
	}
	test.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if stopError := jobs.Stop(stop); stopError != nil {
			test.Error(stopError)
		}
	})

	rollback := errors.New("rollback insertion")
	var discarded platform.JobRef
	rollbackError := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		var insertError error
		discarded, insertError = jobs.Insert(ctx, tx, platform.JobSpec{Kind: contractJobKind, Queue: queue, RecordID: "rollback"})
		if insertError != nil {
			return insertError
		}
		return rollback
	})
	if !errors.Is(rollbackError, rollback) {
		test.Fatalf("rolled back insertion returned %v", rollbackError)
	}
	stateError := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		_, lookupError := jobs.State(ctx, tx, discarded)
		if !errors.Is(lookupError, platform.ErrNotFound) {
			return errors.New("rolled back River job remained visible")
		}
		return nil
	})
	if stateError != nil {
		test.Fatal(stateError)
	}

	var reference platform.JobRef
	if transactionError := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		var insertError error
		reference, insertError = jobs.Insert(ctx, tx, platform.JobSpec{Kind: contractJobKind, Queue: queue, RecordID: "committed", Attempts: 2})
		return insertError
	}); transactionError != nil {
		test.Fatal(transactionError)
	}
	select {
	case err := <-done:
		if !errors.Is(err, platform.ErrConflict) {
			test.Fatalf("repeated delivery completion = %v, want conflict", err)
		}
	case <-time.After(5 * time.Second):
		test.Fatal("River did not deliver the committed job")
	}
	stateError = database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		state, lookupError := jobs.State(ctx, tx, reference)
		if lookupError != nil {
			return lookupError
		}
		if state.State != "completed" {
			test.Errorf("job state = %q, want completed", state.State)
		}
		return nil
	})
	if stateError != nil {
		test.Fatal(stateError)
	}
}
