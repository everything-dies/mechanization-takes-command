package postgres_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
)

// TestQueueInsertSharesBusinessTransaction checks visibility, rollback and commit from a separate session.
func TestQueueInsertSharesBusinessTransaction(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	database := postgres.New(pool)
	observer, err := pool.Acquire(ctx)
	if err != nil {
		test.Fatal(err)
	}
	defer observer.Release()

	const queue = "parking"
	rollback := errors.New("roll back parking change")
	visibility := func(jobID int64, want bool) error {
		var kind, storedQueue, tenant, record string
		var attempts int
		err := observer.QueryRow(ctx, `SELECT kind, queue, args->>'tenant', args->>'recordId', max_attempts
			FROM public.river_job WHERE id = $1`, jobID).Scan(&kind, &storedQueue, &tenant, &record, &attempts)
		if !want && errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if !want || err != nil || kind != "reprice_tariff" || storedQueue != queue || tenant != "lisbon" || record != "day-rate" || attempts != 3 {
			return errors.Join(fmt.Errorf("second session read job %d as %q %q %q %q with %d attempts, expected job present: %t",
				jobID, kind, storedQueue, tenant, record, attempts, want), err)
		}
		return nil
	}
	for _, commit := range []bool{false, true} {
		var job platform.JobRef
		err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
			if _, err := transaction.Put("tariff_drafts", "day-rate", 120, platform.Absent); err != nil {
				return err
			}
			var insertError error
			job, insertError = postgres.InsertJob(ctx, transaction, platform.JobSpec{
				Kind: "reprice_tariff", Queue: queue, RecordID: "day-rate", Attempts: 3,
			})
			if insertError != nil {
				return insertError
			}
			if job.ID <= 0 || job.Queue != queue {
				return fmt.Errorf("unexpected job reference: %+v", job)
			}
			if err := visibility(job.ID, false); err != nil {
				return err
			}
			if !commit {
				return rollback
			}
			return nil
		})
		if (commit && err != nil) || (!commit && !errors.Is(err, rollback)) {
			test.Fatalf("transaction with commit=%t returned %v", commit, err)
		}
		if visibilityError := visibility(job.ID, commit); visibilityError != nil {
			test.Fatal(visibilityError)
		}
		run(test, database, "lisbon", func(transaction platform.Tx) error {
			var price int
			_, err := transaction.Get("tariff_drafts", "day-rate", &price)
			if (commit && err == nil && price == 120) || (!commit && errors.Is(err, platform.ErrNotFound)) {
				return nil
			}
			return errors.Join(fmt.Errorf("business row after commit=%t has price %d", commit, price), err)
		})
	}
}
