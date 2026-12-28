package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/relational"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5"
)

// Operations is the PostgreSQL store for tracked work.
type Operations struct{}

var _ platform.Operations = Operations{}

func (Operations) Accept(ctx context.Context, tx platform.Tx, operation platform.Operation, waiting int) error {
	backend, err := operationTransaction(tx)
	if err != nil {
		return err
	}
	if waiting < 1 || operation.ID == "" || operation.Feature == "" || operation.Region == "" ||
		operation.Tenant == "" || operation.Principal == "" || operation.Job.ID <= 0 || operation.Job.Queue == "" {
		return fmt.Errorf("%w: invalid tracked operation", platform.ErrRejected)
	}
	slot := capacityID(operation.Region, operation.Feature)
	rows, err := backend.transaction.native.Query(ctx, `SELECT job_id, job_queue, state FROM public.lock_tracked_capacity($1,$2,$3)`,
		slot, operation.Region, operation.Feature)
	if err != nil {
		return mapError(err)
	}
	type activeJob struct {
		ID    int64
		Queue string
		State string
	}
	active, err := pgx.CollectRows(rows, pgx.RowToStructByPos[activeJob])
	if err != nil {
		return mapError(err)
	}
	var jobs Jobs
	for _, current := range active {
		state, stateError := jobs.State(ctx, tx, platform.JobRef{ID: current.ID, Queue: current.Queue})
		if errors.Is(stateError, platform.ErrNotFound) {
			continue
		}
		if stateError != nil {
			return stateError
		}
		if state.Waiting() || (state.State == "running" && current.State == "queued") {
			waiting--
			if waiting == 0 {
				return platform.ErrUnavailable
			}
		}
	}
	_, err = backend.transaction.native.Exec(ctx, `
		INSERT INTO public.tracked_operations
			(tenant, feature, id, region, principal, trace_id, input, job_id, job_queue, state, accepted_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'queued',COALESCE($10,now()))`,
		operation.Tenant, operation.Feature, operation.ID, operation.Region, operation.Principal, operation.TraceID,
		json.RawMessage(operation.Input), operation.Job.ID, operation.Job.Queue, nullableTime(operation.AcceptedAt))
	return mapError(err)
}

func capacityID(region string, feature string) string {
	key := sha256.Sum256([]byte(region + "\x00" + feature))
	return hex.EncodeToString(key[:])
}

const trackedOperationQuery = `
	SELECT id, feature, region, tenant, principal, trace_id, input, job_id, job_queue,
		state, attempts, accepted_at, started_at, finished_at, COALESCE(failure_code, ''), result
	FROM public.tracked_operations WHERE tenant=$1 AND feature=$2 AND id=$3`

func (Operations) Lookup(ctx context.Context, tx platform.Tx, feature string, id string) (platform.Operation, error) {
	return lookupOperation(ctx, tx, feature, id, trackedOperationQuery)
}

func (Operations) Lock(ctx context.Context, tx platform.Tx, feature string, id string) (platform.Operation, error) {
	return lookupOperation(ctx, tx, feature, id, trackedOperationQuery+" FOR UPDATE")
}

func lookupOperation(ctx context.Context, tx platform.Tx, feature string, id string, query string) (platform.Operation, error) {
	backend, err := operationTransaction(tx)
	if err != nil {
		return platform.Operation{}, err
	}
	var operation platform.Operation
	var input []byte
	var started, finished *time.Time
	err = backend.transaction.native.QueryRow(ctx, query,
		backend.transaction.tenant, feature, id).Scan(&operation.ID, &operation.Feature, &operation.Region, &operation.Tenant,
		&operation.Principal, &operation.TraceID, &input, &operation.Job.ID, &operation.Job.Queue, &operation.State,
		&operation.Attempts, &operation.AcceptedAt, &started, &finished, &operation.FailureCode, &operation.Result)
	if err != nil {
		return platform.Operation{}, mapError(err)
	}
	operation.Input = input
	if started != nil {
		operation.StartedAt = *started
	}
	if finished != nil {
		operation.FinishedAt = *finished
	}
	return operation, nil
}

func (Operations) Save(ctx context.Context, tx platform.Tx, operation platform.Operation) error {
	backend, err := operationTransaction(tx)
	if err != nil {
		return err
	}
	result, err := backend.transaction.native.Exec(ctx, `
		UPDATE public.tracked_operations SET state=$4, attempts=$5, started_at=$6, finished_at=$7, failure_code=$8, result=$9
		WHERE tenant=$1 AND feature=$2 AND id=$3`,
		operation.Tenant, operation.Feature, operation.ID, operation.State, operation.Attempts,
		nullableTime(operation.StartedAt), nullableTime(operation.FinishedAt), operation.FailureCode, operation.Result)
	if err != nil {
		return mapError(err)
	}
	if result.RowsAffected() == 0 {
		return platform.ErrNotFound
	}
	return nil
}

func operationTransaction(tx platform.Tx) (relationalTransaction, error) {
	backend, ok := relational.Open(tx, relational.Key()).(relationalTransaction)
	if !ok {
		return relationalTransaction{}, fmt.Errorf("%w: tracked operations require a PostgreSQL transaction", platform.ErrRejected)
	}
	return backend, nil
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value
}
