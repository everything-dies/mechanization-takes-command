package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/internal/relational"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// Flows is the PostgreSQL store for flow runs and guards.
type Flows struct{}

var _ platform.Flows = Flows{}
var _ platform.FlowHistory = Flows{}

func flowTransaction(tx platform.Tx) (*transaction, error) {
	backend, ok := relational.Open(tx, relational.Key()).(relationalTransaction)
	if !ok {
		return nil, fmt.Errorf("%w: flows require a PostgreSQL transaction", platform.ErrRejected)
	}
	return backend.transaction, nil
}

func (Flows) Insert(ctx context.Context, tx platform.Tx, run platform.FlowRun) error {
	backend, err := flowTransaction(tx)
	if err != nil {
		return err
	}
	_, err = backend.native.Exec(ctx, `WITH inserted AS (
		INSERT INTO public.flow_runs (tenant, id, feature, region, request_key, principal, trace_id, job_id, job_queue,
			state, state_version, state_data, result, failure_code, completion_hash, delivery_id,
			accepted_at, started_at, finished_at, expires_at, updated_at, partner)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NULLIF($14,''),$15,$16,
			COALESCE($17,now()),$18,$19,$20,COALESCE($21,now()),$22)
		RETURNING tenant, id, feature, region
	)
	INSERT INTO public.flow_run_tenants (run_id, city, feature, region) SELECT id, tenant, feature, region FROM inserted`,
		run.Tenant, run.ID, run.Feature, run.Region, run.RequestKey, run.Principal, run.TraceID, run.Job.ID, run.Job.Queue,
		run.State, run.StateVersion, run.StateData, run.Result, run.FailureCode, run.CompletionHash, run.DeliveryID,
		nullableTime(run.AcceptedAt), nullableTime(run.StartedAt), nullableTime(run.FinishedAt), nullableTime(run.ExpiresAt), nullableTime(run.UpdatedAt), run.Partner)
	return mapError(err)
}

const flowRows = `SELECT tenant, id, version, feature, region, request_key, principal, trace_id, job_id, job_queue,
	state, state_version, state_data, result, COALESCE(failure_code, ''), completion_hash, delivery_id,
	accepted_at, started_at, finished_at, expires_at, updated_at, partner
	FROM public.flow_runs WHERE tenant = $1 AND feature = $2`

func (Flows) Lookup(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
	return lookupFlow(ctx, tx, feature, id, flowRows+" AND id = $3")
}

func (Flows) Lock(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
	return lookupFlow(ctx, tx, feature, id, flowRows+" AND id = $3 FOR UPDATE")
}

func (Flows) LockByDelivery(ctx context.Context, tx platform.Tx, feature, deliveryID string) (platform.FlowRun, error) {
	return lookupFlow(ctx, tx, feature, deliveryID, flowRows+" AND delivery_id = $3 AND delivery_id <> '' FOR UPDATE")
}

func lookupFlow(ctx context.Context, tx platform.Tx, feature, key, query string) (platform.FlowRun, error) {
	backend, err := flowTransaction(tx)
	if err != nil {
		return platform.FlowRun{}, err
	}
	run, err := scanFlow(backend.native.QueryRow(ctx, query, backend.tenant, feature, key))
	return run, mapError(err)
}

func scanFlow(row pgx.Row) (platform.FlowRun, error) {
	var run platform.FlowRun
	var started, finished pgtype.Timestamptz
	err := row.Scan(&run.Tenant, &run.ID, &run.Version, &run.Feature, &run.Region, &run.RequestKey, &run.Principal,
		&run.TraceID, &run.Job.ID, &run.Job.Queue, &run.State, &run.StateVersion, &run.StateData, &run.Result,
		&run.FailureCode, &run.CompletionHash, &run.DeliveryID, &run.AcceptedAt, &started, &finished, &run.ExpiresAt, &run.UpdatedAt, &run.Partner)
	if err != nil {
		return platform.FlowRun{}, err
	}
	run.StartedAt, run.FinishedAt = started.Time, finished.Time
	return run, nil
}

func (Flows) Save(ctx context.Context, tx platform.Tx, run platform.FlowRun) error {
	backend, err := flowTransaction(tx)
	if err != nil {
		return err
	}
	tag, err := backend.native.Exec(ctx, `UPDATE public.flow_runs
		SET version = version + 1, job_id = $4, job_queue = $5, state = $6, state_version = $7, state_data = $8,
			result = $9, failure_code = NULLIF($10,''), completion_hash = $11, delivery_id = $12,
			started_at = $13, finished_at = $14, expires_at = $15, updated_at = now()
		WHERE tenant = $1 AND feature = $2 AND id = $3`,
		run.Tenant, run.Feature, run.ID, run.Job.ID, run.Job.Queue, run.State, run.StateVersion, run.StateData,
		run.Result, run.FailureCode, run.CompletionHash, run.DeliveryID,
		nullableTime(run.StartedAt), nullableTime(run.FinishedAt), nullableTime(run.ExpiresAt))
	if err == nil && tag.RowsAffected() == 0 {
		return platform.ErrNotFound
	}
	return mapError(err)
}

func (Flows) FindTenant(ctx context.Context, tx platform.Tx, feature, region, id string) (string, error) {
	backend, err := flowTransaction(tx)
	if err != nil {
		return "", err
	}
	var tenant string
	err = backend.native.QueryRow(ctx, `SELECT city FROM public.flow_run_tenants
		WHERE run_id = $1 AND feature = $2 AND region = $3 AND (city = $4 OR $4 = '*')`, id, feature, region, backend.tenant).Scan(&tenant)
	return tenant, mapError(err)
}

func (Flows) LockGuardRow(ctx context.Context, tx platform.Tx, rowTable, rowID string) error {
	backend, err := flowTransaction(tx)
	if err != nil {
		return err
	}
	table := pgx.Identifier{"public", rowTable}.Sanitize()
	for range 8 {
		tag, err := backend.native.Exec(ctx, "UPDATE "+table+" SET id = id WHERE tenant = $1 AND id = $2", backend.tenant, rowID)
		if err != nil || tag.RowsAffected() != 0 {
			return mapError(err)
		}
		// An update waiting on a deleted row can miss a reinsertion visible to the next statement.
		var exists bool
		if err := backend.native.QueryRow(ctx, "SELECT EXISTS (SELECT FROM "+table+" WHERE tenant = $1 AND id = $2)",
			backend.tenant, rowID).Scan(&exists); err != nil {
			return mapError(err)
		}
		if !exists {
			return platform.ErrNotFound
		}
	}
	return platform.ErrRetryTransaction
}

func (Flows) InsertGuard(ctx context.Context, tx platform.Tx, guard platform.FlowGuard) error {
	backend, err := flowTransaction(tx)
	if err != nil {
		return err
	}
	_, err = backend.native.Exec(ctx, `INSERT INTO public.flow_guards (tenant, row_table, row_id, run_id, created_at)
		VALUES ($1,$2,$3,$4,COALESCE($5,now()))`, guard.Tenant, guard.RowTable, guard.RowID, guard.RunID, nullableTime(guard.CreatedAt))
	return mapError(err)
}

func (Flows) GuardRun(ctx context.Context, tx platform.Tx, rowTable, rowID string) (string, error) {
	backend, err := flowTransaction(tx)
	if err != nil {
		return "", err
	}
	var run string
	err = backend.native.QueryRow(ctx, `SELECT run_id FROM public.flow_guards WHERE tenant = $1 AND row_table = $2 AND row_id = $3`,
		backend.tenant, rowTable, rowID).Scan(&run)
	return run, mapError(err)
}

func (Flows) RemoveGuard(ctx context.Context, tx platform.Tx, runID string) (int64, error) {
	backend, err := flowTransaction(tx)
	if err != nil {
		return 0, err
	}
	tag, err := backend.native.Exec(ctx, `DELETE FROM public.flow_guards WHERE tenant = $1 AND run_id = $2`, backend.tenant, runID)
	return tag.RowsAffected(), mapError(err)
}

const openFlowRows = flowRows + ` AND state IN ('pending', 'running', 'ready') AND state_version <= $3`

func (Flows) ListOpen(ctx context.Context, tx platform.Tx, feature string, stateVersion, limit int, after *platform.FlowRun) ([]platform.FlowRun, error) {
	return listFlows(ctx, tx, feature, stateVersion, limit, after, openFlowRows)
}

func (Flows) ListExpired(ctx context.Context, tx platform.Tx, feature string, cutoff time.Time, stateVersion, limit int, after *platform.FlowRun) ([]platform.FlowRun, error) {
	return listFlows(ctx, tx, feature, stateVersion, limit, after, openFlowRows+` AND expires_at <= $5`, cutoff)
}

func listFlows(ctx context.Context, tx platform.Tx, feature string, stateVersion, limit int, after *platform.FlowRun, query string, filters ...any) ([]platform.FlowRun, error) {
	backend, err := flowTransaction(tx)
	if err != nil {
		return nil, err
	}
	args := append([]any{backend.tenant, feature, stateVersion, limit}, filters...)
	if after != nil {
		next := len(args) + 1
		query += fmt.Sprintf(" AND (state, expires_at, id) > ($%d,$%d,$%d)", next, next+1, next+2)
		args = append(args, after.State, after.ExpiresAt, after.ID)
	}
	rows, err := backend.native.Query(ctx, query+` ORDER BY state, expires_at, id LIMIT $4`, args...)
	if err != nil {
		return nil, mapError(err)
	}
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (platform.FlowRun, error) { return scanFlow(row) })
	return runs, mapError(err)
}

func (Flows) List(ctx context.Context, tx platform.Tx, feature string, filter platform.FlowRunFilter) ([]platform.FlowRunSummary, error) {
	backend, err := flowTransaction(tx)
	if err != nil {
		return nil, err
	}
	if filter.Limit < 0 || filter.Limit > backend.scan {
		return nil, platform.ErrRejected
	}
	if filter.Limit == 0 {
		filter.Limit = backend.scan
	}
	rows, err := backend.native.Query(ctx, `SELECT id, feature, state, COALESCE(failure_code, ''), accepted_at, started_at, finished_at, expires_at
		FROM public.flow_runs WHERE tenant = $1 AND feature = $2 AND ($3 = '' OR state = $3) AND id > $4
		ORDER BY id LIMIT $5`, backend.tenant, feature, filter.State, filter.AfterID, filter.Limit)
	if err != nil {
		return nil, mapError(err)
	}
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (platform.FlowRunSummary, error) {
		var run platform.FlowRunSummary
		var started, finished pgtype.Timestamptz
		scanErr := row.Scan(&run.ID, &run.Feature, &run.State, &run.FailureCode, &run.AcceptedAt, &started, &finished, &run.ExpiresAt)
		run.StartedAt, run.FinishedAt = started.Time, finished.Time
		return run, scanErr
	})
	return runs, mapError(err)
}

const deleteEnded = `WITH ended AS (
		DELETE FROM public.flow_runs WHERE tenant = $1 AND feature = $2
			AND state IN ('completed', 'applied', 'discarded', 'failed', 'timed_out') `

const deleteFlowReferences = ` RETURNING id, region, request_key
	), unmapped AS (
		DELETE FROM public.flow_run_tenants AS mapping USING ended
		WHERE mapping.run_id = ended.id AND mapping.city = $1 AND mapping.feature = $2 AND mapping.region = ended.region
	), forgotten AS (
		DELETE FROM public.documents AS acceptance USING ended
		WHERE acceptance.tenant = $1 AND acceptance.name = $3 AND acceptance.key = $2 || '/' || ended.request_key
			AND (acceptance.doc->>'bodyJSON')::jsonb->>'id' = ended.id
	)
	SELECT 1 FROM ended LIMIT 1`

func (Flows) Retire(ctx context.Context, tx platform.Tx, feature, id string) error {
	backend, err := flowTransaction(tx)
	if err != nil {
		return err
	}
	tag, err := backend.native.Exec(ctx, deleteEnded+"AND id = $4"+deleteFlowReferences, backend.tenant, feature, documents.Idempotency, id)
	if err != nil || tag.RowsAffected() != 0 {
		return mapError(err)
	}
	var exists bool
	err = backend.native.QueryRow(ctx, `SELECT EXISTS (SELECT FROM public.flow_runs WHERE tenant = $1 AND feature = $2 AND id = $3)`,
		backend.tenant, feature, id).Scan(&exists)
	if err != nil {
		return mapError(err)
	}
	if exists {
		return platform.ErrConflict
	}
	return platform.ErrNotFound
}

func (Flows) PruneEnded(ctx context.Context, tx platform.Tx, feature string, cutoff time.Time, stateVersion int) error {
	backend, err := flowTransaction(tx)
	if err != nil {
		return err
	}
	_, err = backend.native.Exec(ctx, deleteEnded+"AND finished_at <= $4 AND state_version <= $5"+deleteFlowReferences,
		backend.tenant, feature, documents.Idempotency, cutoff, stateVersion)
	return mapError(err)
}
