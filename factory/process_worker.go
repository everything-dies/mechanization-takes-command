package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type operationIDKey struct{}

// OperationID returns the stable identity for both Prepare and Process of a tracked attempt.
func OperationID(ctx context.Context) string {
	id, _ := ctx.Value(operationIDKey{}).(string)
	return id
}

func (endpoint Endpoint[I, R, O]) registerTracked(runtime *Runtime) error {
	jobs, ok := runtime.Deps.Jobs.(platform.TrackedJobs)
	if !ok || runtime.Deps.Operations == nil || runtime.Deps.Store == nil {
		return fmt.Errorf("%s: tracked process requires a store, operations and a tracked job adapter", endpoint.Name)
	}
	if endpoint.FanoutTenants && runtime.Deps.Tenants == nil {
		return fmt.Errorf("%s: tenant fan-out requires a city directory", endpoint.Name)
	}
	if endpoint.Request.Format == "multipart" && runtime.Deps.Files == nil {
		return fmt.Errorf("%s: tracked multipart requires file storage", endpoint.Name)
	}
	return jobs.RegisterTracked(endpoint.Name, endpoint.Capacity.Workers, endpoint.Tracked.Timeout,
		func(ctx context.Context, job platform.JobRef, tenant string, id string, attempt int) error {
			return endpoint.runTracked(ctx, runtime, job, tenant, id, attempt)
		}, func(ctx context.Context) error {
			cutoff := trackedNow(runtime).Add(-endpoint.Tracked.Retain)
			return runtime.Deps.Operations.PruneExpired(ctx, runtime.Deps.Store, runtime.Deps.Region, endpoint.Name, cutoff)
		})
}

func (endpoint Endpoint[I, R, O]) runTracked(ctx context.Context, runtime *Runtime,
	job platform.JobRef, tenant string, id string, attempt int) (runError error) {
	operations := runtime.Deps.Operations
	jobs := runtime.Deps.Jobs
	scope := featureScope{name: endpoint.Name, regional: endpoint.Tenant.From == "none", shared: endpoint.Shared, scan: endpoint.Scan}
	ctx = runtime.metricContext(ctx, scope)
	started := time.Now()
	defer func() {
		runtime.recordUnit(ctx, started, "job", jobOutcome(runError, attempt < endpoint.Tracked.Attempts))
	}()
	if scope.regional != (tenant == regionalTenant) {
		return platform.ErrRejected
	}
	if scope.regional {
		tenant = ""
	}
	var accepted platform.Operation
	err := runtime.transaction(ctx, tenant, func(tx *traced) error {
		operation, err := operations.Lock(ctx, tx, endpoint.Name, id)
		if err != nil {
			return err
		}
		if operation.Job != job || operation.Region != runtime.Deps.Region {
			return platform.ErrRejected
		}
		if operation.State == "failed" {
			return platform.ErrRejected
		}
		state, err := jobs.State(ctx, tx, job)
		if err != nil {
			return err
		}
		if state.State != "running" || state.Attempts != attempt {
			return platform.ErrUnavailable
		}
		accepted = operation
		if operation.State == "succeeded" {
			return nil
		}
		operation.State, operation.Attempts, operation.FailureCode = "running", attempt, ""
		if operation.StartedAt.IsZero() {
			operation.StartedAt = state.AttemptedAt
		}
		return operations.Save(ctx, tx, operation)
	})
	if err != nil {
		return err
	}

	// A changed River row must invalidate the snapshot used to complete this attempt.
	scope.isolation = platform.RepeatableRead
	if endpoint.Isolation == platform.Serializable {
		scope.isolation, scope.retries = endpoint.Isolation, endpoint.Retries
	}
	business := scope.context(platform.WithTrace(ctx, accepted.TraceID))
	business = context.WithValue(business, operationIDKey{}, id)
	recordFailure := func(failure error) error {
		// The attempt context may already be cancelled.
		persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), endpoint.Tracked.Timeout)
		defer cancel()
		return endpoint.recordTrackedFailure(persist, runtime, tenant, id, attempt, failure)
	}
	var input I
	var result json.RawMessage
	caller := platform.Identity{Tenant: tenant}
	if accepted.State != "succeeded" {
		if decodeErr := endpoint.decodeTracked(business, runtime.Deps.Files, accepted, &caller, &input); decodeErr != nil {
			return recordFailure(decodeErr)
		}
		if endpoint.Prepare != nil {
			endpoint.Process, err = endpoint.Prepare(business, input)
		} else if endpoint.PrepareResult != nil {
			endpoint.ProcessResult, err = endpoint.PrepareResult(business, input)
		}
		if err != nil {
			return recordFailure(err)
		}
		if endpoint.FanoutTenants {
			scope.regional = false
			result, err = endpoint.runFanout(scope.context(business), runtime, job, attempt, caller, input)
			if err != nil {
				return recordFailure(err)
			}
		}
	}
	var failure error
	err = runtime.transaction(business, tenant, func(tx *traced) error {
		failure = nil
		operation, lockError := operations.Lock(business, tx, endpoint.Name, id)
		if lockError != nil {
			return lockError
		}
		state, stateErr := jobs.State(business, tx, job)
		if stateErr != nil {
			return stateErr
		}
		if operation.Job != job || operation.Region != runtime.Deps.Region || state.State != "running" || state.Attempts != attempt {
			return platform.ErrUnavailable
		}
		if operation.State == "succeeded" {
			return jobs.Complete(business, tx, job)
		}
		if operation.State == "failed" {
			return platform.ErrRejected
		}
		if operation.State != "running" || operation.Attempts != attempt {
			return platform.ErrUnavailable
		}

		if !endpoint.FanoutTenants {
			env := Env{Tx: tx, Caller: caller, Clock: runtime.Deps.Clock, Flags: runtime.flags(business, tenant, endpoint.Flags)}
			result, failure = endpoint.runProcess(business, env, input)
			tx.publishMutex.Lock()
			if tx.firstStageError != nil {
				failure = tx.firstStageError
			}
			tx.publishMutex.Unlock()
			if failure != nil {
				return failure
			}
		}
		operation.Result = result
		operation.State, operation.FailureCode = "succeeded", ""
		operation.FinishedAt = trackedNow(runtime)
		if saveError := operations.Save(business, tx, operation); saveError != nil {
			return saveError
		}
		return jobs.Complete(business, tx, job)
	})
	if err == nil || failure == nil {
		return err
	}

	return recordFailure(err)
}

func (endpoint Endpoint[I, R, O]) runFanout(ctx context.Context, runtime *Runtime, job platform.JobRef, attempt int, caller platform.Identity, input I) (json.RawMessage, error) {
	tenants, err := scheduledTenants(ctx, runtime.Deps, "tenant")
	if err != nil {
		return nil, err
	}
	results := make(map[string]json.RawMessage, len(tenants))
	key := endpoint.Name + "/" + OperationID(ctx)
	for _, tenant := range tenants {
		caller.Tenant = tenant
		var result json.RawMessage
		err = runtime.transaction(ctx, tenant, func(tx *traced) error {
			if fenceErr := runtime.Deps.Jobs.FenceAttempt(ctx, tx, job, attempt); fenceErr != nil {
				return fenceErr
			}
			// A later job attempt must not repeat a committed city write.
			if _, lookupErr := tx.raw.Get(documents.Fanout, key, &result); !errors.Is(lookupErr, platform.ErrNotFound) {
				return lookupErr
			}
			env := Env{Tx: tx, Caller: caller, Clock: runtime.Deps.Clock, Flags: runtime.flags(ctx, tenant, endpoint.Flags)}
			var workErr error
			result, workErr = endpoint.runProcess(ctx, env, input)
			if workErr != nil {
				return workErr
			}
			_, workErr = tx.raw.Put(documents.Fanout, key, result, platform.Absent)
			return workErr
		})
		if err != nil {
			return nil, err
		}
		results[tenant] = result
	}
	if endpoint.ProcessResult == nil {
		return nil, nil
	}
	return json.Marshal(results)
}

func (endpoint Endpoint[I, R, O]) decodeTracked(ctx context.Context, storage platform.Files, operation platform.Operation, caller *platform.Identity, input *I) error {
	var stored trackedInput
	if json.Unmarshal(operation.Input, &stored) != nil || stored.Version != 1 || stored.Fanout != endpoint.FanoutTenants || json.Unmarshal(stored.Input, input) != nil {
		return ErrMalformed
	}
	kind, principal, ok := strings.Cut(operation.Principal, ":")
	switch {
	case ok && kind == "user" && principal != "":
		caller.UserID = principal
	case ok && kind == "partner" && principal != "":
		caller.Partner = principal
	default:
		return ErrMalformed
	}
	if stored.Upload != nil || endpoint.Request.Format == "multipart" {
		return endpoint.parseTrackedUpload(ctx, storage, operation.Tenant, stored, input)
	}
	return nil
}

func (endpoint Endpoint[I, R, O]) recordTrackedFailure(ctx context.Context, runtime *Runtime, tenant string, id string, attempt int, failure error) error {
	code := jobFailureCode(failure, endpoint.Transient)
	outcome := platform.ErrUnavailable
	operations := runtime.Deps.Operations
	if err := runtime.transaction(ctx, tenant, func(tx *traced) error {
		operation, err := operations.Lock(ctx, tx, endpoint.Name, id)
		if err != nil {
			return err
		}
		switch {
		case operation.State == "succeeded":
			outcome = nil
			return nil
		case operation.State == "failed":
			outcome = platform.ErrRejected
			return nil
		case operation.State != "running" || operation.Attempts != attempt:
			return nil
		}
		state, err := runtime.Deps.Jobs.State(ctx, tx, operation.Job)
		if err != nil {
			return err
		}
		if state.State != "running" || state.Attempts != attempt {
			return nil
		}
		if err := runtime.Deps.Jobs.FenceAttempt(ctx, tx, operation.Job, attempt); err != nil {
			return err
		}
		operation.FailureCode = code
		if code != "retryable" {
			operation.State = "failed"
			operation.FinishedAt = trackedNow(runtime)
			outcome = platform.ErrRejected
		} else if attempt < state.MaxAttempts {
			operation.State = "queued"
		}
		return operations.Save(ctx, tx, operation)
	}); err != nil {
		return platform.ErrUnavailable
	}
	return outcome
}

func jobFailureCode(failure error, transient Transient) string {
	if transient == nil {
		transient = DefaultTransient
	}
	switch {
	case DefaultPoison(failure):
		return "refused"
	case errors.Is(failure, context.Canceled), errors.Is(failure, context.DeadlineExceeded), errors.Is(failure, platform.ErrRetryTransaction), transient(failure):
		return "retryable"
	default:
		return "failed"
	}
}

func trackedNow(runtime *Runtime) time.Time {
	if runtime.Deps.Clock != nil {
		return runtime.Deps.Clock.Now().UTC()
	}
	return time.Now().UTC()
}
