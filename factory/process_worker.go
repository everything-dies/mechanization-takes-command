package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type operationIDKey struct{}

// OperationID returns the stable identity for both Prepare and Process of a tracked attempt.
func OperationID(ctx context.Context) string {
	id, _ := ctx.Value(operationIDKey{}).(string)
	return id
}

func (endpoint Endpoint[I, R, O]) registerTracked(runtime *Runtime, services Services) error {
	jobs, ok := runtime.Deps.Jobs.(platform.TrackedJobs)
	if !ok || runtime.Deps.Operations == nil || runtime.Deps.Store == nil {
		return fmt.Errorf("%s: tracked process requires a store, operations and a tracked job adapter", endpoint.Name)
	}
	return jobs.RegisterTracked(endpoint.Name, endpoint.Capacity.Workers, endpoint.Tracked.Timeout,
		func(ctx context.Context, job platform.JobRef, tenant string, id string, attempt int) error {
			return endpoint.runTracked(ctx, runtime, services, job, tenant, id, attempt)
		}, func(ctx context.Context) error {
			cutoff := trackedNow(runtime).Add(-endpoint.Tracked.Retain)
			return runtime.Deps.Operations.PruneExpired(ctx, runtime.Deps.Store, runtime.Deps.Region, endpoint.Name, cutoff)
		})
}

func (endpoint Endpoint[I, R, O]) runTracked(ctx context.Context, runtime *Runtime, services Services,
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
	business := scope.context(platform.WithTrace(ctx, accepted.TraceID))
	business = context.WithValue(business, operationIDKey{}, id)
	recordFailure := func(failure error) error {
		// The attempt context may already be cancelled.
		persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), endpoint.Tracked.Timeout)
		defer cancel()
		return endpoint.recordTrackedFailure(persist, runtime, tenant, id, attempt, failure)
	}
	var input I
	caller := platform.Identity{Tenant: tenant}
	if accepted.State != "succeeded" {
		if decodeErr := decodeTracked(accepted, &caller, &input); decodeErr != nil {
			return recordFailure(decodeErr)
		}
		if endpoint.Prepare != nil {
			endpoint.Process, err = endpoint.Prepare(business, services, input)
			if err != nil {
				return recordFailure(err)
			}
		}
	}
	var failure error
	err = runtime.transaction(business, tenant, func(tx *traced) error {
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

		env := Env{Tx: tx, Caller: caller, Clock: runtime.Deps.Clock, Flags: runtime.flags(business, tenant, endpoint.Flags)}
		failure = endpoint.runProcess(business, env, input)
		tx.publishMutex.Lock()
		if tx.firstStageError != nil {
			failure = tx.firstStageError
		}
		tx.publishMutex.Unlock()
		if failure != nil {
			return failure
		}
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

func decodeTracked[I any](operation platform.Operation, caller *platform.Identity, input *I) error {
	var stored trackedInput
	if json.Unmarshal(operation.Input, &stored) != nil || stored.Version != 1 || json.Unmarshal(stored.Input, input) != nil {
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
