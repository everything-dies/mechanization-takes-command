package factory

import (
	"context"
	"encoding/json"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func (endpoint FlowEndpoint[I, S, R]) runDispatch(ctx context.Context, runtime *Runtime,
	job platform.JobRef, tenant, id string, attempt int) error {
	scope := featureScope{name: endpoint.Name, shared: endpoint.Shared, readOnly: true}
	read := scope.context(ctx)
	var run platform.FlowRun
	var decision AccessDecision
	err := runtime.transaction(read, tenant, func(tx *traced) error {
		var err error
		run, err = runtime.Deps.Flows.Lookup(read, tx, endpoint.Name, id)
		if err != nil {
			return err
		}
		_, err = endpoint.dispatchAttempt(read, runtime, tx, run, job, attempt)
		if err != nil || endpoint.Revalidate == nil || run.State != flowPending || !trackedNow(runtime).Before(run.ExpiresAt) {
			return err
		}
		var state S
		if err = json.Unmarshal(run.StateData, &state); err != nil {
			return err
		}
		decision, err = endpoint.Revalidate(read, ReadEnv{Tx: tx}, state)
		return err
	})
	if err != nil {
		return err
	}

	scope.readOnly = false
	ctx = runtime.metricContext(platform.WithTrace(ctx, run.TraceID), scope)
	var dispatched *S
	var failure error
	if endpoint.Revalidate != nil && run.State == flowPending && trackedNow(runtime).Before(run.ExpiresAt) && !decision.Allowed {
		req := AccessRequest{Action: "dispatch", Target: id, At: trackedNow(runtime)}
		if auditErr := runtime.recordAccessAudit(ctx, platform.Identity{Tenant: run.Tenant, UserID: "system"}, endpoint.Name, req, decision, endpoint.AccessAuditMandatory); auditErr != nil {
			return auditErr
		}
		failure = Forbidden("access denied")
	}
	if failure == nil && run.State == flowPending && trackedNow(runtime).Before(run.ExpiresAt) {
		var state S
		if json.Unmarshal(run.StateData, &state) == nil {
			failure = endpoint.Dispatch(ctx, id+"/dispatch", &state)
			dispatched = &state
		}
	}

	// An attempt can time out after the outside service accepts the request.
	persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), endpoint.Timeout)
	defer cancel()
	scope.isolation = platform.RepeatableRead
	persist = scope.context(persist)
	if failure != nil {
		return endpoint.recordDispatchFailure(persist, runtime, job, tenant, id, attempt, failure)
	}
	return endpoint.finishDispatch(persist, runtime, job, tenant, id, attempt, dispatched)
}

func (endpoint FlowEndpoint[I, S, R]) dispatchAttempt(ctx context.Context, runtime *Runtime, tx *traced,
	run platform.FlowRun, job platform.JobRef, attempt int) (platform.JobState, error) {
	if run.Job != job || run.Region != runtime.Deps.Region {
		return platform.JobState{}, platform.ErrConflict
	}
	state, err := runtime.Deps.Jobs.State(ctx, tx, job)
	if err != nil {
		return state, err
	}
	if state.State != "running" || state.Attempts != attempt {
		return state, platform.ErrConflict
	}
	if run.StateVersion > endpoint.StateVersion {
		return state, platform.ErrDeferJob
	}
	return state, nil
}

func (endpoint FlowEndpoint[I, S, R]) finishDispatch(ctx context.Context, runtime *Runtime,
	job platform.JobRef, tenant, id string, attempt int, dispatched *S) error {
	var outcome flowOutcome
	err := runtime.transaction(ctx, tenant, func(tx *traced) error {
		run, err := runtime.Deps.Flows.Lock(ctx, tx, endpoint.Name, id)
		if err != nil {
			return err
		}
		if _, err = endpoint.dispatchAttempt(ctx, runtime, tx, run, job, attempt); err != nil {
			return err
		}
		outcome, err = endpoint.fireFlow(ctx, runtime, tx, run, platform.Identity{Tenant: run.Tenant}, flowDispatch,
			func(_ *traced, run *platform.FlowRun, _ S) (err error) {
				if dispatched == nil {
					return platform.ErrConflict // no outside call was made, so the run cannot be running
				}
				run.StateData, err = json.Marshal(dispatched)
				return err
			})
		if err != nil {
			return err
		}
		return runtime.Deps.Jobs.Complete(ctx, tx, job)
	})
	if err == nil {
		outcome.count(ctx, runtime, endpoint.Name)
	}
	return err
}

func (endpoint FlowEndpoint[I, S, R]) recordDispatchFailure(ctx context.Context, runtime *Runtime,
	job platform.JobRef, tenant, id string, attempt int, failure error) error {
	code := jobFailureCode(failure, endpoint.Transient)
	retryable := code == "retryable"
	if retryable {
		code = "failed"
	}
	var outcome flowOutcome
	err := runtime.transaction(ctx, tenant, func(tx *traced) error {
		run, err := runtime.Deps.Flows.Lock(ctx, tx, endpoint.Name, id)
		if err != nil {
			return err
		}
		state, err := endpoint.dispatchAttempt(ctx, runtime, tx, run, job, attempt)
		if err != nil || retryable && attempt < state.MaxAttempts {
			return err
		}
		if err = runtime.Deps.Jobs.FenceAttempt(ctx, tx, job, attempt); err != nil {
			return err
		}
		outcome, err = endpoint.fireFlow(ctx, runtime, tx, run, platform.Identity{Tenant: run.Tenant}, flowDispatchFailed,
			func(_ *traced, run *platform.FlowRun, _ S) error {
				run.FailureCode = code
				return nil
			})
		return err
	})
	if err == nil {
		outcome.count(ctx, runtime, endpoint.Name)
	}
	if err != nil || retryable {
		return platform.ErrUnavailable
	}
	return platform.ErrRejected
}
