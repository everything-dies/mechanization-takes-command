package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/qmuntal/stateless"
	"go.opentelemetry.io/otel/attribute"
)

const (
	flowPending   = "pending"
	flowRunning   = "running"
	flowReady     = "ready"
	flowCompleted = "completed"
	flowApplied   = "applied"
	flowDiscarded = "discarded"
	flowFailed    = "failed"
	flowTimedOut  = "timed_out"
)

const (
	flowDispatch          = "dispatched"
	flowDispatchFailed    = "dispatch_failed"
	flowComplete          = "completed"
	flowCompleteForReview = "completed_for_review"
	flowOutsideFailure    = "outside_failure"
	flowExpire            = "expired"
	flowApply             = "applied"
	flowDiscard           = "discarded"
)

// ErrNewerStateVersion means the stored flow state requires a newer build.
var ErrNewerStateVersion = errors.New("flow state requires a newer build")

const invalidFlowState = "invalid_state_data"

var errFlowStateDecode = errors.New(invalidFlowState)

var terminalFlowStates = [...]string{flowCompleted, flowApplied, flowDiscarded, flowFailed, flowTimedOut}

type flowDecodeFailure struct{}

func flowMachine(read func(context.Context) (stateless.State, error), write func(context.Context, stateless.State) error) *stateless.StateMachine {
	machine := stateless.NewStateMachineWithExternalStorage(read, write, stateless.FiringImmediate)
	machine.OnUnhandledTrigger(func(context.Context, stateless.State, stateless.Trigger, []string) error {
		return platform.ErrConflict
	})
	for _, state := range []string{flowPending, flowRunning} {
		machine.Configure(state).
			Permit(flowComplete, flowCompleted).
			Permit(flowCompleteForReview, flowReady).
			Permit(flowOutsideFailure, flowFailed).
			Permit(flowExpire, flowTimedOut)
	}
	machine.Configure(flowPending).Permit(flowDispatch, flowRunning).Permit(flowDispatchFailed, flowFailed)
	machine.Configure(flowRunning).Ignore(flowDispatch).Ignore(flowDispatchFailed)
	decodeFailed := func(_ context.Context, args ...any) bool {
		return len(args) == 1 && args[0] == (flowDecodeFailure{})
	}
	machine.Configure(flowReady).
		Permit(flowApply, flowApplied).
		Permit(flowDiscard, flowDiscarded).
		Permit(flowExpire, flowTimedOut).
		Permit(flowOutsideFailure, flowFailed, decodeFailed).
		Ignore(flowOutsideFailure, func(ctx context.Context, args ...any) bool { return !decodeFailed(ctx, args...) }).
		Ignore(flowDispatch).Ignore(flowDispatchFailed).Ignore(flowComplete).Ignore(flowCompleteForReview)
	for _, state := range terminalFlowStates {
		machine.Configure(state).Ignore(flowDispatch).Ignore(flowDispatchFailed).
			Ignore(flowComplete).Ignore(flowCompleteForReview).Ignore(flowOutsideFailure)
	}
	return machine
}

// flowOutcome tells which transition a trigger caused, and when it was an expiry or an unreadable state instead.
type flowOutcome struct {
	from, to              string
	expired, decodeFailed bool
}

func (outcome flowOutcome) count(ctx context.Context, runtime *Runtime, feature string) {
	if outcome.to == "" {
		return
	}
	attributes := []attribute.KeyValue{attribute.String("from", outcome.from), attribute.String("to", outcome.to)}
	if outcome.decodeFailed {
		attributes = append(attributes, attribute.String("reason", invalidFlowState))
	}
	runtime.Count((featureScope{name: feature}).context(ctx), "flow_transitions_total", attributes...)
}

func checkFlowVersion(run platform.FlowRun, buildVersion int) error {
	if run.StateVersion > buildVersion {
		return ErrNewerStateVersion
	}
	return nil
}

func flowExpired(run platform.FlowRun, now time.Time) bool { return !now.Before(run.ExpiresAt) }

// transitionFlow applies the request of a caller to one run. After the run is locked, needed can answer that it needs no change.
func (endpoint FlowEndpoint[I, S, R]) transitionFlow(ctx context.Context, runtime *Runtime, caller platform.Identity, id,
	trigger string, needed func(platform.FlowRun) (bool, error),
	mutate func(*traced, *platform.FlowRun, S) error) (platform.FlowRun, error) {
	run, outcome, err := endpoint.commitFlow(ctx, runtime, caller, id, trigger, needed, mutate)
	switch {
	case err != nil:
		return platform.FlowRun{}, err
	case outcome.expired:
		return platform.FlowRun{}, Conflict("the flow expired")
	case outcome.decodeFailed:
		return platform.FlowRun{}, Conflict("the saved state of the flow cannot be read")
	}
	return run, nil
}

// commitFlow applies a trigger to one run. The outcome tells when it saved an expiry or an unreadable state instead.
func (endpoint FlowEndpoint[I, S, R]) commitFlow(ctx context.Context, runtime *Runtime, caller platform.Identity, id,
	trigger string, needed func(platform.FlowRun) (bool, error),
	mutate func(*traced, *platform.FlowRun, S) error) (platform.FlowRun, flowOutcome, error) {
	flows := runtime.Deps.Flows
	var run platform.FlowRun
	var outcome flowOutcome
	if flows == nil {
		return run, outcome, platform.ErrUnavailable
	}
	err := runtime.transaction(ctx, caller.Tenant, func(tx *traced) error {
		var err error
		run, err = flows.Lock(ctx, tx, endpoint.Name, id)
		if err != nil {
			return err
		}
		if endpoint.Mode == "callback" && (trigger == flowComplete || trigger == flowCompleteForReview) {
			if err = endpoint.checkCallbackPartner(run, caller.Partner); err != nil {
				return err
			}
		}
		if versionError := checkFlowVersion(run, endpoint.StateVersion); versionError != nil {
			return versionError
		}
		if needed != nil {
			if change, neededError := needed(run); neededError != nil || !change {
				return neededError
			}
		}
		outcome, err = endpoint.fireFlow(ctx, runtime, tx, run, caller, trigger, mutate)
		if err == nil && !outcome.expired && !outcome.decodeFailed {
			// Use the stored timestamp precision in the first answer as well as in repeats.
			run, err = flows.Lookup(ctx, tx, endpoint.Name, id)
		}
		return err
	})
	if err != nil {
		return platform.FlowRun{}, flowOutcome{}, err
	}
	outcome.count(ctx, runtime, endpoint.Name)
	return run, outcome, nil
}

// fireFlow applies one trigger to a run that the transaction has locked. No other function writes the state of a run.
func (endpoint FlowEndpoint[I, S, R]) fireFlow(ctx context.Context, runtime *Runtime, tx *traced, run platform.FlowRun,
	caller platform.Identity, trigger string, mutate func(*traced, *platform.FlowRun, S) error) (flowOutcome, error) {
	var outcome flowOutcome
	if err := checkFlowVersion(run, endpoint.StateVersion); err != nil {
		return outcome, err
	}
	flows, now, event := runtime.Deps.Flows, trackedNow(runtime), trigger
	if flowExpired(run, now) {
		switch trigger {
		case flowDispatch, flowDispatchFailed:
			if run.State == flowPending {
				event = flowExpire
			}
		case flowApply, flowDiscard:
			if run.State == flowReady {
				event, outcome.expired = flowExpire, true
			}
		case flowComplete, flowCompleteForReview, flowOutsideFailure:
			if run.State == flowPending || run.State == flowRunning || run.State == flowReady {
				event, outcome.expired = flowExpire, true
			}
		}
	} else if trigger == flowExpire {
		return outcome, platform.ErrConflict
	}
	machine := flowMachine(func(context.Context) (stateless.State, error) { return run.State, nil },
		func(ctx context.Context, destination stateless.State) error {
			var state S
			if !outcome.decodeFailed && (event != flowExpire || endpoint.OnTerminal != nil) {
				if err := json.Unmarshal(run.StateData, &state); err != nil {
					if event != flowExpire {
						return errFlowStateDecode
					}
					// Expiry still wins when the stored state cannot be decoded.
					var zero S
					state = zero
				}
			}
			next := destination.(string)
			if slices.Contains(terminalFlowStates[:], next) {
				if _, err := flows.RemoveGuard(ctx, tx, run.ID); err != nil {
					return err
				}
				run.FinishedAt = now
			}
			switch {
			case outcome.decodeFailed:
				run.FailureCode = invalidFlowState
			case event != flowExpire && mutate != nil:
				saved := bytes.Clone(run.StateData)
				if err := mutate(tx, &run, state); err != nil {
					return err
				}
				if next == flowReady || next == flowCompleted || !bytes.Equal(saved, run.StateData) {
					run.StateVersion = endpoint.StateVersion
				}
			}
			switch next {
			case flowRunning:
				run.StartedAt = now
			case flowReady:
				run.ExpiresAt = now.Add(endpoint.ReviewMaxAge)
			}
			from := run.State
			run.State = next
			if err := flows.Save(ctx, tx, run); err != nil {
				return err
			}
			if endpoint.OnTerminal != nil && (next == flowFailed || next == flowTimedOut) {
				// Sweeps and relays run under their own feature scope.
				feature, shared := tx.feature, tx.shared
				tx.feature, tx.shared = endpoint.Name, endpoint.Shared
				defer func() { tx.feature, tx.shared = feature, shared }()
				env := Env{Tx: tx, Caller: caller, Clock: runtime.Deps.Clock, Flags: runtime.flags(ctx, run.Tenant, endpoint.Flags)}
				if err := endpoint.OnTerminal(ctx, env, run.Summary(), state); err != nil {
					return err
				}
			}
			outcome.from, outcome.to = from, next
			return endpoint.auditTransition(tx, caller, run, state)
		})
	if err := machine.FireCtx(ctx, event); !errors.Is(err, errFlowStateDecode) {
		return outcome, err
	}
	outcome.decodeFailed = true
	err := machine.FireCtx(ctx, flowOutsideFailure, flowDecodeFailure{})
	return outcome, err
}

func (endpoint FlowEndpoint[I, S, R]) auditTransition(tx *traced, caller platform.Identity, run platform.FlowRun, state S) error {
	if endpoint.AuditSettings.Action == "" || run.State == flowRunning {
		return nil
	}
	change := Change{Subject: run.ID}
	switch run.State {
	case flowFailed, flowTimedOut:
		if run.FailureCode != "" {
			change.Detail = map[string]any{"code": run.FailureCode}
		}
	default:
		var result R
		if err := json.Unmarshal(run.Result, &result); err != nil {
			return err
		}
		change = endpoint.Audit(state, result)
	}
	return endpoint.AuditSettings.recordFlow(tx, caller, endpoint.Name, run.State, change)
}
