package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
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

// flowOutcome reports what a committed trigger did instead of the requested transition.
type flowOutcome struct{ expired, decodeFailed bool }

func (outcome flowOutcome) count(ctx context.Context, runtime *Runtime, feature string) {
	if outcome.decodeFailed {
		runtime.Count((featureScope{name: feature}).context(ctx), "flow_transitions_total",
			attribute.String("transition", flowFailed), attribute.String("reason", invalidFlowState))
	}
}

func checkFlowVersion(run platform.FlowRun, buildVersion int) error {
	if run.StateVersion > buildVersion {
		return ErrNewerStateVersion
	}
	return nil
}

func flowExpired(run platform.FlowRun, now time.Time) bool { return !now.Before(run.ExpiresAt) }

// transitionFlow applies the request of a caller to one run. After the run is locked, needed can answer that it needs no change.
func transitionFlow[S any](ctx context.Context, runtime *Runtime, tenant, feature, id string, buildVersion int,
	reviewMaxAge time.Duration, trigger string, needed func(platform.FlowRun) (bool, error),
	mutate func(*traced, *platform.FlowRun, S) error) (platform.FlowRun, error) {
	run, outcome, err := commitFlow(ctx, runtime, tenant, feature, id, buildVersion, reviewMaxAge, trigger, needed, mutate)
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
func commitFlow[S any](ctx context.Context, runtime *Runtime, tenant, feature, id string, buildVersion int,
	reviewMaxAge time.Duration, trigger string, needed func(platform.FlowRun) (bool, error),
	mutate func(*traced, *platform.FlowRun, S) error) (platform.FlowRun, flowOutcome, error) {
	flows := runtime.Deps.Flows
	var run platform.FlowRun
	var outcome flowOutcome
	if flows == nil {
		return run, outcome, platform.ErrUnavailable
	}
	err := runtime.transaction(ctx, tenant, func(tx *traced) error {
		var err error
		run, err = flows.Lock(ctx, tx, feature, id)
		if err != nil {
			return err
		}
		if versionError := checkFlowVersion(run, buildVersion); versionError != nil {
			return versionError
		}
		if needed != nil {
			if change, neededError := needed(run); neededError != nil || !change {
				return neededError
			}
		}
		outcome, err = fireFlow(ctx, runtime, tx, run, buildVersion, reviewMaxAge, trigger, mutate)
		if err == nil && outcome == (flowOutcome{}) {
			// Use the stored timestamp precision in the first answer as well as in repeats.
			run, err = flows.Lookup(ctx, tx, feature, id)
		}
		return err
	})
	if err != nil {
		return platform.FlowRun{}, flowOutcome{}, err
	}
	outcome.count(ctx, runtime, feature)
	return run, outcome, nil
}

// fireFlow applies one trigger to a run that the transaction has locked. No other function writes the state of a run.
func fireFlow[S any](ctx context.Context, runtime *Runtime, tx *traced, run platform.FlowRun, buildVersion int,
	reviewMaxAge time.Duration, trigger string, mutate func(*traced, *platform.FlowRun, S) error) (flowOutcome, error) {
	var outcome flowOutcome
	if err := checkFlowVersion(run, buildVersion); err != nil {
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
			if event != flowExpire && !outcome.decodeFailed {
				if err := json.Unmarshal(run.StateData, &state); err != nil {
					return errFlowStateDecode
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
				if !bytes.Equal(saved, run.StateData) {
					run.StateVersion = buildVersion // an older build must not read state that this build wrote
				}
			}
			switch next {
			case flowRunning:
				run.StartedAt = now
			case flowReady:
				run.ExpiresAt = now.Add(reviewMaxAge)
			}
			run.State = next
			return flows.Save(ctx, tx, run)
		})
	if err := machine.FireCtx(ctx, event); !errors.Is(err, errFlowStateDecode) {
		return outcome, err
	}
	outcome.decodeFailed = true
	return outcome, machine.FireCtx(ctx, flowOutsideFailure, flowDecodeFailure{})
}
