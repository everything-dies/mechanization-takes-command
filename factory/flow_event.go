package factory

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// DecodeFlowEvent decodes a completion message and binds it to Correlate and Complete.
func DecodeFlowEvent[S, E, R any](correlate func(E) string, complete func(context.Context, Env, S, E) (R, error)) func(platform.Message) (string, func(context.Context, Env, S) (R, error), error) {
	return func(message platform.Message) (string, func(context.Context, Env, S) (R, error), error) {
		event, err := decodeEvent[E](message.Body)
		if err != nil {
			return "", nil, err
		}
		id := correlate(event)
		if strings.TrimSpace(id) == "" {
			return "", nil, ErrMalformed
		}
		return id, func(ctx context.Context, env Env, state S) (R, error) {
			return complete(ctx, env, state, event)
		}, nil
	}
}

func (endpoint FlowEndpoint[I, S, R]) eventConsumer(runtime *Runtime) Consumer {
	return Consumer{
		name: endpoint.Name, Topic: endpoint.Topic, Attempts: endpoint.Attempts, Shared: endpoint.Shared, Poison: DefaultPoison,
		prepareFlow: func(consumer *Consumer) {
			// Each delivery has its own decoder result, shared by tenant lookup and completion.
			var id string
			var complete func(context.Context, Env, S) (R, error)
			consumer.Tenant = func(ctx context.Context, message platform.Message) (string, error) {
				var err error
				id, complete, err = endpoint.Event(message)
				if err != nil {
					return "", err
				}
				city, err := runtime.findFlowTenant(ctx, endpoint.Name, id)
				if err == nil && message.Tenant != "" && message.Tenant != city {
					return "", platform.FieldError{Field: "tenant", Message: "does not match the flow city"}
				}
				return city, err
			}
			consumer.completeFlow = func(ctx context.Context, city string) error {
				return endpoint.completeEvent(ctx, runtime, city, id, complete)
			}
		},
	}
}

func (endpoint FlowEndpoint[I, S, R]) completeEvent(ctx context.Context, runtime *Runtime, city, id string,
	complete func(context.Context, Env, S) (R, error)) error {
	trigger := flowComplete
	if endpoint.ReviewMaxAge > 0 {
		trigger = flowCompleteForReview
	}
	flags := runtime.flags(ctx, city, endpoint.Flags)
	_, _, err := commitFlow(ctx, runtime, city, endpoint.Name, id, endpoint.StateVersion, endpoint.ReviewMaxAge, trigger,
		func(run platform.FlowRun) (bool, error) {
			if run.State != flowPending && run.State != flowRunning {
				return false, errHandled
			}
			return true, nil
		},
		func(tx *traced, run *platform.FlowRun, state S) error {
			env := Env{Tx: tx, Caller: platform.Identity{Tenant: city}, Services: Services{Clock: runtime.Deps.Clock}, Flags: flags}
			result, err := complete(ctx, env, state)
			if err != nil {
				return err
			}
			run.Result, err = json.Marshal(result)
			return err
		})
	return err
}

type flowRelay struct {
	feature string
	finish  func(context.Context, *Runtime, *traced, string, string) (flowOutcome, error)
}

func (endpoint FlowEndpoint[I, S, R]) finishDelivery(ctx context.Context, runtime *Runtime, tx *traced, id, code string) (flowOutcome, error) {
	flows := runtime.Deps.Flows
	if flows == nil {
		return flowOutcome{}, nil
	}
	run, err := flows.LockByDelivery(ctx, tx, endpoint.Name, id)
	if errors.Is(err, platform.ErrNotFound) || err == nil && run.StateVersion > endpoint.StateVersion {
		return flowOutcome{}, nil
	}
	if err != nil {
		return flowOutcome{}, err
	}
	trigger, mutate := deliveryFlowChange[S](code != "", code)
	return fireFlow(ctx, runtime, tx, run, endpoint.StateVersion, endpoint.ReviewMaxAge, trigger, mutate)
}

func deliveryFlowChange[S any](failed bool, code string) (string, func(*traced, *platform.FlowRun, S) error) {
	if !failed {
		return flowDispatch, nil
	}
	return flowDispatchFailed, func(_ *traced, run *platform.FlowRun, _ S) error {
		run.FailureCode = code
		return nil
	}
}
