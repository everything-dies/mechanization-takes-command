package factory

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// resolveSchedules shortens this limit for a flow with a shorter interval.
const flowScheduleDeadline = time.Minute

func (endpoint FlowEndpoint[I, S, R]) registerSchedules(runtime *Runtime, service *Service) error {
	task := ScheduleTask{
		Name: endpoint.Name + ".sweep", Interval: endpoint.Name + ".sweep", Trigger: "interval", Scope: "tenant", Task: "sweep",
		Deadline: flowScheduleDeadline, MaxHold: 2 * flowScheduleDeadline, flow: endpoint.Name,
	}
	task.sweep = func(ctx, parent context.Context, _ Env, tick Tick, lease platform.Lease) (bool, error) {
		return endpoint.sweepRuns(ctx, parent, runtime, tick, lease)
	}
	if err := RegisterSchedule(runtime, service, task); err != nil || endpoint.Mode != "poll" {
		return err
	}
	task.Name, task.Interval, task.Task, task.sweep = endpoint.Name+".poll", endpoint.Name+".poll", "poll", nil

	task.poll = func(ctx, parent context.Context, _ Env, tick Tick, lease platform.Lease) (bool, error) {
		return endpoint.scanRuns(ctx, parent, runtime, tick, lease, flowRunning, false,
			func(ctx, fenced context.Context, run platform.FlowRun, _ bool) (bool, error) {
				return endpoint.pollRun(ctx, fenced, runtime, run)
			})
	}
	return RegisterSchedule(runtime, service, task)
}

func (endpoint FlowEndpoint[I, S, R]) sweepRuns(ctx, parent context.Context, runtime *Runtime, tick Tick, lease platform.Lease) (bool, error) {
	worked, err := endpoint.scanRuns(ctx, parent, runtime, tick, lease, flowPending, true,
		func(_, fenced context.Context, run platform.FlowRun, expired bool) (bool, error) {
			if expired {
				return endpoint.changeFlow(fenced, runtime, run, flowExpire, nil, nil)
			}
			return endpoint.failLostDispatch(fenced, runtime, run)
		})
	if ctx.Err() != nil || errors.Is(err, platform.ErrLeaseLost) {
		return worked, errors.Join(err, ctx.Err())
	}
	fenced := context.WithValue(ctx, scheduleLeaseKey{}, lease)
	return worked, errors.Join(err, runtime.transaction(fenced, tick.Tenant, func(tx *traced) error {
		return runtime.Deps.Flows.PruneEnded(fenced, tx, endpoint.Name, trackedNow(runtime).Add(-endpoint.Retain), endpoint.StateVersion)
	}))
}

type flowCursor struct {
	State     string
	ExpiresAt time.Time
	ID        string
	Expired   bool
}

// scanRuns gives item each open run of one state. With expiredFirst, the expired runs of each open state come before them.
func (endpoint FlowEndpoint[I, S, R]) scanRuns(ctx, parent context.Context, runtime *Runtime, tick Tick, lease platform.Lease, state string,
	expiredFirst bool, item func(ctx, fenced context.Context, run platform.FlowRun, expired bool) (bool, error)) (bool, error) {
	const size = platform.MaxSweepPageSize
	flows, cutoff := runtime.Deps.Flows, trackedNow(runtime)
	read := (featureScope{name: endpoint.Name, readOnly: true}).context(ctx)
	var page map[string]platform.FlowRun
	var expired bool
	return runtime.sweep(ctx, parent, lease, cutoff.Add(flowScheduleDeadline), func(after *string) ([]string, bool, error) {
		expired = expiredFirst
		var previous *platform.FlowRun
		if after != nil {
			var cursor flowCursor
			if err := json.Unmarshal([]byte(*after), &cursor); err != nil {
				return nil, false, err
			}
			previous, expired = &platform.FlowRun{State: cursor.State, ExpiresAt: cursor.ExpiresAt, ID: cursor.ID}, cursor.Expired
		}
		var runs []platform.FlowRun
		err := runtime.transaction(read, tick.Tenant, func(tx *traced) (err error) {
			if expired {
				runs, err = flows.ListExpired(read, tx, endpoint.Name, cutoff, endpoint.StateVersion, size, previous)
				if err != nil || len(runs) != 0 {
					return err
				}
				expired, previous = false, nil
			}
			if previous == nil {
				previous = &platform.FlowRun{State: state} // the position before the first run of this state
			}
			runs, err = flows.ListOpen(read, tx, endpoint.Name, endpoint.StateVersion, size, previous)
			if end := slices.IndexFunc(runs, func(run platform.FlowRun) bool { return run.State != state }); end >= 0 {
				runs = runs[:end]
			}
			return err
		})
		if err != nil {
			return nil, false, err
		}
		keys := make([]string, len(runs))
		page = make(map[string]platform.FlowRun, len(runs))
		for index, run := range runs {
			key, err := json.Marshal(flowCursor{State: run.State, ExpiresAt: run.ExpiresAt, ID: run.ID, Expired: expired})
			if err != nil {
				return nil, false, err
			}
			keys[index] = string(key)
			page[keys[index]] = run
		}
		return keys, expired || len(runs) == size, nil
	}, func(key string) (bool, error) {
		run := page[key]
		own := platform.WithTrace(ctx, run.TraceID)
		return item(own, context.WithValue(own, scheduleLeaseKey{}, lease), run, expired)
	})
}

// changeFlow applies a trigger to a run that a scan found. A run that ended, changed or got a newer state since then needs no work.
func (endpoint FlowEndpoint[I, S, R]) changeFlow(ctx context.Context, runtime *Runtime, found platform.FlowRun, trigger string,
	check func(*traced, platform.FlowRun) (bool, error), mutate func(*traced, *platform.FlowRun, S) error) (bool, error) {
	scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
	scope.name = endpoint.Name
	ctx = scope.context(ctx)
	var outcome flowOutcome
	var worked bool
	err := runtime.transaction(ctx, found.Tenant, func(tx *traced) error {
		run, err := runtime.Deps.Flows.Lock(ctx, tx, endpoint.Name, found.ID)
		if errors.Is(err, platform.ErrNotFound) {
			return nil
		}
		if err != nil || run.StateVersion > endpoint.StateVersion {
			return err
		}
		if check != nil {
			if open, checkError := check(tx, run); checkError != nil || !open {
				return checkError
			}
		}
		if trigger == flowExpire && (slices.Contains(terminalFlowStates[:], run.State) || !flowExpired(run, trackedNow(runtime))) {
			return nil
		}
		outcome, err = endpoint.fireFlow(ctx, runtime, tx, run, platform.Identity{Tenant: run.Tenant}, trigger, mutate)
		worked = err == nil
		return err
	})
	if err != nil {
		return false, err
	}
	outcome.count(ctx, runtime, endpoint.Name)
	return worked, nil
}

var safeFlowFailure = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func (endpoint FlowEndpoint[I, S, R]) pollRun(ctx, fenced context.Context, runtime *Runtime, found platform.FlowRun) (bool, error) {
	// Without a final answer, only the expiry can end the run. The lock checks the time again after the call.
	trigger := flowExpire
	var answer PollOutcome[R]
	if trackedNow(runtime).Before(found.ExpiresAt) {
		var state S
		if json.Unmarshal(found.StateData, &state) != nil {
			trigger = flowOutsideFailure // the transition finds the unreadable state again and gives it its own code
		} else {
			var err error
			if answer, err = endpoint.Poll(ctx, state); err != nil {
				return false, err
			}
			switch answer.Status {
			case PollPending:
			case PollDone:
				trigger = flowComplete
				if endpoint.ReviewMaxAge > 0 {
					trigger = flowCompleteForReview
				}
			case PollFailed:
				trigger = flowOutsideFailure
			default:
				return false, errors.New("invalid flow poll status")
			}
		}
	}
	scope, _ := fenced.Value(featureScopeKey{}).(featureScope)
	scope.name = endpoint.Name
	fenced = scope.context(fenced)
	return endpoint.changeFlow(fenced, runtime, found, trigger, func(_ *traced, run platform.FlowRun) (bool, error) {
		return run.State == flowRunning && run.Version == found.Version, nil
	}, func(tx *traced, run *platform.FlowRun, state S) (err error) {
		if trigger == flowComplete || trigger == flowCompleteForReview {
			if endpoint.OnPollDone != nil {
				env := Env{Tx: tx, Caller: platform.Identity{Tenant: run.Tenant}, Clock: runtime.Deps.Clock, Flags: runtime.flags(fenced, run.Tenant, endpoint.Flags)}
				if err = endpoint.OnPollDone(fenced, env, state, answer.Result); err != nil {
					return err
				}
			}
			run.Result, err = json.Marshal(answer.Result)
			return err
		}
		run.FailureCode = "failed"
		if safeFlowFailure.MatchString(answer.Reason) {
			run.FailureCode = answer.Reason
		}
		return nil
	})
}

// failLostDispatch reconciles a pending run against its dispatch job or delivery.
func (endpoint FlowEndpoint[I, S, R]) failLostDispatch(fenced context.Context, runtime *Runtime, found platform.FlowRun) (bool, error) {
	if found.DeliveryID != "" {
		if runtime.Deps.Deliveries == nil {
			return false, platform.ErrUnavailable
		}
		// Status opens its own transaction before changeFlow locks the run.
		status, err := runtime.Deps.Deliveries.Status(fenced, found.Tenant, found.DeliveryID)
		if errors.Is(err, platform.ErrNotFound) {
			return false, nil
		}
		if err != nil || status.State != "failed" && status.State != "sent" {
			return false, err
		}
		trigger, mutate := deliveryFlowChange[S](status.State == "failed", status.ErrorCode)
		return endpoint.changeFlow(fenced, runtime, found, trigger,
			func(_ *traced, run platform.FlowRun) (bool, error) {
				return run.State == flowPending && run.DeliveryID == found.DeliveryID, nil
			}, mutate)
	}
	if found.Job.ID <= 0 {
		return false, nil
	}
	var code string
	return endpoint.changeFlow(fenced, runtime, found, flowDispatchFailed, func(tx *traced, run platform.FlowRun) (bool, error) {
		if run.State != flowPending {
			return false, nil
		}
		job, err := runtime.Deps.Jobs.State(fenced, tx, run.Job)
		switch {
		case errors.Is(err, platform.ErrNotFound):
			code = "failed"
		case err != nil:
			return false, err
		case job.State == "discarded" || job.State == "cancelled":
			code = job.State
		}
		return code != "", nil
	}, func(_ *traced, run *platform.FlowRun, _ S) error {
		run.FailureCode = code
		return nil
	})
}
