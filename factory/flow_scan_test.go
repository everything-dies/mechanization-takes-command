package factory

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func addFlowRuns(test *testing.T, runtime *Runtime, runs ...platform.FlowRun) {
	test.Helper()
	ctx := test.Context()
	if err := runtime.transaction(ctx, "lisbon", func(tx *traced) error {
		for _, run := range runs {
			run.Tenant, run.Feature, run.Region, run.RequestKey = "lisbon", flowTestFeature, "west", run.ID
			run.StateVersion, run.StateData = 1, []byte(`"day-rate"`)
			if err := runtime.Deps.Flows.Insert(ctx, tx, run); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
}

// scannedFlows shows each lock to a test before the scan gets the run.
type scannedFlows struct {
	platform.Flows
	lock func(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error)
}

func (flows scannedFlows) Lock(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
	return flows.lock(ctx, tx, feature, id)
}

func flowStates(test *testing.T, runtime *Runtime, ids ...string) string {
	test.Helper()
	states := make(map[string]string, len(ids))
	for _, id := range ids {
		states[id] = readFlow(test, runtime, platform.FlowRun{Tenant: "lisbon", Feature: flowTestFeature, ID: id}, false).State
	}
	return fmt.Sprint(states)
}

// Each open state has runs, so a scan that reads the state of its neighbors shows up here.
func TestFlowScansKeepToTheirState(test *testing.T) {
	runtime, pool, clock := flowScheduleRuntime(test)
	later := clock.Now().Add(time.Hour)
	addFlowRuns(test, runtime,
		platform.FlowRun{ID: "central", State: flowPending, ExpiresAt: later, Job: platform.JobRef{ID: 99, Queue: flowTestFeature}},
		platform.FlowRun{ID: "station", State: flowPending, ExpiresAt: later},
		platform.FlowRun{ID: "riverfront", State: flowReady, ExpiresAt: later, Job: platform.JobRef{ID: 98, Queue: flowTestFeature}},
		platform.FlowRun{ID: "airport", State: flowRunning, ExpiresAt: later, TraceID: "trace-airport", Job: platform.JobRef{ID: 97, Queue: flowTestFeature}},
		platform.FlowRun{ID: "harbor", State: flowRunning, ExpiresAt: clock.Now(), TraceID: "trace-harbor"},
		platform.FlowRun{ID: "market", State: flowReady, ExpiresAt: clock.Now()})
	endpoint := flowScheduleEndpoint()
	var traces []string
	endpoint.Poll = func(ctx context.Context, _ Services, _ string) (PollOutcome[int], error) {
		traces = append(traces, platform.TraceID(ctx))
		return PollOutcome[int]{Status: PollDone, Result: 410}, nil
	}
	ids := []string{"airport", "central", "harbor", "market", "riverfront", "station"}

	poll := flowTask(test, runtime, endpoint, "poll")
	newScheduleWorker(runtime, poll).invoke(test.Context(), flowLease(test, runtime, pool, poll))
	if got, want := flowStates(test, runtime, ids...), "map[airport:completed central:pending harbor:timed_out market:ready riverfront:ready station:pending]"; got != want {
		test.Errorf("runs after a poll = %s, want %s", got, want)
	}
	if got := fmt.Sprint(traces); got != "[trace-airport]" {
		test.Errorf("Poll ran with traces %s, want one call with the trace of the airport run", got)
	}

	var locked []string
	flows := runtime.Deps.Flows
	runtime.Deps.Flows = scannedFlows{Flows: flows, lock: func(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
		locked = append(locked, id)
		return flows.Lock(ctx, tx, feature, id)
	}}
	sweep := flowTask(test, runtime, endpoint, "sweep")
	newScheduleWorker(runtime, sweep).invoke(test.Context(), flowLease(test, runtime, pool, sweep))
	if got, want := flowStates(test, runtime, ids...), "map[airport:completed central:failed harbor:timed_out market:timed_out riverfront:ready station:pending]"; got != want {
		test.Errorf("runs after a sweep = %s, want %s", got, want)
	}
	if got := fmt.Sprint(locked); got != "[market central]" {
		test.Errorf("the sweep locked the runs %s, want only the expired run and the pending run with a job", got)
	}
}

func TestFlowSweepIgnoresARunThatChanged(test *testing.T) {
	for _, scenario := range []struct {
		name, found, state string
		version            int
	}{
		{"dispatched", flowPending, flowRunning, 1}, {"applied", flowReady, flowApplied, 1},
		{"saved by a newer build", flowReady, flowReady, 2}, {"removed", flowPending, "", 1},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			runtime, pool, clock := flowScheduleRuntime(test)
			run := platform.FlowRun{ID: "central", State: scenario.found, ExpiresAt: clock.Now().Add(time.Hour), Job: platform.JobRef{ID: 99, Queue: flowTestFeature}}
			if scenario.found == flowReady {
				run.ExpiresAt = clock.Now()
			}
			addFlowRuns(test, runtime, run)
			flows, locks := runtime.Deps.Flows, 0
			runtime.Deps.Flows = scannedFlows{Flows: flows, lock: func(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
				locks++
				if scenario.state == "" {
					return platform.FlowRun{}, platform.ErrNotFound
				}
				current, err := flows.Lock(ctx, tx, feature, id)
				if err != nil {
					return current, err
				}
				current.State, current.StateVersion = scenario.state, scenario.version
				if err := flows.Save(ctx, tx, current); err != nil {
					return current, err
				}
				return flows.Lock(ctx, tx, feature, id)
			}}
			task := flowTask(test, runtime, flowScheduleEndpoint(), "sweep")
			ctx := test.Context()
			if worked, err := task.sweep(ctx, ctx, Env{}, Tick{Tenant: "lisbon"}, flowLease(test, runtime, pool, task)); worked || err != nil || locks != 1 {
				test.Errorf("sweep of a run that changed = worked %t, %v after %d locks, want no work after one lock", worked, err, locks)
			}
			if want := scenario.state; want != "" {
				if got := flowStates(test, runtime, "central"); got != "map[central:"+want+"]" {
					test.Errorf("run after the sweep = %s, want %s", got, want)
				}
			}
		})
	}
}

func TestFlowPollIgnoresARunThatChanged(test *testing.T) {
	for _, scenario := range []struct{ name, state string }{{"completed", flowCompleted}, {"saved again", flowRunning}} {
		test.Run(scenario.name, func(test *testing.T) {
			runtime, pool, clock := flowScheduleRuntime(test)
			run := seedFlow(test, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), false)
			ctx := test.Context()
			endpoint := flowScheduleEndpoint()
			endpoint.Poll = func(context.Context, Services, string) (PollOutcome[int], error) {
				return PollOutcome[int]{Status: PollFailed, Reason: "tariff_review_failed"}, runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
					current, err := runtime.Deps.Flows.Lock(ctx, tx, run.Feature, run.ID)
					if err != nil {
						return err
					}
					current.State = scenario.state
					if scenario.state == flowCompleted {
						current.FinishedAt, current.Result = clock.Now(), []byte("410")
					}
					return runtime.Deps.Flows.Save(ctx, tx, current)
				})
			}
			task := flowTask(test, runtime, endpoint, "poll")
			tick := Tick{Tenant: run.Tenant}
			if worked, err := task.poll(ctx, ctx, Env{}, tick, flowLease(test, runtime, pool, task)); worked || err != nil {
				test.Errorf("poll of a run that changed = worked %t, %v, want no work", worked, err)
			}
			if got := readFlow(test, runtime, run, false); got.State != scenario.state || got.FailureCode != "" {
				test.Errorf("run = %+v, want the %s run of the other writer", got, scenario.state)
			}
		})
	}
}

func TestFlowPollRefusesAnUnknownStatus(test *testing.T) {
	runtime, pool, clock := flowScheduleRuntime(test)
	run := seedFlow(test, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), false)
	endpoint := flowScheduleEndpoint()
	endpoint.Poll = func(context.Context, Services, string) (PollOutcome[int], error) {
		return PollOutcome[int]{Result: 410}, nil
	}
	task := flowTask(test, runtime, endpoint, "poll")
	ctx := test.Context()
	if worked, err := task.poll(ctx, ctx, Env{}, Tick{Tenant: run.Tenant}, flowLease(test, runtime, pool, task)); worked || err == nil {
		test.Errorf("poll with an empty status = worked %t, %v, want an error", worked, err)
	}
	if got := readFlow(test, runtime, run, false); got.State != flowRunning {
		test.Errorf("run = %s, want running", got.State)
	}
}

func TestFlowSweepRemovesOldRuns(test *testing.T) {
	runtime, pool, clock := flowScheduleRuntime(test)
	endpoint := flowScheduleEndpoint()
	addFlowRuns(test, runtime,
		platform.FlowRun{ID: "central", State: flowCompleted, ExpiresAt: clock.Now(), FinishedAt: clock.Now().Add(-endpoint.Retain)},
		platform.FlowRun{ID: "station", State: flowFailed, ExpiresAt: clock.Now(), FinishedAt: clock.Now().Add(time.Second - endpoint.Retain)})
	task := flowTask(test, runtime, endpoint, "sweep")
	newScheduleWorker(runtime, task).invoke(test.Context(), flowLease(test, runtime, pool, task))
	var left string
	if err := pool.QueryRow(test.Context(), "SELECT string_agg(run_id, ',') FROM public.flow_run_tenants").Scan(&left); err != nil {
		test.Fatal(err)
	}
	if left != "station" {
		test.Errorf("runs after retention = %q, want only station", left)
	}
}
