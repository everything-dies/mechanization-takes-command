package factory

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/qmuntal/stateless"
	"go.opentelemetry.io/otel/attribute"
)

var flowTestTriggers = []string{"dispatched", "dispatch_failed", "completed", "completed_for_review", "outside_failure", "expired", "applied", "discarded"}

var flowTestTransitions = map[string][]string{
	"pending":   {"running", "failed", "completed", "ready", "failed", "timed_out", "conflict", "conflict"},
	"running":   {"ignore", "ignore", "completed", "ready", "failed", "timed_out", "conflict", "conflict"},
	"ready":     {"ignore", "ignore", "ignore", "ignore", "ignore or failed on decode error", "timed_out", "applied", "discarded"},
	"completed": {"ignore", "ignore", "ignore", "ignore", "ignore", "conflict", "conflict", "conflict"},
	"applied":   {"ignore", "ignore", "ignore", "ignore", "ignore", "conflict", "conflict", "conflict"},
	"discarded": {"ignore", "ignore", "ignore", "ignore", "ignore", "conflict", "conflict", "conflict"},
	"failed":    {"ignore", "ignore", "ignore", "ignore", "ignore", "conflict", "conflict", "conflict"},
	"timed_out": {"ignore", "ignore", "ignore", "ignore", "ignore", "conflict", "conflict", "conflict"},
}

func TestFlowTransitionMatrix(test *testing.T) {
	for state, cells := range flowTestTransitions {
		test.Run(state, func(test *testing.T) { checkFlowTransitions(test, state, cells) })
	}
}

func TestFlowReferenceTransitions(test *testing.T) {
	raw, err := os.ReadFile("../REFERENCE.md")
	if err != nil {
		test.Fatal(err)
	}
	_, section, found := strings.Cut(string(raw), "\n### Flow state transitions\n")
	if !found {
		test.Fatal("REFERENCE.md lacks Flow state transitions")
	}
	_, table, found := strings.Cut(section, "\n| State |")
	if !found {
		test.Fatal("REFERENCE.md lacks the flow transition table")
	}
	table, _, _ = strings.Cut("| State |"+table, "\n\n")
	lines := strings.Split(table, "\n")
	parse := func(line string) []string {
		cells := strings.Split(strings.Trim(line, "|"), "|")
		for i, cell := range cells {
			cells[i] = strings.ReplaceAll(strings.TrimSpace(cell), "`", "")
		}
		return cells
	}
	if headers := parse(lines[0]); !slices.Equal(headers[1:], flowTestTriggers) {
		test.Fatalf("transition headers = %q, want %q", headers[1:], flowTestTriggers)
	}
	if len(lines) != len(flowTestTransitions)+2 {
		test.Fatalf("transition table has %d state rows, want %d", len(lines)-2, len(flowTestTransitions))
	}
	seen := make(map[string]bool)
	for _, line := range lines[2:] {
		cells := parse(line)
		state := cells[0]
		if _, ok := flowTestTransitions[state]; !ok || seen[state] {
			test.Fatalf("unknown or duplicate transition row %q", state)
		}
		if len(cells) != len(flowTestTriggers)+1 {
			test.Fatalf("%s has %d trigger cells, want %d", state, len(cells)-1, len(flowTestTriggers))
		}
		seen[state] = true
		checkFlowTransitions(test, state, cells[1:])
	}
}

func checkFlowTransitions(test *testing.T, state string, cells []string) {
	test.Helper()
	ctx := test.Context()
	for i, trigger := range flowTestTriggers {
		got, writes := state, 0
		machine := flowMachine(func(context.Context) (stateless.State, error) { return got, nil },
			func(_ context.Context, next stateless.State) error {
				got = next.(string)
				writes++
				return nil
			})
		if i == 0 {
			triggers, err := machine.PermittedTriggersCtx(ctx)
			if err != nil {
				test.Fatal(err)
			}
			for _, permitted := range triggers {
				if name, ok := permitted.(string); !ok || !slices.Contains(flowTestTriggers, name) {
					test.Errorf("%s permits undocumented trigger %v", state, permitted)
				}
			}
		}
		err := machine.FireCtx(ctx, trigger)
		outcome := got
		switch {
		case errors.Is(err, platform.ErrConflict) && writes == 0 && got == state:
			outcome = "conflict"
		case err == nil && writes == 0 && got == state:
			outcome = "ignore"
		case err != nil || writes != 1 || got == state:
			test.Errorf("%s + %s = %s with %d writes and error %v", state, trigger, got, writes, err)
			continue
		}
		if state == "ready" && trigger == "outside_failure" {
			err := machine.FireCtx(ctx, trigger, flowDecodeFailure{})
			if err != nil || writes != 1 || got != "failed" {
				test.Errorf("%s + %s on decode error = %s with %d writes and error %v, want failed", state, trigger, got, writes, err)
			}
			outcome += " or " + got + " on decode error"
		}
		if outcome != cells[i] {
			test.Errorf("%s + %s = %s, want %s", state, trigger, outcome, cells[i])
		}
	}
}

const flowTestFeature = "tariff-review"
const flowTestReviewAge = 72 * time.Hour

func seedFlow(test *testing.T, runtime *Runtime, state string, version int, data string, expiry time.Time, guarded bool) platform.FlowRun {
	test.Helper()
	run := platform.FlowRun{Tenant: "lisbon", ID: "central", Feature: flowTestFeature, Region: "west",
		RequestKey: "tariff", Principal: "user:ana", State: state, StateVersion: version, StateData: []byte(data), ExpiresAt: expiry}
	ctx := test.Context()
	flows := runtime.Deps.Flows
	if err := runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
		if err := flows.Insert(ctx, tx, run); err != nil || !guarded {
			return err
		}
		return flows.InsertGuard(ctx, tx, platform.FlowGuard{Tenant: run.Tenant, RowTable: "tariffs", RowID: "day-rate", RunID: run.ID})
	}); err != nil {
		test.Fatalf("seed %s run: %v", state, err)
	}
	return run
}

func readFlow(test *testing.T, runtime *Runtime, run platform.FlowRun, guarded bool) platform.FlowRun {
	test.Helper()
	ctx := test.Context()
	var saved platform.FlowRun
	if err := runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
		flows := runtime.Deps.Flows
		var err error
		saved, err = flows.Lookup(ctx, tx, run.Feature, run.ID)
		if err != nil {
			return err
		}
		holder, err := flows.GuardRun(ctx, tx, "tariffs", "day-rate")
		if guarded && (err != nil || holder != run.ID) || !guarded && !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("%s guard holder = %q, %w, want guard present = %t", saved.State, holder, err, guarded)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	return saved
}

func fireTestFlow(test *testing.T, runtime *Runtime, run platform.FlowRun, trigger string, mutate func(*traced, *platform.FlowRun, string) error) error {
	test.Helper()
	endpoint := FlowEndpoint[struct{}, string, int]{Name: run.Feature, StateVersion: 2, ReviewMaxAge: flowTestReviewAge}
	_, err := endpoint.transitionFlow(test.Context(), runtime, platform.Identity{Tenant: run.Tenant}, run.ID, trigger, nil, mutate)
	return err
}

func TestFlowStateVersionFollowsItsWriter(test *testing.T) {
	for _, fixture := range []struct {
		name, data string
		version    int
	}{
		{"changed state", `"night-rate"`, 2}, {"same state", `"day-rate"`, 1},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			clock := fake.NewClock()
			runtime := New(platform.Dependencies{Store: newPostgresStore(test), Flows: postgres.Flows{}, Clock: clock})
			run := seedFlow(test, runtime, "pending", 1, `"day-rate"`, clock.Now().Add(time.Hour), false)
			if err := fireTestFlow(test, runtime, run, "dispatched", func(_ *traced, run *platform.FlowRun, _ string) error {
				run.StateData = []byte(fixture.data)
				return nil
			}); err != nil {
				test.Fatal(err)
			}
			if got := readFlow(test, runtime, run, false); got.StateVersion != fixture.version || string(got.StateData) != fixture.data {
				test.Errorf("build 2 saved %s at state version %d, want %s at %d", got.StateData, got.StateVersion, fixture.data, fixture.version)
			} else if !got.StartedAt.Equal(clock.Now()) {
				test.Errorf("dispatched run started at %s, want %s", got.StartedAt, clock.Now())
			}
		})
	}
}

type failingFlowSave struct {
	platform.Flows
	err error
}

func (flows failingFlowSave) Save(ctx context.Context, tx platform.Tx, run platform.FlowRun) error {
	if err := flows.Flows.Save(ctx, tx, run); err != nil {
		return err
	}
	return flows.err
}

func TestFlowMutatorRollback(test *testing.T) {
	failure := errors.New("tariff transition interrupted")
	clock := fake.NewClock()
	runtime := New(platform.Dependencies{Store: newPostgresStore(test), Flows: failingFlowSave{postgres.Flows{}, failure}, Clock: clock})
	run := seedFlow(test, runtime, "ready", 1, `"day-rate"`, clock.Now().Add(time.Hour), true)
	before := readFlow(test, runtime, run, true)
	if err := fireTestFlow(test, runtime, run, "applied", func(tx *traced, run *platform.FlowRun, _ string) error {
		if holder, err := runtime.Deps.Flows.GuardRun(test.Context(), tx, "tariffs", "day-rate"); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("apply mutator guard holder = %q, %w, want no guard", holder, err)
		}
		run.Result = []byte(`true`)
		return nil
	}); !errors.Is(err, failure) {
		test.Fatalf("apply returned %v, want %v", err, failure)
	}
	if got := readFlow(test, runtime, run, true); !reflect.DeepEqual(got, before) {
		test.Fatalf("rolled back run = %+v, want %+v", got, before)
	}
}

func TestFlowFeatureErrorKeepsTheRun(test *testing.T) {
	failure := errors.New("the tariff changed")
	clock := fake.NewClock()
	runtime := New(platform.Dependencies{Store: newPostgresStore(test), Flows: postgres.Flows{}, Clock: clock})
	run := seedFlow(test, runtime, "ready", 1, `"day-rate"`, clock.Now().Add(time.Hour), true)
	before := readFlow(test, runtime, run, true)
	if err := fireTestFlow(test, runtime, run, "applied", func(*traced, *platform.FlowRun, string) error { return failure }); !errors.Is(err, failure) {
		test.Errorf("apply returned %v, want %v", err, failure)
	}
	if got := readFlow(test, runtime, run, true); !reflect.DeepEqual(got, before) {
		test.Errorf("run after a refused apply = %+v, want %+v", got, before)
	}
}

func TestFlowEarlyCompletion(test *testing.T) {
	for _, fixture := range []struct{ trigger, state string }{{"completed", "completed"}, {"completed_for_review", "ready"}} {
		test.Run(fixture.state, func(test *testing.T) {
			clock := fake.NewClock()
			runtime := New(platform.Dependencies{Store: newPostgresStore(test), Flows: postgres.Flows{}, Clock: clock})
			ready := fixture.state == "ready"
			run := seedFlow(test, runtime, "pending", 1, `"day-rate"`, clock.Now().Add(time.Hour), ready)
			if err := fireTestFlow(test, runtime, run, fixture.trigger, func(_ *traced, run *platform.FlowRun, state string) error {
				if state != "day-rate" {
					return fmt.Errorf("decoded state = %q, want day-rate", state)
				}
				run.Result = []byte(`45`)
				return nil
			}); err != nil {
				test.Fatal(err)
			}
			before := readFlow(test, runtime, run, ready)
			if before.State != fixture.state || string(before.Result) != "45" || before.StateVersion != 2 {
				test.Fatalf("early completion = %+v, result %s, want %s with result 45 at state version 2", before, before.Result, fixture.state)
			}
			if ready && !before.ExpiresAt.Equal(clock.Now().Add(flowTestReviewAge)) {
				test.Fatalf("ready expiry = %s, want %s", before.ExpiresAt, clock.Now().Add(flowTestReviewAge))
			}
			for _, trigger := range []string{"dispatched", "dispatch_failed", "completed", "completed_for_review", "outside_failure"} {
				if err := fireTestFlow(test, runtime, run, trigger, unexpectedFlowMutation); err != nil {
					test.Fatalf("late %s returned %v", trigger, err)
				}
				if after := readFlow(test, runtime, run, ready); !reflect.DeepEqual(after, before) {
					test.Fatalf("late %s saved %+v, want %+v", trigger, after, before)
				}
			}
		})
	}
}

func TestFlowOlderBuildRefusesNewReviewResult(test *testing.T) {
	type oldResult struct{ Rate int }
	type newResult struct{ Cents int }
	runtime, _, clock := flowScheduleRuntime(test)
	runtime.Deps.Tokens = fake.Tokens{"officer": {UserID: "ana", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}}}
	run := seedFlow(test, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), true)
	writer := FlowEndpoint[struct{}, string, newResult]{Name: run.Feature, StateVersion: 2, ReviewMaxAge: flowTestReviewAge}
	err := writer.completeEvent(test.Context(), runtime, run.Tenant, run.ID, func(context.Context, Env, string) (newResult, error) {
		return newResult{Cents: 45}, nil
	})
	if err != nil {
		test.Fatal(err)
	}
	ready := readFlow(test, runtime, run, true)
	if ready.State != flowReady || ready.StateVersion != 2 || string(ready.StateData) != string(run.StateData) {
		test.Fatalf("expected a v2 review result with unchanged state, got %+v", ready)
	}
	reader := FlowEndpoint[struct{}, string, oldResult]{Name: run.Feature, StateVersion: 1}
	request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/apply", nil)
	request.SetPathValue("runId", run.ID)
	request.Header.Set("Authorization", "Bearer officer")
	reply := httptest.NewRecorder()
	reader.decide(runtime, reply, request, &platform.Identity{}, flowApply, func(context.Context, Env, string, oldResult) error {
		return errors.New("v1 Apply must not run")
	})
	if reply.Code != http.StatusServiceUnavailable || !reflect.DeepEqual(readFlow(test, runtime, run, true), ready) {
		test.Fatalf("v1 Apply returned %d, want 503 and unchanged guarded run", reply.Code)
	}
}

func unexpectedFlowMutation(*traced, *platform.FlowRun, string) error {
	return errors.New("unexpected flow mutation")
}

func TestFlowExpiry(test *testing.T) {
	for _, fixture := range []struct {
		name, state, trigger, want string
		until                      time.Duration
		status                     int
	}{
		{"before", "pending", "completed", "completed", time.Microsecond, 200},
		{"boundary", "pending", "completed", "timed_out", 0, 409},
		{"dispatch", "pending", "dispatched", "timed_out", 0, 200},
		{"dispatch failure", "pending", "dispatch_failed", "timed_out", 0, 200},
		{"late dispatch", "running", "dispatched", "running", 0, 200},
		{"apply", "ready", "applied", "timed_out", -time.Microsecond, 409},
		{"discard", "ready", "discarded", "timed_out", -time.Microsecond, 409},
		{"sweep", "ready", "expired", "timed_out", 0, 200},
		{"stale sweep", "ready", "expired", "ready", time.Microsecond, 409},
		{"invalid apply", "pending", "applied", "pending", -time.Microsecond, 409},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			clock := fake.NewClock()
			runtime := New(platform.Dependencies{Store: newPostgresStore(test), Flows: postgres.Flows{}, Clock: clock})
			run := seedFlow(test, runtime, fixture.state, 2, `"day-rate"`, clock.Now().Add(fixture.until), true)
			mutate := unexpectedFlowMutation
			if fixture.want == "completed" {
				mutate = nil
			}
			err := fireTestFlow(test, runtime, run, fixture.trigger, mutate)
			status, _ := Answer(err)
			if status != fixture.status {
				test.Fatalf("%s returned %d (%v), want %d", fixture.trigger, status, err, fixture.status)
			}
			unchanged := fixture.want == fixture.state
			if got := readFlow(test, runtime, run, unchanged); got.State != fixture.want || !unchanged && !got.FinishedAt.Equal(clock.Now()) {
				test.Fatalf("%s saved %s at %s, want %s", fixture.trigger, got.State, got.FinishedAt, fixture.want)
			}
		})
	}
}

func TestFlowStateVersions(test *testing.T) {
	for _, fixture := range []struct {
		name, state string
		version     int
	}{
		{"newer", "pending", 3}, {"older", "pending", 1}, {"older review", "ready", 1},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			clock := fake.NewClock()
			deps := platform.Dependencies{Store: newPostgresStore(test), Flows: postgres.Flows{}, Clock: clock}
			reader := metricReader(test, &deps)
			runtime := New(deps)
			run := seedFlow(test, runtime, fixture.state, fixture.version, `["day-rate"]`, clock.Now().Add(time.Hour), true)
			before := readFlow(test, runtime, run, true)
			trigger := "completed"
			if run.State == "ready" {
				trigger = "applied"
			}
			err := fireTestFlow(test, runtime, run, trigger, unexpectedFlowMutation)
			if fixture.version == 3 {
				reply := httptest.NewRecorder()
				if status := Fail(reply, err); !errors.Is(err, ErrNewerStateVersion) || status != http.StatusServiceUnavailable || reply.Code != status {
					test.Fatalf("newer run returned %v and HTTP %d, want ErrNewerStateVersion and 503", err, reply.Code)
				}
				if got := readFlow(test, runtime, run, true); !reflect.DeepEqual(got, before) {
					test.Fatalf("newer run = %+v, want unchanged row %+v", got, before)
				}
				return
			}
			if status, _ := Answer(err); status != http.StatusConflict {
				test.Fatalf("%s of a run with unreadable state returned %d (%v), want 409", trigger, status, err)
			}
			if got := readFlow(test, runtime, run, false); got.State != "failed" || got.FailureCode != "invalid_state_data" || got.StateVersion != before.StateVersion {
				test.Fatalf("incompatible run = %+v, want failed, invalid_state_data, state version %d", got, before.StateVersion)
			}
			assertMetricCounts(test, collectMetrics(test, reader)["flow_transitions_total"], map[attribute.Distinct]int64{
				metricSeries("feature", flowTestFeature, "from", fixture.state, "to", "failed", "reason", "invalid_state_data"): 1,
			})
		})
	}
}

func TestFlowStartRequiresAuditContract(test *testing.T) {
	endpoint := flowScheduleEndpoint()
	endpoint.AuditSettings = AuditSettings{Action: "tariff.reviewed"}
	err := ServeFlow(New(platform.Dependencies{}), &Service{}, endpoint)
	if err == nil || !strings.Contains(err.Error(), "requires Audit") {
		test.Fatalf("ServeFlow with no Audit = %v, want an Audit requirement", err)
	}
}

type flowMetricsRollbackStore struct{ platform.Store }

var errFlowMetricsRollback = errors.New("tariff transition commit failed")

func (database flowMetricsRollbackStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return database.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		if err := work(tx); err != nil {
			return err
		}
		return errFlowMetricsRollback
	})
}

func TestFlowTransitionMetrics(test *testing.T) {
	clock := fake.NewClock()
	deps := platform.Dependencies{Store: newPostgresStore(test), Flows: postgres.Flows{}, Clock: clock}
	reader := metricReader(test, &deps)
	runtime := New(deps)
	run := seedFlow(test, runtime, flowPending, 1, `"day-rate"`, clock.Now().Add(time.Hour), false)
	reset := func(state, data string, expiry time.Time) {
		test.Helper()
		ctx := test.Context()
		err := runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
			saved, err := deps.Flows.Lock(ctx, tx, run.Feature, run.ID)
			if err != nil {
				return err
			}
			saved.State, saved.StateData, saved.ExpiresAt = state, []byte(data), expiry
			return deps.Flows.Save(ctx, tx, saved)
		})
		if err != nil {
			test.Fatal(err)
		}
	}
	want := make(map[attribute.Distinct]int64)
	for from, cells := range flowTestTransitions {
		for i, to := range cells {
			trigger := flowTestTriggers[i]
			until := clock.Now().Add(time.Hour)
			if trigger == flowExpire {
				until = clock.Now()
			}
			switch to {
			case "conflict", "ignore":
				continue
			case "ignore or failed on decode error":
				reset(from, `["day-rate"]`, until)
				trigger = flowApply
				want[metricSeries("feature", run.Feature, "from", from, "to", flowFailed, "reason", invalidFlowState)]++
			default:
				reset(from, `"day-rate"`, until)
				want[metricSeries("feature", run.Feature, "from", from, "to", to)]++
			}
			err := fireTestFlow(test, runtime, run, trigger, nil)
			status, _ := Answer(err)
			if to == "ignore or failed on decode error" && status != http.StatusConflict || to != "ignore or failed on decode error" && err != nil {
				test.Fatalf("%s + %s returned %v, want transition to %s", from, trigger, err, to)
			}
		}
	}
	reset(flowCompleted, `"day-rate"`, clock.Now().Add(time.Hour))
	if err := fireTestFlow(test, runtime, run, flowDispatch, unexpectedFlowMutation); err != nil {
		test.Fatalf("ignored dispatch returned %v", err)
	}
	reset(flowReady, `"day-rate"`, clock.Now().Add(time.Hour))
	runtime.Deps.Store = flowMetricsRollbackStore{deps.Store}
	if err := fireTestFlow(test, runtime, run, flowApply, nil); !errors.Is(err, errFlowMetricsRollback) {
		test.Fatalf("rolled-back apply returned %v, want %v", err, errFlowMetricsRollback)
	}
	runtime.Deps.Store = deps.Store
	if got := readFlow(test, runtime, run, false); got.State != flowReady {
		test.Fatalf("rolled-back apply left %s, want ready", got.State)
	}
	data := collectMetrics(test, reader)["flow_transitions_total"]
	assertMetricCounts(test, data, want)
}
