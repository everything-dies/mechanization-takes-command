package factory

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

func flowScheduleEndpoint() FlowEndpoint[struct{}, string, int] {
	return FlowEndpoint[struct{}, string, int]{
		Name: flowTestFeature, Mode: "poll", StateVersion: 1, MaxAge: time.Hour, Retain: time.Hour,
		Route: "POST /cities/{city}/tariff-reviews", StatusRoute: "GET /cities/{city}/tariff-reviews/{runId}",
		Tenant: TenantSource{From: "path", Param: "city"}, Permission: "write", Attempts: 1, Workers: 1, Timeout: time.Minute,
		Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}) error { return nil },
		Same:     func(input struct{}) any { return input },
		Begin:    func(context.Context, Env, string, struct{}) (string, error) { return "day-rate", nil },
		Dispatch: func(context.Context, Services, string, *string) error { return nil },
		Poll: func(context.Context, Services, string) (PollOutcome[int], error) {
			return PollOutcome[int]{Status: PollPending}, nil
		},
	}
}

func flowScheduleRuntime(test *testing.T) (*Runtime, *pgxpool.Pool, *fake.Clock) {
	test.Helper()
	pool, clock := storetest.New(test), fake.NewControlledClock()
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "west"}, Clock: clock,
		Store: postgres.New(pool), Flows: postgres.Flows{}, Schedules: postgres.NewScheduleStore(pool),
		Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true})}
	return New(deps), pool, clock
}

func flowTask(test *testing.T, runtime *Runtime, endpoint FlowEndpoint[struct{}, string, int], name string) ScheduleTask {
	test.Helper()
	var service Service
	if err := endpoint.registerSchedules(runtime, &service); err != nil {
		test.Fatal(err)
	}
	for _, task := range service.schedules {
		if task.Task == name {
			return task
		}
	}
	test.Fatalf("schedule %q missing from %+v", name, service.schedules)
	return ScheduleTask{}
}

func flowLease(test *testing.T, runtime *Runtime, pool *pgxpool.Pool, task ScheduleTask) platform.Lease {
	test.Helper()
	ctx := test.Context()
	var occurrence time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&occurrence); err != nil {
		test.Fatal(err)
	}
	key := platform.ScheduleKey{Name: task.Name, Region: runtime.Deps.Region, Tenant: "lisbon"}
	decision, err := runtime.Deps.Schedules.Decide(ctx, key, occurrence, task.MinHold, task.MaxHold)
	if err != nil || !decision.Acquired {
		test.Fatalf("lease decision for %s = %+v, error %v, want acquired", task.Name, decision, err)
	}
	return decision.Lease
}

func TestFlowPollOutcomes(test *testing.T) {
	for _, scenario := range []struct {
		name        string
		first       PollOutcome[int]
		firstErr    error
		final       PollOutcome[int]
		initialData string
		expire      bool
		state, code string
		result      string
		calls       int
	}{
		{name: "pending then done", first: PollOutcome[int]{Status: PollPending}, final: PollOutcome[int]{Status: PollDone, Result: 410},
			initialData: `"day-rate"`, state: flowCompleted, result: "410", calls: 2},
		{name: "error then failed", firstErr: errors.New("private pricing diagnostic"),
			final:       PollOutcome[int]{Status: PollFailed, Reason: "private pricing diagnostic"},
			initialData: `"day-rate"`, state: flowFailed, code: "failed", calls: 2},
		{name: "safe failure code", final: PollOutcome[int]{Status: PollFailed, Reason: "tariff_review_failed"},
			initialData: `"day-rate"`, state: flowFailed, code: "tariff_review_failed", calls: 1},
		{name: "answer at expiry", final: PollOutcome[int]{Status: PollDone, Result: 410},
			initialData: `"day-rate"`, expire: true, state: flowTimedOut, calls: 1},
		{name: "unreadable saved state", initialData: `{"tariff":"day-rate"}`, state: flowFailed, code: invalidFlowState},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			runtime, pool, clock := flowScheduleRuntime(test)
			run := seedFlow(test, runtime, flowRunning, 1, scenario.initialData, clock.Now().Add(time.Second), true)
			endpoint := flowScheduleEndpoint()
			calls := 0
			endpoint.Poll = func(_ context.Context, _ Services, state string) (PollOutcome[int], error) {
				calls++
				if state != "day-rate" {
					test.Errorf("Poll saved state = %q, want day-rate", state)
				}
				if calls == 1 && scenario.calls == 2 {
					return scenario.first, scenario.firstErr
				}
				if scenario.expire {
					clock.Advance(time.Second)
				}
				return scenario.final, nil
			}
			task := flowTask(test, runtime, endpoint, "poll")
			worker := newScheduleWorker(runtime, task)
			worker.invoke(test.Context(), flowLease(test, runtime, pool, task))
			if scenario.calls == 2 {
				if got := readFlow(test, runtime, run, true); got.State != flowRunning || got.FailureCode != "" || len(got.Result) != 0 {
					test.Fatalf("run after first poll = %+v, want unchanged running run", got)
				}
				worker.invoke(test.Context(), flowLease(test, runtime, pool, task))
			}
			got := readFlow(test, runtime, run, false)
			if got.State != scenario.state || got.FailureCode != scenario.code || string(got.Result) != scenario.result || calls != scenario.calls {
				test.Fatalf("final run = %+v with %d calls, want %s, code %q, result %q and %d calls",
					got, calls, scenario.state, scenario.code, scenario.result, scenario.calls)
			}
		})
	}
}

func TestFlowSweepExpiresOpenStates(test *testing.T) {
	for _, scenario := range []struct {
		state, want string
		version     int
	}{
		{flowPending, flowTimedOut, 1}, {flowRunning, flowTimedOut, 1}, {flowReady, flowTimedOut, 1},
		{flowReady, flowReady, 2},
	} {
		test.Run(scenario.state+"-to-"+scenario.want, func(test *testing.T) {
			runtime, pool, clock := flowScheduleRuntime(test)
			run := seedFlow(test, runtime, scenario.state, scenario.version, `"day-rate"`, clock.Now(), true)
			task := flowTask(test, runtime, flowScheduleEndpoint(), "sweep")
			newScheduleWorker(runtime, task).invoke(test.Context(), flowLease(test, runtime, pool, task))
			got := readFlow(test, runtime, run, scenario.version > 1)
			if got.State != scenario.want || got.StateVersion != scenario.version {
				test.Fatalf("swept run = %+v, want %s at version %d", got, scenario.want, scenario.version)
			}
		})
	}
}

func TestFlowSweepExpiresReadyReview(test *testing.T) {
	runtime, pool, clock := flowScheduleRuntime(test)
	endpoint := flowScheduleEndpoint()
	endpoint.ReviewMaxAge = flowTestReviewAge
	run := seedFlow(test, runtime, flowReady, 1, `"day-rate"`, clock.Now().Add(endpoint.ReviewMaxAge), true)
	task := flowTask(test, runtime, endpoint, "sweep")
	worker := newScheduleWorker(runtime, task)
	worker.invoke(test.Context(), flowLease(test, runtime, pool, task))
	if got := readFlow(test, runtime, run, true); got.State != flowReady {
		test.Fatalf("sweep before review expiry = %s, want ready", got.State)
	}
	clock.Advance(endpoint.ReviewMaxAge + time.Second)
	worker.invoke(test.Context(), flowLease(test, runtime, pool, task))
	if got := readFlow(test, runtime, run, false); got.State != flowTimedOut || !got.FinishedAt.Equal(clock.Now()) {
		test.Fatalf("swept review = %s, finished at %s, want timed_out at %s", got.State, got.FinishedAt, clock.Now())
	}
}

func TestFlowSweepLostDispatch(test *testing.T) {
	for _, scenario := range []struct{ state, code string }{{"discarded", "discarded"}, {"cancelled", "cancelled"}, {"missing", "failed"}} {
		test.Run(scenario.state, func(test *testing.T) {
			runtime, pool, clock := flowScheduleRuntime(test)
			run := seedFlow(test, runtime, flowPending, 1, `"day-rate"`, clock.Now().Add(time.Hour), true)
			ctx := test.Context()
			if err := runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
				var err error
				run.Job, err = runtime.Deps.Jobs.Insert(ctx, tx, platform.JobSpec{
					Kind: platform.TrackedJobKind, Queue: run.Feature, RecordID: run.ID, Attempts: 1, Timeout: time.Minute,
				})
				if err != nil {
					return err
				}
				return runtime.Deps.Flows.Save(ctx, tx, run)
			}); err != nil {
				test.Fatal(err)
			}
			admin := storetest.Admin(test, pool)
			var err error
			if scenario.state == "missing" {
				_, err = admin.Exec(ctx, "DELETE FROM public.river_job WHERE id = $1", run.Job.ID)
			} else {
				_, err = admin.Exec(ctx, "UPDATE public.river_job SET state = $2, finalized_at = now() WHERE id = $1", run.Job.ID, scenario.state)
			}
			if err != nil {
				test.Fatal(err)
			}
			task := flowTask(test, runtime, flowScheduleEndpoint(), "sweep")
			newScheduleWorker(runtime, task).invoke(ctx, flowLease(test, runtime, pool, task))
			got := readFlow(test, runtime, run, false)
			if got.State != flowFailed || got.FailureCode != scenario.code {
				test.Fatalf("run with %s dispatch = %+v, want failed with %q", scenario.state, got, scenario.code)
			}
		})
	}
}

func TestFlowPollReplicaFence(test *testing.T) {
	runtime, pool, clock := flowScheduleRuntime(test)
	ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	run := seedFlow(test, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), true)
	endpoint := flowScheduleEndpoint()
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var pollError error
	var calls atomic.Int32
	endpoint.Poll = func(ctx context.Context, _ Services, _ string) (PollOutcome[int], error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return PollOutcome[int]{}, ctx.Err()
		}
		return PollOutcome[int]{Status: PollDone, Result: 410}, nil
	}
	ownerTask := flowTask(test, runtime, endpoint, "poll")
	first := flowLease(test, runtime, pool, ownerTask)
	go func() {
		defer close(done)
		_, pollError = ownerTask.poll(ctx, ctx, Env{}, Tick{Tenant: run.Tenant}, first)
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-entered:
	case <-ctx.Done():
		test.Fatal("owner did not call Poll before the deadline")
	}
	replica := New(runtime.Deps)
	replica.Deps.Schedules = postgres.NewScheduleStore(pool)
	decision, err := replica.Deps.Schedules.Decide(ctx, first.Key, first.ScheduledAt, ownerTask.MinHold, ownerTask.MaxHold)
	if err != nil || decision.Acquired || decision.Outcome != "duplicate" {
		test.Fatalf("second replica decision = %+v, error %v, want duplicate", decision, err)
	}
	if _, err := storetest.Admin(test, pool).Exec(ctx, "UPDATE public.schedule_state SET locked_until = clock_timestamp() WHERE job_name = $1", first.Key.Name); err != nil {
		test.Fatal(err)
	}
	flowLease(test, replica, pool, ownerTask)
	close(release)
	<-done
	if got := readFlow(test, runtime, run, true); got.State != flowRunning || calls.Load() != 1 || !errors.Is(pollError, platform.ErrLeaseLost) {
		test.Fatalf("stale poll left run %s after %d calls and returned %v, want running after one call and lost lease", got.State, calls.Load(), pollError)
	}
}

type stopFlowSweepStore struct {
	platform.Store
	stop context.CancelFunc
}

func (store stopFlowSweepStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	err := store.Store.Transaction(ctx, options, work)
	if err == nil && !options.ReadOnly {
		store.stop()
	}
	return err
}

func TestFlowSweepResumesMidPage(test *testing.T) {
	runtime, pool, clock := flowScheduleRuntime(test)
	ctx := test.Context()
	addRun := func(id string) {
		test.Helper()
		run := platform.FlowRun{ID: id, Tenant: "lisbon", Feature: flowTestFeature, Region: "west", RequestKey: id,
			State: flowReady, StateVersion: 1, StateData: []byte(`"day-rate"`), ExpiresAt: clock.Now()}
		if err := runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
			return runtime.Deps.Flows.Insert(ctx, tx, run)
		}); err != nil {
			test.Fatal(err)
		}
	}
	addRun("central")
	addRun("riverfront")
	addRun("station")
	task := flowTask(test, runtime, flowScheduleEndpoint(), "sweep")
	lease := flowLease(test, runtime, pool, task)
	tick := Tick{Tenant: "lisbon", Region: "west", StartedAt: clock.Now()}
	interrupted, stop := context.WithCancel(ctx)
	defer stop()
	store := runtime.Deps.Store
	runtime.Deps.Store = stopFlowSweepStore{Store: store, stop: stop}
	if worked, err := task.sweep(interrupted, ctx, Env{}, tick, lease); !worked || !errors.Is(err, context.Canceled) {
		test.Fatalf("interrupted sweep = worked %t, %v, want committed first item and cancellation", worked, err)
	}
	runtime.Deps.Store = store
	if err := runtime.Deps.Schedules.Finish(ctx, lease, "failed"); err != nil {
		test.Fatal(err)
	}
	addRun("airport")
	resumed := flowLease(test, runtime, pool, task)
	if resumed.SweepAfter == nil {
		test.Fatal("resumed lease has no sweep cursor")
	}
	newScheduleWorker(runtime, task).invoke(ctx, resumed)
	for id, state := range map[string]string{"airport": flowReady, "central": flowTimedOut, "riverfront": flowTimedOut, "station": flowTimedOut} {
		got := readFlow(test, runtime, platform.FlowRun{Tenant: "lisbon", Feature: flowTestFeature, ID: id}, false)
		if got.State != state {
			test.Errorf("run %s after resume = %s, want %s", id, got.State, state)
		}
	}
}

type flowStartJobs struct {
	platform.TrackedJobs
	retention time.Duration
	start     func()
}

func (*flowStartJobs) RegisterTracked(string, int, time.Duration, func(context.Context, platform.JobRef, string, string, int) error, func(context.Context) error) error {
	return nil
}
func (jobs *flowStartJobs) RetainDiscarded(retention time.Duration) error {
	jobs.retention = retention
	return nil
}
func (jobs *flowStartJobs) Start(context.Context) error { jobs.start(); return nil }
func (*flowStartJobs) Stop(context.Context) error       { return nil }

func TestFlowScheduleStartup(test *testing.T) {
	for _, scenario := range []struct {
		name    string
		enabled bool
		env     platform.Environment
		age     time.Duration
		want    time.Duration
		missing bool
	}{
		{"disabled", false, platform.EnvTest, time.Hour, 0, true},
		{"excluded environment", true, platform.EnvProd, time.Hour, 0, true},
		{"missing interval", true, platform.EnvTest, time.Hour, 0, true},
		{"missing retention adapter", true, platform.EnvTest, time.Hour, 0, false},
		{"retention floor", true, platform.EnvTest, time.Hour, 7 * 24 * time.Hour, false},
		{"longest age", true, platform.EnvTest, 10 * 24 * time.Hour, 11 * 24 * time.Hour, false},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			deps, _, _ := scheduleTestDependencies()
			deps.Tenants, deps.Flows = scheduleTestTenants{}, postgres.Flows{}
			deps.Environment = scenario.env
			deps.Config = regionSwitch(func(name string) bool { return scenario.enabled && name == flowTestFeature })
			if !scenario.missing {
				deps.Intervals = map[string]time.Duration{flowTestFeature + ".sweep": 5 * time.Second, flowTestFeature + ".poll": 5 * time.Second}
			}
			jobs := &flowStartJobs{}
			jobs.start = func() {
				if jobs.retention != scenario.want {
					test.Errorf("retention before Jobs.Start = %s, want %s", jobs.retention, scenario.want)
				}
			}
			deps.Jobs = jobs
			if scenario.name == "missing retention adapter" {
				deps.Jobs = struct{ platform.TrackedJobs }{jobs}
			}
			endpoint := flowScheduleEndpoint()
			endpoint.RegionSwitch, endpoint.MaxAge = true, scenario.age
			endpoint.Environments = []platform.Environment{platform.EnvTest}
			instance, err := Build(deps, func(runtime *Runtime, instance *Service) error {
				return ServeFlow(runtime, instance, endpoint)
			})
			if err != nil {
				test.Fatal(err)
			}
			err = instance.Start(test.Context())
			var wantError string
			switch scenario.name {
			case "missing interval":
				wantError = flowTestFeature + ".sweep"
			case "missing retention adapter":
				wantError = "discarded job retention adapter"
			}
			if wantError != "" {
				if err == nil || !strings.Contains(err.Error(), wantError) {
					test.Fatalf("Start = %v, want an error naming %q", err, wantError)
				}
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			defer func() {
				if err := instance.Stop(test.Context()); err != nil {
					test.Error(err)
				}
			}()
			if got := len(instance.schedules); got != 2 {
				test.Fatalf("Build registered %d flow schedules, want 2", got)
			}
			if !scenario.missing {
				tasks, err := resolveSchedules(deps, instance.schedules)
				if err != nil || len(tasks) != 2 {
					test.Fatalf("resolved schedules = %d, error %v, want two schedules", len(tasks), err)
				}
				for _, task := range tasks {
					if task.Scope != "tenant" || task.Trigger != "interval" {
						test.Errorf("%s scope = %q and trigger = %q, want tenant and interval", task.Name, task.Scope, task.Trigger)
					}
					if task.Deadline != 5*time.Second || task.MaxHold != 10*time.Second || task.MinHold != 0 {
						test.Errorf("%s holds = %s, %s with deadline %s, want 0s, 10s and 5s", task.Name, task.MinHold, task.MaxHold, task.Deadline)
					}
				}
			}
		})
	}
}
