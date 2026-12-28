package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"golang.org/x/oauth2"
)

const sampleSizeQueue = "pilot-sample-size"

func sampleSizePool(test *testing.T, setup ...string) *pgxpool.Pool {
	test.Helper()
	return storetest.New(test, append(setup, `INSERT INTO public.price_pilots (tenant, id, starts_at, ends_at, status) VALUES
		('lisbon', 'central', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled'),
		('lisbon', 'riverside', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled')`)...)
}

type quickDispatchRetry struct{}

func (quickDispatchRetry) NextRetry(*rivertype.JobRow) time.Time {
	return time.Now().Add(10 * time.Millisecond)
}

func sampleSizeDependencies(pool *pgxpool.Pool, work bool) platform.Dependencies {
	deps := check.Dependencies(pool)
	deps.Clock = fake.NewControlledClock()
	deps.Region = "eu-central"
	deps.Intervals = map[string]time.Duration{sampleSizeQueue + ".sweep": time.Hour, sampleSizeQueue + ".poll": time.Hour}
	deps.Tenants = postgres.NewTenants(pool, deps.Deployment)
	deps.Schedules = postgres.NewScheduleStore(pool)
	deps.Flows = postgres.Flows{}
	jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true, RetryPolicy: quickDispatchRetry{}})
	deps.Jobs = jobs
	if !work {
		deps.Jobs = admissionJobs{jobs}
	}
	return deps
}

func submitSampleSize(test *testing.T, service factory.Service) (string, string) {
	test.Helper()
	response := check.Request(test.Context(), service, http.MethodPost, sampleSizeSubmit, "officer", `{"minimumEffect":0.05}`,
		[2]string{"Idempotency-Key", "central-size"}, [2]string{platform.TraceHeader, "trace-central"})
	accepted := check.Decode[platform.Status](test, response)
	if response.Code != http.StatusAccepted || accepted.ID == "" || accepted.State != "pending" {
		test.Fatalf("submit = %d %s, want 202 and a pending run", response.Code, response.Body)
	}
	return accepted.ID, response.Header().Get("Location")
}

func sampleSizeRun(test *testing.T, deps platform.Dependencies, id string) platform.FlowRun {
	test.Helper()
	var run platform.FlowRun
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var err error
		run, err = deps.Flows.Lookup(test.Context(), tx, sampleSizeQueue, id)
		return err
	})
	if run.Job.ID <= 0 || run.Job.Queue != sampleSizeQueue {
		test.Fatalf("stored job = %+v, want a River job on %s", run.Job, sampleSizeQueue)
	}
	return run
}

func waitDispatchJob(test *testing.T, pool *pgxpool.Pool, job platform.JobRef, wantState string, wantAttempt int) {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	for {
		var state string
		var attempt int
		if err := pool.QueryRow(ctx, "SELECT state, attempt FROM public.river_job WHERE id = $1", job.ID).Scan(&state, &attempt); err != nil {
			test.Fatalf("read job %d: %v", job.ID, err)
		}
		if state == wantState && attempt == wantAttempt {
			return
		}
		switch state {
		case "cancelled", "discarded", "completed":
			test.Fatalf("job %d = %s attempt %d, want %s attempt %d", job.ID, state, attempt, wantState, wantAttempt)
		}
		select {
		case <-ctx.Done():
			test.Fatalf("job %d = %s attempt %d, want %s attempt %d: %v", job.ID, state, attempt, wantState, wantAttempt, ctx.Err())
		case <-ticks.C:
		}
	}
}

func dispatchService(deps *platform.Dependencies, endpoint string) {
	deps.Credentials = platform.FixedCredentials(&oauth2.Token{AccessToken: "parking-token"})
	deps.Services = map[string]string{"experimentation": endpoint}
}

func experimentationServer(test *testing.T, respond func(string) int) string {
	test.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sample-size-jobs", func(writer http.ResponseWriter, request *http.Request) {
		var input struct {
			Key, City, PilotID string
			MinimumEffect      float64
		}
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil || input.City != "lisbon" || input.PilotID != "central" || input.MinimumEffect != 0.05 {
			test.Errorf("sample-size job request = %+v, error = %v, want Lisbon central with effect 0.05", input, err)
		}
		if status := respond(input.Key); status != http.StatusAccepted {
			platform.WriteJSON(writer, status, map[string]string{"error": "private experiment diagnostic"})
			return
		}
		platform.WriteJSON(writer, http.StatusAccepted, map[string]string{"jobId": "central-job"})
	})
	server := httptest.NewServer(mux)
	test.Cleanup(server.Close)
	return server.URL
}

func assertSampleSizeRunning(test *testing.T, run platform.FlowRun) {
	test.Helper()
	var state pilot.State
	if err := json.Unmarshal(run.StateData, &state); err != nil || state.JobID != "central-job" || run.State != "running" || run.StartedAt.IsZero() {
		test.Fatalf("run = %+v, saved state = %+v, error = %v, want running with start time and central-job", run, state, err)
	}
}

func TestPilotSampleSizeRiverDispatch(test *testing.T) {
	for _, fixture := range []struct {
		name, riverState, code       string
		response, failures, attempts int
	}{
		{"once", "completed", "", 0, 0, 1},
		{"retry", "completed", "", http.StatusServiceUnavailable, 1, 2},
		{"exhausted", "discarded", "failed", http.StatusServiceUnavailable, 3, 3},
		{"refused", "cancelled", "refused", http.StatusBadRequest, 1, 1},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			pool := sampleSizePool(test)
			deps := sampleSizeDependencies(pool, true)
			var calls atomic.Int32
			keys := make(chan string, 3)
			dispatchService(&deps, experimentationServer(test, func(key string) int {
				select {
				case keys <- key:
				default:
				}
				if int(calls.Add(1)) <= fixture.failures {
					return fixture.response
				}
				return http.StatusAccepted
			}))
			service := check.Start(test, deps, pilot.NewService)
			id, location := submitSampleSize(test, service)
			run := sampleSizeRun(test, deps, id)
			waitDispatchJob(test, pool, run.Job, fixture.riverState, fixture.attempts)
			if got := int(calls.Load()); got != fixture.attempts {
				test.Fatalf("outside calls = %d after %d River attempts, want one call per attempt", got, fixture.attempts)
			}
			close(keys)
			for key := range keys {
				if key != id+"/dispatch" {
					test.Errorf("outside key = %q, want %q", key, id+"/dispatch")
				}
			}
			if fixture.code == "" {
				assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
				return
			}
			response := check.Request(test.Context(), service, http.MethodGet, location, "officer", "")
			status := check.Decode[platform.Status](test, response)
			if response.Code != http.StatusOK || status.State != "failed" || status.FinishedAt == nil || status.Error == nil ||
				status.Error.Code != fixture.code || strings.Contains(response.Body.String(), "private experiment diagnostic") {
				test.Fatalf("status = %d %s, want failed with safe code %q", response.Code, response.Body, fixture.code)
			}
			assertSampleSizeGuardReleased(test, deps)
		})
	}
}

func changeSampleSizeRun(test *testing.T, deps platform.Dependencies, id string, change func(platform.Tx, *platform.FlowRun) error) {
	test.Helper()
	ctx := test.Context()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run, err := deps.Flows.Lock(ctx, tx, sampleSizeQueue, id)
		if err != nil {
			return err
		}
		if err := change(tx, &run); err != nil {
			return err
		}
		return deps.Flows.Save(ctx, tx, run)
	})
}

func completeSampleSizeRun(deps platform.Dependencies, run *platform.FlowRun) {
	run.State, run.Result, run.FinishedAt = "completed", json.RawMessage(`{"sampleSize":410}`), deps.Clock.Now()
}

func TestFlowDispatchGates(test *testing.T) {
	for _, fixture := range []struct{ name, state, code string }{
		{"completed", "completed", ""}, {"expired", "timed_out", ""}, {"unreadable", "failed", "invalid_state_data"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			pool := sampleSizePool(test)
			deps := sampleSizeDependencies(pool, false)
			endpoint := sampleSizeFlow()
			id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
			ctx := test.Context()
			changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
				switch fixture.name {
				case "completed":
					completeSampleSizeRun(deps, run)
				case "expired":
					run.ExpiresAt = deps.Clock.Now()
				case "unreadable":
					run.StateData = json.RawMessage(`{"minimumEffect":"wrong"}`)
				}
				return nil
			})
			var calls atomic.Int32
			endpoint.Dispatch = func(context.Context, app.Services, string, *pilot.State) error {
				calls.Add(1)
				return nil
			}
			worker := sampleSizeDependencies(pool, true)
			startSampleSizeFlow(test, worker, endpoint)
			waitDispatchJob(test, pool, sampleSizeRun(test, deps, id).Job, "completed", 1)
			run := sampleSizeRun(test, deps, id)
			if run.State != fixture.state || run.FailureCode != fixture.code || run.FinishedAt.IsZero() || calls.Load() != 0 {
				test.Fatalf("run = %+v with %d calls, want %s and code %q with a finish time and no outside calls", run, calls.Load(), fixture.state, fixture.code)
			}
			if fixture.name == "expired" {
				check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
					_, err := deps.Flows.GuardRun(ctx, tx, "price_pilots", "central")
					if !errors.Is(err, platform.ErrNotFound) {
						test.Errorf("expired guard lookup = %v, want not found", err)
					}
					return nil
				})
			}
		})
	}
}

func TestFlowDispatchKeepsConcurrentCompletion(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, true)
	endpoint := sampleSizeFlow()
	entered, release := make(chan struct{}), make(chan struct{})
	endpoint.Dispatch = func(ctx context.Context, _ app.Services, _ string, state *pilot.State) error {
		close(entered)
		if err := awaitDispatch(ctx, release); err != nil {
			return err
		}
		state.JobID = "late-job"
		return nil
	}
	id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
	awaitDispatchTest(test, entered, "first dispatch")
	changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
		completeSampleSizeRun(deps, run)
		return nil
	})
	completed := sampleSizeRun(test, deps, id)
	close(release)
	waitDispatchJob(test, pool, completed.Job, "completed", 1)
	run := sampleSizeRun(test, deps, id)
	var result pilot.Result
	if err := json.Unmarshal(run.Result, &result); err != nil || result.SampleSize != 410 || run.State != "completed" ||
		run.Version != completed.Version || string(run.StateData) != string(completed.StateData) {
		test.Fatalf("run = %+v, result = %+v, error = %v, want unchanged completion at version %d", run, result, err, completed.Version)
	}
}

func awaitDispatch(ctx context.Context, event <-chan struct{}) error {
	select {
	case <-event:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func awaitDispatchTest(test *testing.T, event <-chan struct{}, label string) {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	if err := awaitDispatch(ctx, event); err != nil {
		test.Fatalf("waiting for %s: %v", label, err)
	}
}

func requeueDispatch(test *testing.T, pool *pgxpool.Pool, job platform.JobRef, state string) {
	test.Helper()
	result, err := pool.Exec(test.Context(), `UPDATE public.river_job SET state = 'available', scheduled_at = now() WHERE id = $1 AND state = $2`, job.ID, state)
	if err != nil || result.RowsAffected() != 1 {
		test.Fatalf("requeue job %d from %s: rows = %d, error = %v, want one row", job.ID, state, result.RowsAffected(), err)
	}
}

// The outside service can accept the request after the attempt ran out of time. The run keeps that answer.
func TestFlowDispatchSavesAfterItsTimeout(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, true)
	endpoint := sampleSizeFlow()
	endpoint.Timeout = 250 * time.Millisecond
	endpoint.Dispatch = func(ctx context.Context, services app.Services, _ string, state *pilot.State) error {
		if trace := platform.TraceID(ctx); trace != "trace-central" || services.Clock != deps.Clock || services.Logger != deps.Logger {
			test.Errorf("dispatch got trace %q, clock %v and logger %v, want those of the submission and the service", trace, services.Clock, services.Logger)
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Second):
			test.Error("the attempt still runs after 10 seconds, want an end after 250 milliseconds")
		}
		state.JobID = "central-job"
		return nil
	}
	id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
	waitDispatchJob(test, pool, sampleSizeRun(test, deps, id).Job, "completed", 1)
	assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
}

func TestFlowDispatchReplacedRefusal(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, true)
	endpoint := sampleSizeFlow()
	endpoint.Workers, endpoint.Attempts = 3, 3
	var calls atomic.Int32
	first, second := make(chan struct{}), make(chan struct{})
	refuse, release := make(chan struct{}), make(chan struct{})
	endpoint.Dispatch = func(ctx context.Context, _ app.Services, _ string, state *pilot.State) error {
		switch calls.Add(1) {
		case 1:
			close(first)
			if err := awaitDispatch(ctx, refuse); err != nil {
				return err
			}
			return factory.Forbidden("private experiment diagnostic")
		case 2:
			close(second)
			if err := awaitDispatch(ctx, release); err != nil {
				return err
			}
		}
		state.JobID = "central-job"
		return nil
	}
	id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
	awaitDispatchTest(test, first, "attempt 1")
	job := sampleSizeRun(test, deps, id).Job
	// Make the same row available as the rescuer would while attempt 1 is still outside.
	requeueDispatch(test, pool, job, "running")
	awaitDispatchTest(test, second, "attempt 2")
	close(refuse)
	waitDispatchJob(test, pool, job, "completed", 3)
	close(release)
	assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
}

type rescuedDispatchJobs struct {
	*postgres.Jobs
	reads               atomic.Int32
	read, resume, drain chan struct{}
	result              chan error
}

func (jobs *rescuedDispatchJobs) State(ctx context.Context, tx platform.Tx, ref platform.JobRef) (platform.JobState, error) {
	state, err := jobs.Jobs.State(ctx, tx, ref)
	// Attempt 1 reads once before dispatch and again inside the failure transaction.
	if err == nil && state.Attempts == 1 && jobs.reads.Add(1) == 2 {
		close(jobs.read)
		err = awaitDispatch(ctx, jobs.resume)
	}
	return state, err
}

func (jobs *rescuedDispatchJobs) RegisterTracked(queue string, workers int, timeout time.Duration,
	work func(context.Context, platform.JobRef, string, string, int) error, prune func(context.Context) error) error {
	return jobs.Jobs.RegisterTracked(queue, workers, timeout, func(ctx context.Context, ref platform.JobRef, tenant, id string, attempt int) error {
		err := work(ctx, ref, tenant, id, attempt)
		if attempt == 1 {
			// Hold River's error handling until the replacement worker has completed the job.
			jobs.result <- err
			_ = awaitDispatch(ctx, jobs.drain)
		}
		return err
	}, prune)
}

func TestFlowDispatchRescuedAfterFailureRead(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, true)
	jobs := &rescuedDispatchJobs{Jobs: deps.Jobs.(*postgres.Jobs), read: make(chan struct{}), resume: make(chan struct{}),
		drain: make(chan struct{}), result: make(chan error, 1)}
	deps.Jobs = jobs
	endpoint := sampleSizeFlow()
	endpoint.Workers, endpoint.Attempts = 2, 2
	second, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	endpoint.Dispatch = func(ctx context.Context, _ app.Services, _ string, state *pilot.State) error {
		if calls.Add(1) == 1 {
			return factory.Forbidden("refused")
		}
		close(second)
		state.JobID = "central-job"
		return awaitDispatch(ctx, release)
	}
	id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
	defer close(jobs.drain)
	awaitDispatchTest(test, jobs.read, "attempt 1 failure read")
	pending := sampleSizeRun(test, deps, id)
	requeueDispatch(test, pool, pending.Job, "running")
	awaitDispatchTest(test, second, "attempt 2")
	waitDispatchJob(test, pool, pending.Job, "running", 2)
	close(jobs.resume)
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	if err := waitRelayEvent(test, ctx, jobs.result); !errors.Is(err, platform.ErrUnavailable) {
		test.Errorf("superseded failure returned %v, want ErrUnavailable", err)
	}
	if run := sampleSizeRun(test, deps, id); run.State != "pending" || run.Version != pending.Version || run.FailureCode != "" {
		test.Errorf("after superseded failure: %+v, want unchanged pending run", run)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		holder, err := deps.Flows.GuardRun(ctx, tx, "price_pilots", "central")
		if holder != id || err != nil {
			test.Errorf("guard held by %q, error %v, want %q", holder, err, id)
		}
		return nil
	})
	close(release)
	waitDispatchJob(test, pool, pending.Job, "completed", 2)
	assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
}

// replaceBeforeClose runs once, directly before the first statement that ends a River job.
type replaceBeforeClose struct {
	once    sync.Once
	replace func()
}

func (trace *replaceBeforeClose) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "JobSetStateIfRunningMany") {
		trace.once.Do(trace.replace)
	}
	return ctx
}

func (*replaceBeforeClose) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestFlowDispatchReplacedWhileItSaves(test *testing.T) {
	pool := sampleSizePool(test)
	config := pool.Config()
	config.ConnConfig.Tracer = &replaceBeforeClose{replace: func() {
		if _, err := pool.Exec(test.Context(), "UPDATE public.river_job SET attempt = attempt + 1 WHERE state = 'running'"); err != nil {
			test.Errorf("start attempt 2: %v", err)
		}
	}}
	workers, err := pgxpool.NewWithConfig(test.Context(), config)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(workers.Close)
	deps := sampleSizeDependencies(workers, true)
	endpoint := sampleSizeFlow()
	endpoint.Attempts = 3
	var calls atomic.Int32
	endpoint.Dispatch = func(_ context.Context, _ app.Services, _ string, state *pilot.State) error {
		calls.Add(1)
		state.JobID = "central-job"
		return nil
	}
	id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
	waitDispatchJob(test, pool, sampleSizeRun(test, deps, id).Job, "completed", 3)
	if calls.Load() != 2 {
		test.Fatalf("dispatch calls = %d, want attempt 1 refused by its snapshot and attempt 3 saved", calls.Load())
	}
	assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
}

func TestFlowDispatchDefersNewerState(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	endpoint := sampleSizeFlow()
	endpoint.StateVersion = 2
	id, _ := submitSampleSize(test, startSampleSizeFlow(test, deps, endpoint))
	before := sampleSizeRun(test, deps, id)
	older := sampleSizeFlow()
	var calls atomic.Int32
	older.Dispatch = func(context.Context, app.Services, string, *pilot.State) error {
		calls.Add(1)
		return nil
	}
	oldWorker := startSampleSizeFlow(test, sampleSizeDependencies(pool, true), older)
	waitDispatchJob(test, pool, before.Job, "scheduled", 0)
	if err := oldWorker.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
	var snooze time.Duration
	if err := pool.QueryRow(test.Context(), "SELECT scheduled_at - attempted_at FROM public.river_job WHERE id = $1", before.Job.ID).Scan(&snooze); err != nil {
		test.Fatal(err)
	}
	after := sampleSizeRun(test, deps, id)
	if calls.Load() != 0 || after.State != "pending" || after.Version != before.Version || snooze < 9*time.Second || snooze > 15*time.Second {
		test.Fatalf("older worker made %d calls, run = %s at version %d, snooze = %s, want zero calls, unchanged pending version %d and 10s snooze",
			calls.Load(), after.State, after.Version, snooze, before.Version)
	}
	requeueDispatch(test, pool, before.Job, "scheduled")
	endpoint.Dispatch = func(_ context.Context, _ app.Services, _ string, state *pilot.State) error {
		state.JobID = "central-job"
		return nil
	}
	startSampleSizeFlow(test, sampleSizeDependencies(pool, true), endpoint)
	waitDispatchJob(test, pool, before.Job, "completed", 1)
	assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
}

func TestFlowDispatchSurvivesCrash(test *testing.T) {
	const outsideEnv = "SC_FLOW_CRASH_EXPERIMENTATION_URL"
	if os.Getenv(crashPointEnv) == "flow-after-acceptance" {
		deps := sampleSizeDependencies(crashWorkerPool(test), true)
		dispatchService(&deps, os.Getenv(outsideEnv))
		endpoint := sampleSizeFlow()
		endpoint.Dispatch = func(ctx context.Context, services app.Services, key string, state *pilot.State) error {
			if err := pilot.Dispatch(ctx, services, key, state); err != nil {
				return err
			}
			reachCrashBoundary(ctx)
			return ctx.Err()
		}
		startSampleSizeFlow(test, deps, endpoint)
		<-test.Context().Done()
		return
	}
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	id, _ := submitSampleSize(test, check.Start(test, deps, pilot.NewService))
	job := sampleSizeRun(test, deps, id).Job
	var calls atomic.Int32
	keys := make(chan string, 2)
	outside := experimentationServer(test, func(key string) int {
		calls.Add(1)
		select {
		case keys <- key:
		default:
		}
		return http.StatusAccepted
	})
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	crashRiverWorker(test, ctx, pool, "flow-after-acceptance", "TestFlowDispatchSurvivesCrash", outsideEnv+"="+outside)
	waitDispatchJob(test, pool, job, "running", 1)
	if run := sampleSizeRun(test, deps, id); run.State != "pending" || calls.Load() != 1 {
		test.Fatalf("interrupted run = %s after %d outside calls, want pending after one acceptance", run.State, calls.Load())
	}
	requeueDispatch(test, pool, job, "running")
	worker := sampleSizeDependencies(pool, true)
	dispatchService(&worker, outside)
	check.Start(test, worker, pilot.NewService)
	waitDispatchJob(test, pool, job, "completed", 2)
	close(keys)
	jobs := map[string]bool{}
	for key := range keys {
		jobs[key] = true
	}
	if calls.Load() != 2 || len(jobs) != 1 || !jobs[id+"/dispatch"] {
		test.Fatalf("outside calls = %d, jobs by key = %v, want two calls to one job with key %q", calls.Load(), jobs, id+"/dispatch")
	}
	assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
}
