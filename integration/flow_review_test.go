package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

const sampleSizeReviewAge = 72 * time.Hour
const sampleSizeResult = `{"sampleSize":410}`

type reviewPollGate struct {
	platform.ScheduleStore
	dispatched <-chan struct{}
}

func (gate reviewPollGate) Decide(ctx context.Context, key platform.ScheduleKey, at time.Time, minHold, maxHold time.Duration) (platform.TickDecision, error) {
	if key.Name == sampleSizeQueue+".poll" {
		if err := awaitDispatch(ctx, gate.dispatched); err != nil {
			return platform.TickDecision{}, err
		}
	}
	return gate.ScheduleStore.Decide(ctx, key, at, minHold, maxHold)
}

func TestPilotSampleSizeReview(test *testing.T) {
	for _, fixture := range []struct{ decision, opposite, state string }{
		{"apply", "discard", "applied"},
		{"discard", "apply", "discarded"},
	} {
		test.Run(fixture.decision, func(test *testing.T) {
			pool := sampleSizePool(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
			admin := storetest.Admin(test, pool)
			if _, err := admin.Exec(test.Context(), `UPDATE public.price_pilots SET sample_size = 180 WHERE tenant = 'lisbon' AND id = 'central'`); err != nil {
				test.Fatal(err)
			}
			deps := sampleSizeDependencies(pool, true)
			clock := deps.Clock.(*fake.Clock)
			var databaseNow time.Time
			if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&databaseNow); err != nil {
				test.Fatal(err)
			}
			clock.Advance(databaseNow.Truncate(time.Second).Add(-time.Second).Sub(clock.Now()))
			dispatched := make(chan struct{})
			deps.Schedules = reviewPollGate{ScheduleStore: deps.Schedules, dispatched: dispatched}
			mux := http.NewServeMux()
			mux.HandleFunc("POST /sample-size-jobs", func(writer http.ResponseWriter, _ *http.Request) {
				platform.WriteJSON(writer, http.StatusAccepted, map[string]string{"jobId": "central-job"})
			})
			mux.HandleFunc("GET /sample-size-jobs/central-job", func(writer http.ResponseWriter, _ *http.Request) {
				platform.WriteJSON(writer, http.StatusOK, map[string]any{"state": "done", "sampleSize": 410})
			})
			server := httptest.NewServer(mux)
			test.Cleanup(server.Close)
			dispatchService(&deps, server.URL)
			service := check.Start(test, deps, pilot.NewService)

			id, location := submitSampleSize(test, service)
			before := reviewPilot(test, deps, id)
			waitDispatchJob(test, pool, sampleSizeRun(test, deps, id).Job, "completed", 1)
			assertSampleSizeRunning(test, sampleSizeRun(test, deps, id))
			decideSampleSize(test, service, location, fixture.decision, "officer", http.StatusConflict)
			close(dispatched)
			var status platform.Status
			awaitStatus(test, "the sample size to become ready", func() bool {
				response := check.Request(test.Context(), service, http.MethodGet, location, "officer", "")
				status = check.Decode[platform.Status](test, response)
				if response.Code != http.StatusOK || status.State != "running" && status.State != "ready" {
					test.Fatalf("poll status = %d %s, want running or ready", response.Code, response.Body)
				}
				return status.State == "ready"
			})
			expires := clock.Now().Add(sampleSizeReviewAge)
			if status.ExpiresAt == nil || !status.ExpiresAt.Equal(expires) || status.FinishedAt != nil || string(status.Result) != sampleSizeResult {
				test.Fatalf("ready status = %+v, result %s, want expiry %s, no finish time and result %s", status, status.Result, expires, sampleSizeResult)
			}
			if ready := reviewPilot(test, deps, id); ready != before {
				test.Fatalf("pilot at ready = %+v, want %+v", ready, before)
			}

			clock.Advance(time.Second + 123*time.Nanosecond)
			finished := clock.Now().Truncate(time.Microsecond)
			response := decideSampleSize(test, service, location, fixture.decision, "officer", http.StatusOK)
			status = check.Decode[platform.Status](test, response)
			if status.ID != id || status.State != fixture.state || status.FinishedAt == nil || !status.FinishedAt.Equal(finished) || string(status.Result) != sampleSizeResult {
				test.Fatalf("decision status = %s, want run %s, state %s, finished at %s and result %s", response.Body, id, fixture.state, finished, sampleSizeResult)
			}
			replay := decideSampleSize(test, service, location, fixture.decision, "colleague", http.StatusOK)
			stored := check.Request(test.Context(), service, http.MethodGet, location, "officer", "")
			if stored.Code != http.StatusOK || replay.Body.String() != stored.Body.String() || response.Body.String() != stored.Body.String() {
				test.Fatalf("decision = %s, repeat = %s, stored = %d %s, want the same stored status", response.Body, replay.Body, stored.Code, stored.Body)
			}
			decideSampleSize(test, service, location, fixture.opposite, "officer", http.StatusConflict)
			after := reviewPilot(test, deps, "")
			if fixture.decision == "apply" {
				if !after.SampleSize.Valid || after.SampleSize.Int32 != 410 || after.Version != before.Version+1 {
					test.Fatalf("applied pilot = %+v, want sample size 410 and one write after version %d", after, before.Version)
				}
				assertSampleSizeGuardReleased(test, deps)
			} else if after != before {
				test.Fatalf("discarded pilot = %+v, want unchanged %+v", after, before)
			}
		})
	}
}

func TestFlowReviewDiscardContract(test *testing.T) {
	for _, fixture := range []struct {
		name  string
		calls int
	}{{"declared", 1}, {"omitted", 0}} {
		test.Run(fixture.name, func(test *testing.T) {
			deps := sampleSizeDependencies(sampleSizePool(test), false)
			endpoint := sampleSizeReviewFlow()
			calls := 0
			if fixture.calls > 0 {
				endpoint.Discard = func(ctx context.Context, env factory.Env, state pilot.State, result pilot.Result) error {
					calls++
					holder, err := deps.Flows.GuardRun(ctx, env.Tx, "price_pilots", state.PilotID)
					if state.PilotID != "central" || result.SampleSize != 410 || !errors.Is(err, platform.ErrNotFound) {
						test.Errorf("Discard got pilot %q, size %d, guard holder %q, error %v, want central, 410 and no guard",
							state.PilotID, result.SampleSize, holder, err)
					}
					return nil
				}
			}
			service := startSampleSizeFlow(test, deps, endpoint)
			id, location := seedSampleSizeReview(test, service, deps)
			before := reviewPilot(test, deps, id)
			for range 2 {
				response := decideSampleSize(test, service, location, "discard", "officer", http.StatusOK)
				if status := check.Decode[platform.Status](test, response); status.State != "discarded" || status.FinishedAt == nil {
					test.Fatalf("discard = %s, want discarded with a finish time", response.Body)
				}
			}
			changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
				run.StateVersion = 2
				return nil
			})
			decideSampleSize(test, service, location, "discard", "officer", http.StatusServiceUnavailable)
			if after := reviewPilot(test, deps, ""); after != before || calls != fixture.calls {
				test.Fatalf("discard left pilot %+v and ran Discard %d times, want %+v and %d calls", after, calls, before, fixture.calls)
			}
		})
	}
}

func TestFlowReviewApplyRollback(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	dispatchService(&deps, "https://experimentation.parking.example")
	endpoint := sampleSizeReviewFlow()
	reachedFailure := false
	endpoint.Apply = func(ctx context.Context, env factory.Env, state pilot.State, result pilot.Result) error {
		if env.Has("experimentation") || env.Clock != deps.Clock {
			test.Errorf("Apply got experimentation = %t and clock = %v, want only the configured clock", env.Has("experimentation"), env.Clock)
		}
		if err := pilot.Apply(ctx, env, state, result); err != nil {
			return err
		}
		row, err := tables.PricePilots.Get(ctx, env.Tx, state.PilotID)
		if err != nil {
			return err
		}
		row.StartsAt.Time = row.StartsAt.Time.Add(time.Minute)
		if _, err := tables.PricePilots.Put(ctx, env.Tx, row, row.Version); err != nil {
			return err
		}
		reachedFailure = true
		return errors.New("pilot review failed")
	}
	service := startSampleSizeFlow(test, deps, endpoint)
	id, location := seedSampleSizeReview(test, service, deps)
	before := reviewPilot(test, deps, id)
	decideSampleSize(test, service, location, "apply", "officer", http.StatusInternalServerError)
	if !reachedFailure {
		test.Error("Apply did not reach the injected failure after writing the sample size and guarded starts_at")
	}
	if run := sampleSizeRun(test, deps, id); run.State != "ready" || !run.FinishedAt.IsZero() {
		test.Fatalf("rolled back run = %s, finished at %s, want ready without a finish time", run.State, run.FinishedAt)
	}
	if after := reviewPilot(test, deps, id); after != before {
		test.Fatalf("rolled back pilot = %+v, want %+v", after, before)
	}
}

func TestFlowReviewAuthorizationAndExpiry(test *testing.T) {
	for _, decision := range []string{"apply", "discard"} {
		test.Run(decision, func(test *testing.T) {
			deps := sampleSizeDependencies(sampleSizePool(test), false)
			endpoint := sampleSizeReviewFlow()
			endpoint.Roles = []string{"pricing-officer"}
			endpoint.Discard = func(context.Context, factory.Env, pilot.State, pilot.Result) error {
				test.Error("Discard ran for a refused or expired decision")
				return nil
			}
			service := startSampleSizeFlow(test, deps, endpoint)
			id, location := seedSampleSizeReview(test, service, deps)
			before := reviewPilot(test, deps, id)
			decideSampleSize(test, service, location, decision, "observer", http.StatusForbidden)
			decideSampleSize(test, service, location, decision, "other-city", http.StatusForbidden)
			decideSampleSize(test, service, strings.Replace(location, "/lisbon/", "/porto/", 1), decision, "other-city", http.StatusNotFound)
			decideSampleSize(test, service, strings.Replace(location, id, "missing", 1), decision, "officer", http.StatusNotFound)
			changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
				run.StateVersion = 2
				return nil
			})
			decideSampleSize(test, service, location, decision, "officer", http.StatusServiceUnavailable)
			if run := sampleSizeRun(test, deps, id); run.State != "ready" || run.StateVersion != 2 {
				test.Fatalf("protected run = %s at version %d, want ready at version 2", run.State, run.StateVersion)
			}
			changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
				run.StateVersion = 1
				return nil
			})
			deps.Clock.(*fake.Clock).Advance(sampleSizeReviewAge + time.Second)
			decideSampleSize(test, service, location, decision, "officer", http.StatusConflict)
			if run := sampleSizeRun(test, deps, id); run.State != "timed_out" || !run.FinishedAt.Equal(deps.Clock.Now()) {
				test.Fatalf("expired run = %s, finished at %s, want timed_out at %s", run.State, run.FinishedAt, deps.Clock.Now())
			}
			if after := reviewPilot(test, deps, ""); after != before {
				test.Fatalf("expired decision left pilot %+v, want %+v", after, before)
			}
		})
	}
}

func TestFlowReviewConcurrentDecisions(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	endpoint := sampleSizeReviewFlow()
	applying, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	endpoint.Apply = func(ctx context.Context, env factory.Env, state pilot.State, result pilot.Result) error {
		close(applying)
		if err := awaitDispatch(ctx, release); err != nil {
			return err
		}
		return pilot.Apply(ctx, env, state, result)
	}
	service := startSampleSizeFlow(test, deps, endpoint)
	id, location := seedSampleSizeReview(test, service, deps)
	applied, discarded := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	go func() { applied <- check.Request(ctx, service, http.MethodPost, location+"/apply", "officer", "") }()
	if err := awaitDispatch(ctx, applying); err != nil {
		test.Fatalf("Apply did not acquire the run: %v", err)
	}
	go func() { discarded <- check.Request(ctx, service, http.MethodPost, location+"/discard", "officer", "") }()
	admin := storetest.Admin(test, pool)
	awaitStatus(test, "discard to wait on the run lock", func() bool {
		var blocked bool
		if err := admin.QueryRow(test.Context(), `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND query LIKE '%FROM public.flow_runs%FOR UPDATE' AND wait_event_type = 'Lock')`).Scan(&blocked); err != nil {
			test.Fatal(err)
		}
		return blocked
	})
	unblock()
	first, second := <-applied, <-discarded
	if first.Code != http.StatusOK || second.Code != http.StatusConflict {
		test.Fatalf("concurrent apply = %d %s, discard = %d %s, want 200 and 409", first.Code, first.Body, second.Code, second.Body)
	}
	if run := sampleSizeRun(test, deps, id); run.State != "applied" {
		test.Fatalf("concurrent decisions stored %s, want applied", run.State)
	}
	if row := reviewPilot(test, deps, ""); !row.SampleSize.Valid || row.SampleSize.Int32 != 410 {
		test.Fatalf("concurrent decisions stored sample size %+v, want 410", row.SampleSize)
	}
}

// Apply removes the guard and then writes the pilot. A new submission for the same pilot must wait for it, and not hold the pilot.
func TestFlowReviewApplyDuringSubmission(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	endpoint := sampleSizeReviewFlow()
	applying, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	endpoint.Apply = func(ctx context.Context, env factory.Env, state pilot.State, result pilot.Result) error {
		close(applying)
		if err := awaitDispatch(ctx, release); err != nil {
			return err
		}
		return pilot.Apply(ctx, env, state, result)
	}
	service := startSampleSizeFlow(test, deps, endpoint)
	_, location := seedSampleSizeReview(test, service, deps)
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	applied, submitted := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
	go func() { applied <- check.Request(ctx, service, http.MethodPost, location+"/apply", "officer", "") }()
	if err := awaitDispatch(ctx, applying); err != nil {
		test.Fatalf("Apply did not start: %v", err)
	}
	go func() { submitted <- requestSampleSize(ctx, service, sampleSizeSubmit, "during-apply") }()
	admin := storetest.Admin(test, pool)
	awaitStatus(test, "the submission to wait for the guard", func() bool {
		var blocked bool
		if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND query LIKE '%INTO public.flow_guards%' AND wait_event_type = 'Lock')`).Scan(&blocked); err != nil {
			test.Fatal(err)
		}
		return blocked
	})
	unblock()
	if first, second := <-applied, <-submitted; first.Code != http.StatusOK || second.Code != http.StatusAccepted {
		test.Fatalf("apply = %d %s, submission = %d %s, want 200 and 202", first.Code, first.Body, second.Code, second.Body)
	}
}

func sampleSizeReviewFlow() factory.FlowEndpoint[pilot.Input, pilot.State, pilot.Result] {
	endpoint := sampleSizeFlow()
	endpoint.ReviewMaxAge = sampleSizeReviewAge
	endpoint.ApplyRoute = "POST /cities/{city}/pilot-sample-size-runs/{runId}/apply"
	endpoint.DiscardRoute = "POST /cities/{city}/pilot-sample-size-runs/{runId}/discard"
	endpoint.Apply = pilot.Apply
	return endpoint
}

func seedSampleSizeReview(test *testing.T, service factory.Service, deps platform.Dependencies) (string, string) {
	test.Helper()
	id, location := submitSampleSize(test, service)
	changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
		run.State, run.Result = "ready", []byte(sampleSizeResult)
		run.ExpiresAt = deps.Clock.Now().Add(sampleSizeReviewAge)
		return nil
	})
	return id, location
}

func decideSampleSize(test *testing.T, service factory.Service, location, decision, token string, want int) *httptest.ResponseRecorder {
	test.Helper()
	response := check.Request(test.Context(), service, http.MethodPost, location+"/"+decision, token, "")
	if response.Code != want {
		test.Fatalf("%s %s as %s = %d %s, want %d", decision, location, token, response.Code, response.Body, want)
	}
	return response
}

func reviewPilot(test *testing.T, deps platform.Dependencies, guard string) tables.PricePilot {
	test.Helper()
	ctx := test.Context()
	var row tables.PricePilot
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		holder, err := deps.Flows.GuardRun(ctx, tx, "price_pilots", "central")
		if guard == "" && !errors.Is(err, platform.ErrNotFound) || guard != "" && (err != nil || holder != guard) {
			test.Errorf("pilot guard holder = %q, error = %v, want holder %q", holder, err, guard)
		}
		row, err = tables.PricePilots.Get(ctx, tx, "central")
		return err
	})
	return row
}
