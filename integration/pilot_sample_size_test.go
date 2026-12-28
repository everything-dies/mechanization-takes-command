package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"golang.org/x/oauth2"
)

const sampleSizeSubmit = "/cities/lisbon/price-pilots/central/sample-size"

func TestPilotSampleSizeSubmissionAndStatus(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	service := check.Start(test, deps, pilot.NewService)
	const body = `{"minimumEffect":0.05}`
	key := [2]string{"Idempotency-Key", "central-size"}
	submit := func(path, token, body string, want int, headers ...[2]string) *httptest.ResponseRecorder {
		test.Helper()
		answer := check.Request(test.Context(), service, http.MethodPost, path, token, body, headers...)
		if answer.Code != want {
			test.Fatalf("submit %s as %s returned %d, want %d: %s", path, token, answer.Code, want, answer.Body)
		}
		return answer
	}
	response := submit(sampleSizeSubmit, "officer", body, http.StatusAccepted, key, [2]string{platform.TraceHeader, "trace-central"})
	accepted := check.Decode[platform.Status](test, response)
	location := response.Header().Get("Location")
	if accepted.ID == "" || accepted.State != "pending" || accepted.ExpiresAt == nil || !accepted.ExpiresAt.Equal(deps.Clock.Now().Add(24*time.Hour)) ||
		location != "/cities/lisbon/pilot-sample-size-runs/"+accepted.ID {
		test.Fatalf("acceptance = %s, location %q, want pending run and its status URL with 24h expiry", response.Body, location)
	}
	replay := submit(sampleSizeSubmit, "officer", `{"minimumEffect":0.050}`, http.StatusAccepted, key)
	if replay.Header().Get("Location") != location || replay.Body.String() != response.Body.String() {
		test.Fatalf("replay = %s, location %q, want %s and %q", replay.Body, replay.Header().Get("Location"), response.Body, location)
	}
	submit(sampleSizeSubmit, "officer", `{"minimumEffect":0.1}`, http.StatusUnprocessableEntity, key)
	submit(strings.Replace(sampleSizeSubmit, "/central/", "/riverside/", 1), "officer", body, http.StatusUnprocessableEntity, key)
	submit(sampleSizeSubmit, "colleague", body, http.StatusConflict, key)
	missing := submit(sampleSizeSubmit, "officer", body, http.StatusBadRequest)
	if message := check.Decode[map[string]string](test, missing)["error"]; message != "Idempotency-Key: is required" {
		test.Fatalf("missing key error = %q, want Idempotency-Key: is required", message)
	}
	ctx := test.Context()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run, err := deps.Flows.Lock(ctx, tx, "pilot-sample-size", accepted.ID)
		if err != nil {
			return err
		}
		var state pilot.State
		if err = json.Unmarshal(run.StateData, &state); err != nil {
			return err
		}
		if run.State != "pending" || run.StateVersion != 1 || state.City != "lisbon" || state.PilotID != "central" || state.MinimumEffect != 0.05 {
			test.Errorf("stored run = %+v, state = %+v, want pending version 1 for Lisbon central pilot with effect 0.05", run, state)
		}
		if run.RequestKey != "central-size" || run.Principal != "user:ana" || run.TraceID != "trace-central" || run.Region != "eu-central" {
			test.Errorf("stored request = key %q, principal %q, trace %q, region %q, want central-size, user:ana, trace-central and eu-central",
				run.RequestKey, run.Principal, run.TraceID, run.Region)
		}
		job, err := deps.Jobs.State(ctx, tx, run.Job)
		if err != nil {
			return err
		}
		if run.Job.Queue != sampleSizeQueue || job.State != "available" || job.MaxAttempts != 3 {
			test.Errorf("dispatch job = %+v, state = %+v, want 3 available attempts on %s", run.Job, job, sampleSizeQueue)
		}
		completeSampleSizeRun(deps, &run)
		return deps.Flows.Save(ctx, tx, run)
	})
	var jobs int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM public.river_job").Scan(&jobs); err != nil || jobs != 1 {
		test.Fatalf("River holds %d jobs after a replay and four refusals, error %v, want 1", jobs, err)
	}
	status := func(path, token string, want int) *httptest.ResponseRecorder {
		test.Helper()
		response := check.Request(ctx, service, http.MethodGet, path, token, "")
		if response.Code != want {
			test.Fatalf("status %s as %s returned %d, want %d: %s", path, token, response.Code, want, response.Body)
		}
		return response
	}
	for _, reader := range []string{"colleague", "other-city"} {
		response := status(location, reader, http.StatusOK)
		answer := check.Decode[platform.Status](test, response)
		fields := check.Decode[map[string]json.RawMessage](test, response)
		var result pilot.Result
		resultError := json.Unmarshal(answer.Result, &result)
		if answer.ID != accepted.ID || answer.State != "completed" || resultError != nil || result.SampleSize != 410 ||
			answer.ExpiresAt == nil || !answer.ExpiresAt.Equal(*accepted.ExpiresAt) || fields["input"] != nil || fields["stateData"] != nil {
			test.Fatalf("status = %s, want only the public status with result and expiry", response.Body)
		}
	}
	status(strings.Replace(location, "/lisbon/", "/porto/", 1), "other-city", http.StatusNotFound)
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run, err := deps.Flows.Lock(ctx, tx, "pilot-sample-size", accepted.ID)
		if err != nil {
			return err
		}
		run.StateVersion = 2
		return deps.Flows.Save(ctx, tx, run)
	})
	status(location, "colleague", http.StatusServiceUnavailable)
}

func TestFlowBeginRollback(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	endpoint := sampleSizeFlow()
	endpoint.Begin = func(_ context.Context, env factory.Env, _ string, input pilot.Input) (pilot.State, error) {
		if _, err := env.Tx.Put("pilot-drafts", input.PilotID, input.MinimumEffect, platform.Absent); err != nil {
			return pilot.State{}, err
		}
		return pilot.State{}, factory.Conflict("pilot is closed")
	}
	service := startSampleSizeFlow(test, deps, endpoint)
	response := check.Request(test.Context(), service, http.MethodPost, sampleSizeSubmit, "officer", `{"minimumEffect":0.05}`,
		[2]string{"Idempotency-Key", "failed-size"})
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "pilot is closed") {
		test.Fatalf("Begin failure = %d: %s, want 409 pilot is closed", response.Code, response.Body)
	}
	var runs, tenants, requests, drafts, guards int
	err := storetest.Admin(test, pool).QueryRow(test.Context(), `SELECT
		(SELECT count(*) FROM public.flow_runs),
		(SELECT count(*) FROM public.flow_run_tenants),
		(SELECT count(*) FROM public.documents WHERE name = $1),
		(SELECT count(*) FROM public.documents WHERE name = 'pilot-drafts'),
		(SELECT count(*) FROM public.flow_guards)`, documents.Idempotency).Scan(&runs, &tenants, &requests, &drafts, &guards)
	if err != nil || runs != 0 || tenants != 0 || requests != 0 || drafts != 0 || guards != 0 {
		test.Fatalf("after failed Begin, runs = %d, city links = %d, idempotency records = %d, drafts = %d, guards = %d, error = %v, want all zero", runs, tenants, requests, drafts, guards, err)
	}
}

func TestFlowSubmissionSettings(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	deps.Credentials = platform.FixedCredentials(&oauth2.Token{AccessToken: "parking-token"})
	deps.Services = map[string]string{"experimentation": "https://experimentation.parking.example"}
	endpoint := sampleSizeFlow()
	endpoint.Roles, endpoint.Allowance = []string{"pricing-officer"}, &factory.Allowance{Rate: 0.001, Burst: 1}
	begin := endpoint.Begin
	endpoint.Begin = func(ctx context.Context, env factory.Env, id string, input pilot.Input) (pilot.State, error) {
		if env.Clock == nil {
			test.Errorf("Begin did not receive the clock")
		}
		return begin(ctx, env, id, input)
	}
	service := startSampleSizeFlow(test, deps, endpoint)
	for _, request := range []struct {
		token, key, path string
		want             int
	}{
		{"observer", "central-observer", sampleSizeSubmit, http.StatusForbidden},
		{"other-city", "central-other", sampleSizeSubmit, http.StatusForbidden},
		{"officer", "central-first", sampleSizeSubmit, http.StatusAccepted},
		{"officer", "central-second", sampleSizeSubmit, http.StatusTooManyRequests},
		{"colleague", "central-third", "/cities/lisbon/price-pilots/riverside/sample-size", http.StatusAccepted},
	} {
		answer := check.Request(test.Context(), service, http.MethodPost, request.path, request.token, `{"minimumEffect":0.05}`,
			[2]string{"Idempotency-Key", request.key})
		if answer.Code != request.want {
			test.Errorf("submission %s of %s = %d, want %d: %s", request.key, request.token, answer.Code, request.want, answer.Body)
		}
	}
}

type sampleEndpoint struct {
	factory.FlowEndpoint[pilot.Input, pilot.State, pilot.Result]
	Dispatch func(context.Context, app.Services, string, *pilot.State) error
	Poll     func(context.Context, app.Services, pilot.State) (factory.PollOutcome[pilot.Result], error)
}

func (endpoint sampleEndpoint) mount(runtime *factory.Runtime, service *factory.Service) error {
	services, err := app.ConfiguredServices(runtime.Deps)
	if err != nil {
		return err
	}
	services.Clock, services.Logger = runtime.Deps.Clock, runtime.Deps.Logger
	services = services.WithPolicies(endpoint.Policies).WithTransient(endpoint.Transient)
	flow := endpoint.FlowEndpoint
	if endpoint.Dispatch != nil {
		flow.Dispatch = func(ctx context.Context, key string, state *pilot.State) error {
			return endpoint.Dispatch(ctx, services, key, state)
		}
	}
	if endpoint.Poll != nil {
		flow.Poll = func(ctx context.Context, state pilot.State) (factory.PollOutcome[pilot.Result], error) {
			return endpoint.Poll(ctx, services, state)
		}
	}
	return factory.ServeFlow(runtime, service, flow)
}

func sampleSizeFlow() sampleEndpoint {
	return sampleEndpoint{Dispatch: pilot.Dispatch, Poll: pilot.Poll, FlowEndpoint: factory.FlowEndpoint[pilot.Input, pilot.State, pilot.Result]{
		Name: "pilot-sample-size", Route: "POST /cities/{city}/price-pilots/{pilotId}/sample-size",
		StatusRoute: "GET /cities/{city}/pilot-sample-size-runs/{runId}", Mode: "poll",
		Tenant: factory.TenantSource{From: "path", Param: "city"}, Permission: "write",
		GuardRow: "price_pilots", GuardParam: "pilotId",
		MaxAge: time.Hour, Retain: time.Hour, StateVersion: 1, Attempts: 1, Timeout: time.Minute, Workers: 1,
		Validate: pilot.Validate, Authorize: pilot.Authorize, Same: pilot.Same,
		Bind: func(input *pilot.Input, request *http.Request) error {
			input.PilotID = request.PathValue("pilotId")
			return nil
		},
		Begin: pilot.Begin,
	}}
}

func startSampleSizeFlow(test *testing.T, deps platform.Dependencies, endpoint sampleEndpoint) factory.Service {
	test.Helper()
	return check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, endpoint.mount)
	})
}

func TestFlowStartRequiresFlows(test *testing.T) {
	service, err := pilot.NewService(platform.Dependencies{})
	if err != nil {
		test.Fatal(err)
	}
	err = service.Start(test.Context())
	if err == nil || !strings.Contains(err.Error(), "Dependencies.Flows") {
		test.Fatalf("Start without Flows = %v, want a missing Flows error", err)
	}
}

func TestExperimentationSampleSizeCalls(test *testing.T) {
	var starts atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sample-size-jobs", func(writer http.ResponseWriter, request *http.Request) {
		var input struct {
			Key, City, PilotID string
			MinimumEffect      float64
		}
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil || input.Key != "central-run" || input.City != "lisbon" ||
			input.PilotID != "central" || input.MinimumEffect != 0.05 {
			test.Errorf("sample-size job request = %+v, error = %v", input, err)
		}
		if starts.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		platform.WriteJSON(writer, http.StatusAccepted, map[string]string{"jobId": "central-job"})
	})
	mux.HandleFunc("GET /sample-size-jobs/central-job", func(writer http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(writer, http.StatusOK, map[string]any{"state": "done", "sampleSize": 410})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	handle, clientError := app.NewExperimentation(server.URL, platform.FixedCredentials(&oauth2.Token{AccessToken: "parking-token"}))
	if clientError != nil {
		test.Fatal(clientError)
	}
	services := app.Services{Experimentation: handle}
	state := pilot.State{City: "lisbon", PilotID: "central", MinimumEffect: 0.05}
	if err := pilot.Dispatch(test.Context(), services, "central-run", &state); !errors.Is(err, platform.ErrUnavailable) || starts.Load() != 1 {
		test.Fatalf("first Dispatch = %v after %d requests, want unavailable after one request", err, starts.Load())
	}
	if err := pilot.Dispatch(test.Context(), services, "central-run", &state); err != nil || state.JobID != "central-job" || starts.Load() != 2 {
		test.Fatalf("second Dispatch = %v, job ID %q after %d requests, want central-job after two requests", err, state.JobID, starts.Load())
	}
	outcome, err := pilot.Poll(test.Context(), services, state)
	if err != nil || outcome.Status != factory.PollDone || outcome.Result.SampleSize != 410 {
		test.Fatalf("Poll = %+v, %v, want done with sample size 410", outcome, err)
	}
}
