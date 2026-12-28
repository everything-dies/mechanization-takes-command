package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
)

const seedDayRate = `INSERT INTO public.tariffs (tenant, id, name, status, updated_at)
	VALUES ('lisbon', 'day-rate', 'Day', 'draft', now())`

func TestFlowAccessScope(test *testing.T) {
	runtime, _, clock := flowScheduleRuntime(test)
	ctx := test.Context()
	run := seedFlow(test, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), true)
	addFlowRuns(test, runtime, platform.FlowRun{ID: "market", State: flowReady, ExpiresAt: run.ExpiresAt})
	for _, city := range []string{"lisbon", "porto", platform.EveryTenant} {
		read := (featureScope{readOnly: true, everyTenant: city == platform.EveryTenant}).context(ctx)
		if err := runtime.transaction(read, city, func(tx *traced) error {
			env := Env{Tx: tx, Caller: platform.Identity{Tenant: city}}
			flows := env.Flows()
			summary, lookupErr := flows.Lookup(ctx, run.Feature, run.ID)
			page, listErr := flows.List(ctx, run.Feature, platform.FlowRunFilter{Limit: 1})
			guarded, guardErr := flows.IsGuarded(ctx, "tariffs", "day-rate")
			if err := flows.Retire(ctx, run.Feature, run.ID); !errors.Is(err, platform.ErrRejected) {
				test.Errorf("read-only Retire returned %v", err)
			}
			if city == platform.EveryTenant {
				for _, err := range []error{lookupErr, listErr, guardErr} {
					if !errors.Is(err, platform.ErrRejected) {
						test.Errorf("regional flow access returned %v", err)
					}
				}
				return nil
			}
			if listErr != nil || guardErr != nil {
				return errors.Join(listErr, guardErr)
			}
			if city == "porto" {
				if !errors.Is(lookupErr, platform.ErrNotFound) || len(page) != 0 || guarded {
					test.Errorf("other city lookup = %v, page = %v, guarded = %t", lookupErr, page, guarded)
				}
				return nil
			}
			if lookupErr != nil || !guarded || summary.ID != run.ID || summary.State != run.State || len(page) != 1 || page[0] != summary {
				test.Errorf("lookup = %+v, %v, first page = %+v, guarded = %t", summary, lookupErr, page, guarded)
			}
			for filter, want := range map[platform.FlowRunFilter]string{
				{AfterID: run.ID}: "market", {State: flowRunning}: run.ID,
			} {
				got, err := flows.List(ctx, run.Feature, filter)
				if err != nil || len(got) != 1 || got[0].ID != want {
					test.Errorf("List(%+v) returned %v, %v", filter, got, err)
				}
			}
			env.Caller.Tenant = "porto"
			if _, err := env.Flows().Lookup(ctx, run.Feature, run.ID); !errors.Is(err, platform.ErrRejected) {
				test.Errorf("mismatched caller lookup = %v", err)
			}
			return nil
		}); err != nil {
			test.Fatal(err)
		}
	}
}

func TestFlowInputGuardAndRetirement(test *testing.T) {
	ctx := test.Context()
	pool := storetest.New(test, seedDayRate)
	deps := platform.Dependencies{Clock: fake.NewClock(), Logger: &fake.Logger{}, Store: postgres.New(pool), Flows: postgres.Flows{},
		Tokens: fake.Tokens{"editor": {UserID: "ana", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}}}}
	runtime := New(deps)
	type input struct{ ID string }
	endpoint := FlowEndpoint[input, string, int]{
		Name: flowTestFeature, Route: "POST /reviews", StatusRoute: "GET /reviews/{runId}", Permission: "write",
		Mode: "callback", CallbackRoute: "POST /reviews/{runId}/complete", CallbackAuth: FlowCallbackAuth{Partner: "garage", MaxSkew: time.Minute},
		MaxAge: time.Hour, Retain: time.Hour, StateVersion: 1,
		Validate: func(input) error { return nil }, Authorize: func(platform.Identity, input) error { return nil },
		Same: func(in input) any { return in }, GuardRow: "tariffs", GuardKey: func(in input) string { return in.ID },
		Begin:    func(_ context.Context, _ Env, _ string, in input) (string, error) { return in.ID, nil },
		Complete: DecodeFlowCallback(func(context.Context, Env, string, int) (int, error) { return 1, nil }),
	}
	service := Service{mux: http.NewServeMux()}
	if err := ServeFlow(runtime, &service, endpoint); err != nil {
		test.Fatal(err)
	}
	if err := Serve(runtime, &service, Endpoint[input, struct{}, struct{}]{
		Name: "retire-review", Route: "DELETE /reviews/{runId}", Permission: "write",
		Bind:     func(in *input, request *http.Request) error { in.ID = request.PathValue("runId"); return nil },
		Validate: func(input) error { return nil }, Authorize: func(platform.Identity, struct{}, input) error { return nil },
		Steps: func(ctx context.Context, env Env, _ struct{}, in input) (struct{}, error) {
			return struct{}{}, env.Flows().Retire(ctx, flowTestFeature, in.ID)
		},
	}); err != nil {
		test.Fatal(err)
	}
	active, _, err := activateFeatures(ctx, deps, service.features)
	if err != nil {
		test.Fatal(err)
	}
	send := func(method, path, body, key string) *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer editor")
		request.Header.Set("Idempotency-Key", key)
		answer := httptest.NewRecorder()
		active.mux.ServeHTTP(answer, request)
		return answer
	}
	for id, want := range map[string]int{" ": http.StatusBadRequest, "missing": http.StatusNotFound} {
		if got := send(http.MethodPost, "/reviews", fmt.Sprintf(`{"id":%q}`, id), "invalid"); got.Code != want {
			test.Fatalf("submit %q = %d %s", id, got.Code, got.Body)
		}
	}
	const body = `{"id":"day-rate"}`
	answers := make(chan *httptest.ResponseRecorder, 2)
	for _, key := range []string{"first", "second"} {
		go func() { answers <- send(http.MethodPost, "/reviews", body, key) }()
	}
	accepted, conflict := <-answers, <-answers
	if accepted.Code == http.StatusConflict {
		accepted, conflict = conflict, accepted
	}
	if accepted.Code != http.StatusAccepted || conflict.Code != http.StatusConflict || !strings.Contains(conflict.Body.String(), "guarded") {
		test.Fatalf("concurrent submissions = %d %s and %d %s", accepted.Code, accepted.Body, conflict.Code, conflict.Body)
	}
	var status platform.Status
	if err := json.Unmarshal(accepted.Body.Bytes(), &status); err != nil {
		test.Fatal(err)
	}
	location := accepted.Header().Get("Location")
	check := func(method string, want int) {
		test.Helper()
		if got := send(method, location, "", ""); got.Code != want {
			test.Fatalf("%s %s = %d %s, want %d", method, location, got.Code, got.Body, want)
		}
	}
	check(http.MethodDelete, http.StatusConflict)
	check(http.MethodGet, http.StatusOK)
	run := platform.FlowRun{ID: status.ID, Feature: endpoint.Name, Tenant: "lisbon"}
	key := readFlow(test, runtime, run, true).RequestKey
	if err := fireTestFlow(test, runtime, run, flowComplete, nil); err != nil {
		test.Fatal(err)
	}
	read := (featureScope{readOnly: true}).context(ctx)
	if err := runtime.transaction(read, run.Tenant, func(tx *traced) error {
		flows := (Env{Tx: tx, Caller: platform.Identity{Tenant: run.Tenant}}).Flows()
		if held, err := flows.IsGuarded(ctx, "tariffs", "day-rate"); held || err != nil {
			test.Errorf("guard after completion = %t, %v", held, err)
		}
		return flows.Retire(ctx, endpoint.Name, run.ID)
	}); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("read-only retirement = %v", err)
	}
	if err := runtime.transaction(ctx, "porto", func(tx *traced) error {
		flows := (Env{Tx: tx, Caller: platform.Identity{Tenant: "porto"}}).Flows()
		return flows.Retire(ctx, endpoint.Name, run.ID)
	}); !errors.Is(err, platform.ErrNotFound) {
		test.Fatalf("cross-city retirement = %v", err)
	}
	check(http.MethodDelete, http.StatusOK)
	check(http.MethodGet, http.StatusNotFound)
	check(http.MethodDelete, http.StatusNotFound)
	if _, err := runtime.findFlowTenant(ctx, endpoint.Name, run.ID); !errors.Is(err, platform.ErrNotFound) {
		test.Fatalf("retired run mapping = %v", err)
	}
	if got := send(http.MethodPost, "/reviews", body, key); got.Code != http.StatusAccepted || got.Header().Get("Location") == location {
		test.Fatalf("resubmission = %d %s, want a new run", got.Code, got.Body)
	}
}

func TestFlowTerminalMirror(test *testing.T) {
	for _, state := range []string{flowFailed, flowTimedOut} {
		test.Run(state, func(test *testing.T) {
			ctx, clock := test.Context(), fake.NewClock()
			runtime := New(platform.Dependencies{Clock: clock, Store: postgres.New(storetest.New(test, seedDayRate)), Flows: postgres.Flows{}})
			endpoint := flowScheduleEndpoint()
			trigger, expiry := flowDispatchFailed, clock.Now().Add(time.Hour)
			if state == flowTimedOut {
				trigger, expiry = flowExpire, clock.Now()
			}
			run := seedFlow(test, runtime, flowPending, 1, `"day-rate"`, expiry, true)
			calls := 0
			endpoint.OnTerminal = func(ctx context.Context, env Env, summary platform.FlowRunSummary, id string) error {
				calls++
				if summary.State != state || summary.ID != run.ID || summary.FinishedAt.IsZero() || id != "day-rate" {
					test.Errorf("OnTerminal received %+v and %q", summary, id)
				}
				if held, err := env.Flows().IsGuarded(ctx, "tariffs", id); err != nil || held {
					test.Errorf("guard inside hook = %t, %v", held, err)
				}
				row, err := tables.Tariffs.Get(ctx, env.Tx, id)
				if err != nil {
					return err
				}
				row.Status = "retired"
				if _, err := tables.Tariffs.Put(ctx, env.Tx, row, row.Version); err != nil {
					return err
				}
				if calls == 1 {
					return platform.ErrConflict
				}
				return nil
			}
			for attempt, want := range []string{"draft", "retired"} {
				worked, err := endpoint.changeFlow(ctx, runtime, run, trigger, nil, nil)
				if attempt == 0 && (worked || !errors.Is(err, platform.ErrConflict)) || attempt == 1 && (!worked || err != nil) {
					test.Fatalf("attempt %d = %t, %v", attempt, worked, err)
				}
				saved := readFlow(test, runtime, run, attempt == 0)
				if attempt == 0 && saved.State != run.State || attempt == 1 && saved.State != state {
					test.Fatalf("attempt %d saved %s", attempt, saved.State)
				}
				if err := runtime.transaction(ctx, run.Tenant, func(tx *traced) error {
					row, err := tables.Tariffs.Get(ctx, tx, "day-rate")
					if err == nil && row.Status != want {
						test.Errorf("mirror = %s, want %s", row.Status, want)
					}
					return err
				}); err != nil {
					test.Fatal(err)
				}
			}
		})
	}
}
