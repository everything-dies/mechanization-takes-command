package factory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
)

func TestDenyAgentsBlocksClinicalRoute(t *testing.T) {
	audit := &fake.AccessAuditor{}
	deps := platform.Dependencies{Store: &benchNoDBStore{}, Clock: fake.NewClock(), Logger: &fake.Logger{}, AccessAuditor: audit,
		Tokens: fake.Tokens{"human": {UserID: "alice", Tenant: "lisbon"}, "agent": {AgentID: "bot"}},
		Agents: fake.NewAgents(platform.AgentCredentials{ID: "bot", OwnerID: "alice", Tenant: "lisbon", Active: true})}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, string]{Name: "clinical", Route: "GET /clinical", ReadOnly: true, DenyAgents: true,
			Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(context.Context, Env, struct{}, struct{}) (string, error) { return "payload", nil }})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)
	for _, tc := range []struct {
		token  string
		status int
	}{{"agent", 403}, {"human", 200}} {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/clinical", nil)
		request.Header.Set("Authorization", "Bearer "+tc.token)
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		if response.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.token, response.Code, response.Body)
		}
	}
	events := audit.Recorded()
	if len(events) != 1 || events[0].Decision != "deny" || events[0].AgentID != "bot" {
		t.Fatalf("events = %+v", events)
	}
}

func TestAccessAuditMandatoryFailClosed(t *testing.T) {
	audit := &fake.AccessAuditor{FailNext: errors.New("unavailable")}
	runtime := New(platform.Dependencies{AccessAuditor: audit})
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/clinical", nil)
	err := runtime.enforceAccess(t.Context(), platform.Identity{UserID: "alice"}, "clinical", request, false, false, nil, true, true, false, 0)
	if !errors.Is(err, platform.ErrUnavailable) {
		t.Fatalf("error = %v", err)
	}
}

func TestProblem(t *testing.T) {
	response := httptest.NewRecorder()
	Fail(response, ProblemError{Status: http.StatusConflict, Code: "stale", Message: "changed", Field: "version", CurrentVersion: 4, NextAction: "refresh"})
	if response.Code != http.StatusConflict || response.Body.String() != "{\"error\":\"changed\",\"code\":\"stale\",\"field\":\"version\",\"currentVersion\":4,\"nextAction\":\"refresh\"}\n" {
		t.Fatalf("response = %d %s", response.Code, response.Body)
	}
}

func TestCheckAccessAndReplayRevocation(t *testing.T) {
	store := newPostgresStore(t)
	auditor := &fake.AccessAuditor{}
	allowed := true
	deps := platform.Dependencies{Store: store, Clock: fake.NewClock(), Logger: &fake.Logger{}, AccessAuditor: auditor,
		Tokens: fake.Tokens{"user": {Tenant: "lisbon", UserID: "alice"}}}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, string]{Name: "approval", Route: "POST /approval", Idempotent: true,
			Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			CheckAccess: func(context.Context, ReadEnv, platform.Identity, AccessRequest) (AccessDecision, error) {
				return AccessDecision{Allowed: allowed}, nil
			},
			Steps: func(context.Context, Env, struct{}, struct{}) (string, error) { return "approved", nil }})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)
	first := tenantRequest(t, service, http.MethodPost, "/approval", "user")
	if first.Code != http.StatusOK {
		t.Fatalf("first = %d %s", first.Code, first.Body)
	}
	allowed = false
	replay := tenantRequest(t, service, http.MethodPost, "/approval", "user")
	if replay.Code != http.StatusForbidden {
		t.Fatalf("replay = %d %s", replay.Code, replay.Body)
	}
	events := auditor.Recorded()
	if len(events) < 2 || events[len(events)-1].Decision != "deny" {
		t.Fatalf("events = %+v", events)
	}
}

func TestFlowStatusCheckAccess(t *testing.T) {
	runtime, _, clock := flowScheduleRuntime(t)
	runtime.Deps.Tokens = fake.Tokens{"reader": {UserID: "alice", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}}}
	run := seedFlow(t, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), false)
	allowed := true
	endpoint := flowScheduleEndpoint()
	endpoint.CheckAccess = func(context.Context, ReadEnv, platform.Identity, AccessRequest) (AccessDecision, error) {
		return AccessDecision{Allowed: allowed}, nil
	}
	send := func() int {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reviews/"+run.ID, nil)
		request.SetPathValue("city", "lisbon")
		request.SetPathValue("runId", run.ID)
		request.Header.Set("Authorization", "Bearer reader")
		response := httptest.NewRecorder()
		var caller platform.Identity
		return endpoint.status(runtime, response, request, &caller)
	}
	if status := send(); status != http.StatusOK {
		t.Fatalf("initial status = %d", status)
	}
	allowed = false
	if status := send(); status != http.StatusForbidden {
		t.Fatalf("revoked status = %d", status)
	}
}

type accessTestFlows struct {
	platform.Flows
	run platform.FlowRun
}

func (flows accessTestFlows) Lookup(context.Context, platform.Tx, string, string) (platform.FlowRun, error) {
	return flows.run, nil
}
func (flows accessTestFlows) Lock(context.Context, platform.Tx, string, string) (platform.FlowRun, error) {
	return platform.FlowRun{}, platform.ErrUnavailable
}

type accessTestJobs struct{ platform.Jobs }

func (accessTestJobs) State(context.Context, platform.Tx, platform.JobRef) (platform.JobState, error) {
	return platform.JobState{State: "running", Attempts: 1}, nil
}

func TestFlowPreDispatchRevalidateStopsFiling(t *testing.T) {
	clock := fake.NewClock()
	auditor := &fake.AccessAuditor{}
	job := platform.JobRef{ID: 1, Queue: "filing"}
	run := platform.FlowRun{ID: "one", Tenant: "lisbon", Region: "west", Job: job, State: flowPending, StateVersion: 1, StateData: []byte(`"filing"`), ExpiresAt: clock.Now().Add(time.Hour)}
	runtime := New(platform.Dependencies{Deployment: platform.Deployment{Region: "west"}, Store: &benchNoDBStore{}, Clock: clock, Flows: accessTestFlows{run: run}, Jobs: accessTestJobs{}, AccessAuditor: auditor})
	calls := 0
	endpoint := FlowEndpoint[struct{}, string, int]{Name: "filing", StateVersion: 1, Timeout: time.Second,
		Revalidate: func(context.Context, ReadEnv, string) (AccessDecision, error) {
			return AccessDecision{Allowed: false}, nil
		},
		Dispatch: func(context.Context, string, *string) error { calls++; return nil }}
	_ = endpoint.runDispatch(t.Context(), runtime, job, "lisbon", run.ID, 1)
	events := auditor.Recorded()
	if calls != 0 || len(events) != 1 || events[0].Decision != "deny" {
		t.Fatalf("calls %d events %+v", calls, events)
	}
}

func TestDelegatedAccess(t *testing.T) {
	caller := platform.Identity{UserID: "alice", Delegation: &platform.Delegation{ImpersonatorID: "bob"}}
	if !caller.IsDelegated() || caller.Principal() != "delegate:bob as alice" || (platform.Identity{UserID: "alice"}).IsDelegated() || (platform.Identity{UserID: "alice"}).Principal() != "alice" {
		t.Fatal("incorrect delegation attribution")
	}
	for _, tc := range []struct {
		name, method              string
		denyDelegated, denyAgents bool
		denied                    bool
	}{
		{"read", http.MethodGet, false, false, false},
		{"write", http.MethodPost, false, false, true},
		{"restricted", http.MethodGet, true, false, true},
		{"agents", http.MethodGet, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			audit := &fake.AccessAuditor{}
			runtime := New(platform.Dependencies{Clock: fake.NewClock(), AccessAuditor: audit})
			request := httptest.NewRequestWithContext(t.Context(), tc.method, "/clinical", nil)
			err := runtime.enforceAccess(t.Context(), caller, "clinical", request, tc.denyAgents, tc.denyDelegated, nil, false, false, false, 0)
			events := audit.Recorded()
			want := "allow"
			if tc.denied {
				want = "deny"
				response := httptest.NewRecorder()
				Fail(response, err)
				if response.Code != http.StatusForbidden {
					t.Fatalf("status %d: %v", response.Code, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if len(events) != 1 || events[0].Decision != want || events[0].Actor != caller.Principal() {
				t.Fatalf("events = %+v", events)
			}
		})
	}
}

func TestDelegatedAuthorizationDenialIsAudited(t *testing.T) {
	audit := &fake.AccessAuditor{}
	runtime := New(platform.Dependencies{Clock: fake.NewClock(), AccessAuditor: audit, Tokens: fake.Tokens{"delegate": {UserID: "alice", Delegation: &platform.Delegation{ImpersonatorID: "bob"}}}})
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/clinical", nil)
	request.Header.Set("Authorization", "Bearer delegate")
	var caller platform.Identity
	err := runtime.routeCallerWithAuth(httptest.NewRecorder(), request, 0, 0, []string{"doctor"}, TenantSource{}, "", &caller, "clinical")
	events := audit.Recorded()
	if err == nil || len(events) != 1 || events[0].Decision != "deny" || events[0].Actor != "delegate:bob as alice" {
		t.Fatalf("error %v, events %+v", err, events)
	}
}

func TestMFAStepUp(t *testing.T) {
	clock := fake.NewClock()
	audit := &fake.AccessAuditor{}
	runtime := New(platform.Dependencies{Clock: clock, AccessAuditor: audit})
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/clinical", nil)
	for _, tc := range []struct {
		name    string
		caller  platform.Identity
		require bool
		age     time.Duration
		denied  bool
	}{
		{"otp", platform.Identity{AuthMethods: []string{"pwd", "otp"}}, true, 0, false},
		{"password", platform.Identity{AuthMethods: []string{"pwd"}}, true, 0, true},
		{"fresh", platform.Identity{AuthTime: clock.Now().Add(-time.Minute)}, false, time.Hour, false},
		{"stale", platform.Identity{AuthTime: clock.Now().Add(-2 * time.Hour)}, false, time.Hour, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(audit.Recorded())
			err := runtime.enforceAccess(t.Context(), tc.caller, "clinical", request, false, false, nil, false, false, tc.require, tc.age)
			if !tc.denied {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			response := httptest.NewRecorder()
			Fail(response, err)
			var problem struct {
				Code       string `json:"code"`
				NextAction string `json:"nextAction"`
			}
			if json.Unmarshal(response.Body.Bytes(), &problem) != nil || response.Code != http.StatusForbidden || problem.Code != "step_up_required" || problem.NextAction != "step_up_mfa" {
				t.Fatalf("response %d %s", response.Code, response.Body)
			}
			events := audit.Recorded()
			if len(events) != before+1 || events[before].Decision != "deny" || events[before].Policy != "mfa" || events[before].SafeMeta["reasonCode"] != "step_up_required" {
				t.Fatalf("events %+v", events)
			}
		})
	}
}

func TestMFAReplay(t *testing.T) {
	store := newPostgresStore(t)
	clock := fake.NewClock()
	audit := &fake.AccessAuditor{}
	runtime := New(platform.Dependencies{Store: store, Clock: clock, AccessAuditor: audit})
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/clinical", nil)
	for _, tc := range []struct {
		name    string
		require bool
		age     time.Duration
		caller  platform.Identity
	}{
		{"mfa", true, 0, platform.Identity{UserID: "alice", Tenant: "lisbon", AuthMethods: []string{"pwd"}}},
		{"age", false, time.Hour, platform.Identity{UserID: "alice", Tenant: "lisbon", AuthTime: clock.Now().Add(-2 * time.Hour)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			work := func(platform.Tx) (int, any, error) { calls++; return http.StatusOK, "ok", nil }
			good := platform.Identity{UserID: "alice", Tenant: "lisbon", AuthMethods: []string{"otp"}, AuthTime: clock.Now()}
			_, _, err := runtime.onceWithAccess(t.Context(), good, tc.name, "key", "same", work, request, nil, false, false, false, false, tc.require, tc.age)
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = runtime.onceWithAccess(t.Context(), tc.caller, tc.name, "key", "same", work, request, nil, false, false, false, false, tc.require, tc.age)
			var problem ProblemError
			if !errors.As(err, &problem) || problem.Code != "step_up_required" || calls != 1 {
				t.Fatalf("error %v, work calls %d", err, calls)
			}
		})
	}
}

func TestMFAEndpoint(t *testing.T) {
	clock := fake.NewClock()
	audit := &fake.AccessAuditor{}
	deps := platform.Dependencies{Store: &benchNoDBStore{}, Clock: clock, Logger: &fake.Logger{}, AccessAuditor: audit,
		Tokens: fake.Tokens{"strong": {UserID: "alice", Tenant: "lisbon", AuthMethods: []string{"pwd", "otp"}, AuthTime: clock.Now()}, "weak": {UserID: "alice", Tenant: "lisbon", AuthMethods: []string{"pwd"}, AuthTime: clock.Now()}, "stale": {UserID: "alice", Tenant: "lisbon", AuthMethods: []string{"otp"}, AuthTime: clock.Now().Add(-2 * time.Hour)}}}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, string]{Name: "clinical", Route: "GET /clinical", ReadOnly: true, RequireMFA: true, MaxAuthAge: time.Hour,
			Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil }, Steps: func(context.Context, Env, struct{}, struct{}) (string, error) { return "ok", nil }})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)
	for _, tc := range []struct {
		token  string
		status int
	}{{"strong", 200}, {"weak", 403}, {"stale", 403}} {
		response := tenantRequest(t, service, http.MethodGet, "/clinical", tc.token)
		if response.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.token, response.Code, response.Body)
		}
		if tc.status == 403 {
			var problem struct {
				Code       string `json:"code"`
				NextAction string `json:"nextAction"`
			}
			if json.Unmarshal(response.Body.Bytes(), &problem) != nil || problem.Code != "step_up_required" || problem.NextAction != "step_up_mfa" {
				t.Fatalf("%s: %s", tc.token, response.Body)
			}
		}
	}
	if events := audit.Recorded(); len(events) != 2 || events[0].Policy != "mfa" || events[1].Policy != "mfa" {
		t.Fatalf("events %+v", events)
	}
}
