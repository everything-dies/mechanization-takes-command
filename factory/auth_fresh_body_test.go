package factory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
)

type clockAdvancingReader struct {
	clock  *fake.Clock
	adv    time.Duration
	r      *strings.Reader
	called bool
}

func (c *clockAdvancingReader) Read(p []byte) (n int, err error) {
	if !c.called {
		c.clock.Advance(c.adv)
		c.called = true
	}
	return c.r.Read(p)
}

type mockFlows struct{}

func (m mockFlows) Insert(ctx context.Context, tx platform.Tx, run platform.FlowRun) error {
	return nil
}
func (m mockFlows) Lookup(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
	return platform.FlowRun{}, nil
}
func (m mockFlows) Lock(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
	return platform.FlowRun{}, nil
}
func (m mockFlows) LockByDelivery(ctx context.Context, tx platform.Tx, feature, deliveryID string) (platform.FlowRun, error) {
	return platform.FlowRun{}, nil
}
func (m mockFlows) Save(ctx context.Context, tx platform.Tx, run platform.FlowRun) error { return nil }
func (m mockFlows) FindTenant(ctx context.Context, tx platform.Tx, feature, region, id string) (string, error) {
	return "", nil
}
func (m mockFlows) LockGuardRow(ctx context.Context, tx platform.Tx, rowTable, rowID string) error {
	return nil
}
func (m mockFlows) InsertGuard(ctx context.Context, tx platform.Tx, guard platform.FlowGuard) error {
	return nil
}
func (m mockFlows) GuardRun(ctx context.Context, tx platform.Tx, rowTable, rowID string) (string, error) {
	return "", nil
}
func (m mockFlows) UnsafeDelete(ctx context.Context, tx platform.Tx, feature, id string) error {
	return nil
}
func (m mockFlows) ListExpired(ctx context.Context, tx platform.Tx, a string, b time.Time, c int, d int, e *platform.FlowRun) ([]platform.FlowRun, error) {
	return nil, nil
}
func (m mockFlows) RemoveGuard(ctx context.Context, tx platform.Tx, runID string) (int64, error) {
	return 0, nil
}
func (m mockFlows) ListOpen(ctx context.Context, tx platform.Tx, feature string, stateVersion, limit int, after *platform.FlowRun) ([]platform.FlowRun, error) {
	return nil, nil
}
func (m mockFlows) PruneEnded(ctx context.Context, tx platform.Tx, feature string, cutoff time.Time, stateVersion int) error {
	return nil
}

type mockJobs struct{}

func (m mockJobs) Insert(ctx context.Context, tx platform.Tx, spec platform.JobSpec) (platform.JobRef, error) {
	return platform.JobRef{}, nil
}
func (m mockJobs) State(ctx context.Context, tx platform.Tx, ref platform.JobRef) (platform.JobState, error) {
	return platform.JobState{}, nil
}
func (m mockJobs) FenceAttempt(ctx context.Context, tx platform.Tx, ref platform.JobRef, attempt int) error {
	return nil
}
func (m mockJobs) Complete(ctx context.Context, tx platform.Tx, ref platform.JobRef) error {
	return nil
}
func (m mockJobs) Start(ctx context.Context) error       { return nil }
func (m mockJobs) Stop(ctx context.Context) error        { return nil }
func (m mockJobs) RetainDiscarded(d time.Duration) error { return nil }

func (m mockJobs) RegisterTracked(queue string, workers int, timeout time.Duration, work func(ctx context.Context, job platform.JobRef, tenant, recordID string, attempt int) error, prune func(context.Context) error) error {
	return nil
}

type mockTenants struct{}

func (m mockTenants) List(ctx context.Context, after string, limit int) ([]string, error) {
	return nil, nil
}

type mockSchedules struct{}

func (m mockSchedules) Decide(ctx context.Context, key platform.ScheduleKey, scheduledAt time.Time, minHold time.Duration, maxHold time.Duration) (platform.TickDecision, error) {
	return platform.TickDecision{}, nil
}
func (m mockSchedules) Check(ctx context.Context, tx platform.Tx, lease platform.Lease) error {
	return nil
}
func (m mockSchedules) Finish(ctx context.Context, lease platform.Lease, outcome string) error {
	return nil
}
func (m mockSchedules) SaveSweepCursor(ctx context.Context, lease platform.Lease, after *string) error {
	return nil
}
func (m mockSchedules) Ticks(ctx context.Context, region string) ([]platform.ScheduleTicks, error) {
	return nil, nil
}

func TestEndpointRechecksAuthFreshnessAfterBodyRead(t *testing.T) {
	clock := fake.NewClock()
	audit := &fake.AccessAuditor{}
	deps := platform.Dependencies{
		Store:         &benchNoDBStore{},
		Clock:         clock,
		Logger:        &fake.Logger{},
		AccessAuditor: audit,
		Flows:         mockFlows{},
		Tokens: fake.Tokens{
			"user1": {UserID: "alice", Tenant: "lisbon", AuthMethods: []string{"pwd", "otp"}, AuthTime: clock.Now(), Grants: map[string][]string{"lisbon": {"write"}}},
		},
	}
	var stepsCalled int
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, string]{
			Name:                 "upload",
			Route:                "POST /upload",
			RequireMFA:           true,
			MaxAuthAge:           5 * time.Minute,
			AccessAuditMandatory: true,
			Validate:             func(struct{}) error { return nil },
			Authorize:            func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(context.Context, Env, struct{}, struct{}) (string, error) {
				stepsCalled++
				return "done", nil
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)

	reqA := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/upload", &clockAdvancingReader{
		clock: clock,
		adv:   4 * time.Minute,
		r:     strings.NewReader(`{}`),
	})
	reqA.Header.Set("Authorization", "Bearer user1")
	reqA.Header.Set("Content-Type", "application/json")
	respA := httptest.NewRecorder()
	service.HTTP.ServeHTTP(respA, reqA)
	if respA.Code != http.StatusOK {
		t.Fatalf("subcase A: %d %s", respA.Code, respA.Body)
	}
	if stepsCalled != 1 {
		t.Fatalf("stepsCalled = %d", stepsCalled)
	}
	events := audit.Recorded()
	for _, e := range events {
		if e.Decision == "deny" {
			t.Fatalf("unexpected deny event in A: %+v", e)
		}
	}
	*audit = fake.AccessAuditor{}
	stepsCalled = 0

	reqB := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/upload", &clockAdvancingReader{
		clock: clock,
		adv:   2 * time.Minute,
		r:     strings.NewReader(`{}`),
	})
	reqB.Header.Set("Authorization", "Bearer user1")
	reqB.Header.Set("Content-Type", "application/json")
	respB := httptest.NewRecorder()
	service.HTTP.ServeHTTP(respB, reqB)
	if respB.Code != http.StatusForbidden {
		t.Fatalf("subcase B: %d %s", respB.Code, respB.Body)
	}
	if stepsCalled != 0 {
		t.Fatalf("stepsCalled = %d", stepsCalled)
	}
	var problem struct {
		Code       string `json:"code"`
		NextAction string `json:"nextAction"`
	}
	if json.Unmarshal(respB.Body.Bytes(), &problem) != nil || problem.Code != "step_up_required" || problem.NextAction != "step_up_mfa" {
		t.Fatalf("subcase B body: %s", respB.Body)
	}
	events = audit.Recorded()
	var denyEvent *platform.AccessAuditEvent
	for _, e := range events {
		if e.Decision == "deny" {
			cpy := e
			denyEvent = &cpy
			break
		}
	}
	if denyEvent == nil {
		t.Fatalf("expected deny audit event in B, got %+v", events)
	}
	if denyEvent.Policy != "mfa" || denyEvent.SafeMeta["reasonCode"] != "step_up_required" {
		t.Fatalf("deny event attributes wrong: %+v", denyEvent)
	}
}

func TestAskRechecksAuthFreshnessAfterBodyRead(t *testing.T) {
	clock := fake.NewClock()
	audit := &fake.AccessAuditor{}
	deps := platform.Dependencies{
		Store:         &benchNoDBStore{},
		Clock:         clock,
		Logger:        &fake.Logger{},
		AccessAuditor: audit,
		Flows:         mockFlows{},
		Tokens: fake.Tokens{
			"user1": {UserID: "alice", Tenant: "lisbon", AuthTime: clock.Now(), Grants: map[string][]string{"lisbon": {"write"}}},
		},
	}
	var askCalled int
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Ask(runtime, service, AskEndpoint[struct{}, string]{
			Name:       "ask_test",
			Route:      "POST /ask_test",
			MaxAuthAge: 5 * time.Minute,
			Validate:   func(struct{}) error { return nil },
			Authorize:  func(platform.Identity, struct{}) error { return nil },
			Ask: func(context.Context, struct{}) (string, error) {
				askCalled++
				return "ok", nil
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ask_test", &clockAdvancingReader{
		clock: clock,
		adv:   6 * time.Minute,
		r:     strings.NewReader(`{}`),
	})
	req.Header.Set("Authorization", "Bearer user1")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "idemp-1")

	resp := httptest.NewRecorder()
	service.HTTP.ServeHTTP(resp, req)
	if resp.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d %s", resp.Code, resp.Body)
	}
	if askCalled != 0 {
		t.Fatalf("askCalled = %d", askCalled)
	}
	var problem struct {
		Code       string `json:"code"`
		NextAction string `json:"nextAction"`
	}
	if json.Unmarshal(resp.Body.Bytes(), &problem) != nil || problem.Code != "step_up_required" || problem.NextAction != "step_up_mfa" {
		t.Fatalf("body: %s", resp.Body)
	}
}

func TestFlowSubmitRechecksAuthFreshnessAfterBodyRead(t *testing.T) {
	clock := fake.NewClock()
	audit := &fake.AccessAuditor{}
	deps := platform.Dependencies{
		Deployment: platform.Deployment{
			Region:    "test",
			Intervals: map[string]time.Duration{"flow_test.sweep": time.Hour, "flow_test.poll": time.Hour},
		},
		Store:         &benchNoDBStore{},
		Clock:         clock,
		Logger:        &fake.Logger{},
		Tenants:       mockTenants{},
		Jobs:          mockJobs{},
		Schedules:     mockSchedules{},
		AccessAuditor: audit,
		Flows:         mockFlows{},
		Tokens: fake.Tokens{
			"user1": {UserID: "alice", Tenant: "lisbon", AuthTime: clock.Now(), Grants: map[string][]string{"lisbon": {"write"}}},
		},
	}
	var beginCalled int
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return ServeFlow(runtime, service, FlowEndpoint[struct{}, string, struct{}]{
			Name:         "flow_test",
			Mode:         "poll",
			Permission:   "write",
			Tenant:       TenantSource{From: "token"},
			MaxAge:       time.Hour,
			Retain:       time.Hour,
			StateVersion: 1,
			Attempts:     1,
			Same:         func(struct{}) any { return nil },
			Dispatch:     func(context.Context, string, *string) error { return nil },
			Timeout:      time.Minute,
			Workers:      1,
			Poll:         func(context.Context, string) (PollOutcome[struct{}], error) { return PollOutcome[struct{}]{}, nil },
			Route:        "POST /flow_test",
			MaxAuthAge:   5 * time.Minute,
			Validate:     func(struct{}) error { return nil },
			Authorize:    func(platform.Identity, struct{}) error { return nil },
			Begin: func(context.Context, Env, string, struct{}) (string, error) {
				beginCalled++
				return "pending", nil
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/flow_test", &clockAdvancingReader{
		clock: clock,
		adv:   6 * time.Minute,
		r:     strings.NewReader(`{}`),
	})
	req.Header.Set("Authorization", "Bearer user1")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "idemp-1")

	resp := httptest.NewRecorder()
	service.HTTP.ServeHTTP(resp, req)
	if resp.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d %s", resp.Code, resp.Body)
	}
	if beginCalled != 0 {
		t.Fatalf("beginCalled = %d", beginCalled)
	}
	var problem struct {
		Code       string `json:"code"`
		NextAction string `json:"nextAction"`
	}
	if json.Unmarshal(resp.Body.Bytes(), &problem) != nil || problem.Code != "step_up_required" || problem.NextAction != "step_up_mfa" {
		t.Fatalf("body: %s", resp.Body)
	}
}
