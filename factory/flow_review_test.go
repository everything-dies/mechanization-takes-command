package factory

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
)

type reviewFlows struct {
	platform.Flows
	run platform.FlowRun
}

func (f *reviewFlows) Lock(context.Context, platform.Tx, string, string) (platform.FlowRun, error) {
	return f.run, nil
}
func (f *reviewFlows) Lookup(context.Context, platform.Tx, string, string) (platform.FlowRun, error) {
	return f.run, nil
}
func (f *reviewFlows) Save(_ context.Context, _ platform.Tx, run platform.FlowRun) error {
	f.run = run
	return nil
}
func (f *reviewFlows) RemoveGuard(context.Context, platform.Tx, string) (int64, error) { return 0, nil }

func TestFourEyesReview(t *testing.T) {
	for _, tc := range []struct {
		name, token, trigger string
		denyAgents           bool
		want                 int
		decision             string
	}{
		{"initiator", "ana", flowApply, false, 403, "deny"},
		{"owned agent", "agent", flowApply, false, 403, "deny"},
		{"distinct human", "bea", flowApply, false, 200, "allow"},
		{"agent apply", "agent", flowApply, true, 403, "deny"},
		{"agent discard", "agent", flowDiscard, true, 403, "deny"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := fake.NewClock()
			audit := &fake.AccessAuditor{}
			flows := &reviewFlows{run: platform.FlowRun{ID: "one", Principal: "user:ana", Tenant: "lisbon", State: flowReady, StateVersion: 1, StateData: []byte(`"state"`), Result: []byte(`1`), ExpiresAt: clock.Now().Add(time.Hour)}}
			grants := map[string][]string{"lisbon": {"write"}}
			runtime := New(platform.Dependencies{Store: &benchNoDBStore{}, Clock: clock, Flows: flows, AccessAuditor: audit, Tokens: fake.Tokens{"ana": {UserID: "ana", Tenant: "lisbon", Grants: grants}, "bea": {UserID: "bea", Tenant: "lisbon", Grants: grants}, "agent": {AgentID: "bot"}}, Agents: fake.NewAgents(platform.AgentCredentials{ID: "bot", OwnerID: "ana", Tenant: "lisbon", Grants: grants, Active: true})})
			endpoint := FlowEndpoint[struct{}, string, int]{Name: "review", StateVersion: 1, ReviewDistinctApprover: true, ReviewDenyAgents: tc.denyAgents, Tenant: TenantSource{From: "token"}}
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/review/one/"+tc.trigger, nil)
			request.SetPathValue("runId", "one")
			request.Header.Set("Authorization", "Bearer "+tc.token)
			response := httptest.NewRecorder()
			var caller platform.Identity
			status := endpoint.decide(runtime, response, request, &caller, tc.trigger, nil)
			if status != tc.want {
				t.Fatalf("status %d: %s", status, response.Body)
			}
			events := audit.Recorded()
			if len(events) != 1 || events[0].Decision != tc.decision || events[0].Policy != "four-eyes" {
				t.Fatalf("events = %+v", events)
			}
			if tc.decision == "allow" && events[0].GrantRef != "initiator:user:ana" {
				t.Fatalf("event = %+v", events[0])
			}
		})
	}
}

func TestFourEyesAuditFailurePreventsTransition(t *testing.T) {
	clock := fake.NewClock()
	flows := &reviewFlows{run: platform.FlowRun{ID: "one", Principal: "user:ana", Tenant: "lisbon", State: flowReady, StateVersion: 1, StateData: []byte(`"state"`), Result: []byte(`1`), ExpiresAt: clock.Now().Add(time.Hour)}}
	audit := &fake.AccessAuditor{FailNext: errors.New("audit unavailable")}
	grants := map[string][]string{"lisbon": {"write"}}
	runtime := New(platform.Dependencies{Store: &benchNoDBStore{}, Clock: clock, Flows: flows, AccessAuditor: audit, Tokens: fake.Tokens{"bea": {UserID: "bea", Tenant: "lisbon", Grants: grants}}})
	endpoint := FlowEndpoint[struct{}, string, int]{Name: "review", StateVersion: 1, ReviewDistinctApprover: true, Tenant: TenantSource{From: "token"}}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/review/one/apply", nil)
	request.SetPathValue("runId", "one")
	request.Header.Set("Authorization", "Bearer bea")
	var caller platform.Identity
	if status := endpoint.decide(runtime, httptest.NewRecorder(), request, &caller, flowApply, nil); status != http.StatusServiceUnavailable || flows.run.State != flowReady {
		t.Fatalf("status %d, state %s", status, flows.run.State)
	}
}

func TestTrackedPrincipalFormats(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   platform.Identity
		want string
	}{
		{"human", platform.Identity{UserID: "ana"}, "user:ana"},
		{"partner", platform.Identity{Partner: "acme"}, "partner:acme"},
		{"agent", platform.Identity{AgentID: "bot", OwnerID: "ana"}, "agent:bot"},
		{"delegated", platform.Identity{UserID: "ana", Delegation: &platform.Delegation{ImpersonatorID: "ops"}}, "delegate:ops as ana"},
	} {
		if got := trackedPrincipal(tc.id); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
