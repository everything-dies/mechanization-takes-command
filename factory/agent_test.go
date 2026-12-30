package factory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestAgentScopeAndRevocation(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meter.Shutdown(context.Background()) })
	grants := map[string][]string{"lisbon": {"read"}}
	agent := platform.AgentCredentials{ID: "pricing-bot", OwnerID: "alice", Tenant: "lisbon", Roles: []string{"reader"}, Grants: grants, Features: []string{"show-item"}, Active: true}
	sibling := agent
	sibling.ID = "audit-bot"
	agents := fake.NewAgents(agent, sibling, platform.AgentCredentials{ID: "ownerless", Active: true})
	stale := platform.Identity{UserID: "alice", Tenant: "other", Roles: []string{"reader", "writer"}, Grants: map[string][]string{"lisbon": {"write"}, "other": {"write"}}}
	tokens := fake.Tokens{"human": {UserID: "alice", Tenant: "lisbon", Roles: []string{"reader"}, Grants: grants}}
	for _, id := range []string{"pricing-bot", "audit-bot", "ownerless", "missing"} {
		identity := stale
		identity.AgentID = id
		tokens[id] = identity
	}
	deps := platform.Dependencies{Store: &benchNoDBStore{}, Clock: fake.NewClock(), Logger: &fake.Logger{}, Tokens: tokens, Agents: agents, Meter: meter.Meter("test")}
	var activeRuntime *Runtime
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		activeRuntime = runtime
		for _, endpoint := range []struct{ name, route, role, permission string }{
			{"show-item", "GET /show", "reader", "read"},
			{"write-item", "GET /write", "reader", "read"},
			{"show-item", "GET /role", "writer", "read"},
			{"show-item", "GET /grant", "reader", "write"},
		} {
			if err := Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{Name: endpoint.name, Route: endpoint.route, Roles: []string{endpoint.role}, Permission: endpoint.permission, ReadOnly: true,
				Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
				Steps: func(_ context.Context, env Env, _, _ struct{}) (struct{}, error) {
					if env.Caller.AgentID != "" && (env.Caller.Tenant != "lisbon" || env.Caller.OwnerID != "alice") {
						t.Errorf("caller = %+v", env.Caller)
					}
					return struct{}{}, nil
				},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)
	request := func(token, path string, want int) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, req)
		if response.Code != want {
			t.Errorf("%s %s: status = %d, want %d: %s", token, path, response.Code, want, response.Body)
		}
	}
	request("pricing-bot", "/show", 200)
	request("pricing-bot", "/write", 403)
	request("pricing-bot", "/role", 403)
	request("pricing-bot", "/grant", 403)
	request("ownerless", "/show", 403)
	request("missing", "/show", 403)
	agents.Revoke("pricing-bot")
	request("pricing-bot", "/show", 403)
	request("human", "/show", 200)
	request("audit-bot", "/show", 200)
	agents.Restore("pricing-bot")
	request("pricing-bot", "/show", 200)
	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	var count int64
	for _, scope := range metrics.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name == "mtc_agent_revoked_rejections_total" {
				if sum, ok := metric.Data.(metricdata.Sum[int64]); ok {
					for _, point := range sum.DataPoints {
						count += point.Value
					}
				}
			}
		}
	}
	if count != 2 {
		t.Errorf("revoked counter = %d, want 2", count)
	}
	activeRuntime.Deps.Agents = nil
	request("pricing-bot", "/show", 403)
	request("human", "/show", 200)
}

type agentAuditStore struct {
	platform.Store
	messages []platform.Message
}

func (store *agentAuditStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(agentAuditTx{store: store})
}

type agentAuditTx struct {
	platform.Tx
	store *agentAuditStore
}

func (agentAuditTx) Put(string, string, any, int64) (int64, error) { return 1, nil }
func (tx agentAuditTx) Publish(_ string, message platform.Message) error {
	tx.store.messages = append(tx.store.messages, message)
	return nil
}

func TestAgentAudit(t *testing.T) {
	store := &agentAuditStore{}
	deps := platform.Dependencies{Store: store, Clock: fake.NewClock(), Logger: &fake.Logger{}, Tokens: fake.Tokens{"bot": {AgentID: "pricing-bot"}}, Agents: fake.NewAgents(platform.AgentCredentials{ID: "pricing-bot", OwnerID: "alice", Tenant: "lisbon", Active: true})}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, string]{Name: "show-item", Route: "POST /item", Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(_ context.Context, env Env, _, _ struct{}) (string, error) {
				_, err := env.Tx.Put("items", "one", "one", platform.Absent)
				return "one", err
			},
			AuditSettings: AuditSettings{Action: "item.created"}, Audit: func(_ struct{}, _ string) Change { return Change{Subject: "items/one"} },
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	startTestService(t, service)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/item", nil)
	request.Header.Set("Authorization", "Bearer bot")
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", response.Code, response.Body)
	}
	messages := store.messages
	if len(messages) != 1 {
		t.Fatalf("audit messages = %d", len(messages))
	}
	var record auditRecord
	if err := json.Unmarshal(messages[0].Body, &record); err != nil {
		t.Fatal(err)
	}
	if record.Actor != "agent:pricing-bot" || record.AgentID != "pricing-bot" || record.OwnerID != "alice" {
		t.Errorf("audit record = %+v", record)
	}
}
