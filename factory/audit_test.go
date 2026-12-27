package factory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestAuditSnapshotOmitsHiddenColumns(test *testing.T) {
	settings := AuditSettings{Action: "tariff.changed", Hide: []string{"event_surcharge"}}
	row := tables.Tariff{ID: "central", Name: "Central", EventSurcharge: 500}
	snapshot, err := settings.snapshot(row)
	if err != nil {
		test.Fatal(err)
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		test.Fatal(err)
	}
	if strings.Contains(string(data), "event_surcharge") || !strings.Contains(string(data), `"name":"Central"`) {
		test.Fatalf("audit snapshot = %s", data)
	}
}

func TestAuditSkipsWorkWithoutBusinessWrites(test *testing.T) {
	settings := AuditSettings{Action: "tariff-summary.refreshed"}
	tx := &traced{}
	if err := settings.Record(Env{Tx: tx}, "refresh-tariff-summary", Change{Subject: "tariff-summary/active"}); err != nil {
		test.Fatal(err)
	}
}

func TestAuditCommitsOnceAndRollsBack(test *testing.T) {
	for _, scenario := range []struct {
		name          string
		workError     error
		publishError  error
		invalidAnswer bool
		wantStatus    int
		wantCommitted int
	}{
		{name: "committed and repeated", wantStatus: http.StatusOK, wantCommitted: 1},
		{name: "business rollback", workError: platform.ErrRejected, wantStatus: http.StatusUnprocessableEntity},
		{name: "rollback after staging audit", invalidAnswer: true, wantStatus: http.StatusInternalServerError},
		{name: "audit insert failed", publishError: errors.New("audit insert failed"), wantStatus: http.StatusInternalServerError},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			pool := storetest.New(test)
			database := postgres.New(pool)
			deps := platform.Dependencies{Store: database, Clock: fake.NewClock(), Logger: &fake.Logger{}, Region: "west",
				Tokens: fake.Tokens{"officer": {UserID: "officer", Tenant: "lisbon"}}}
			if scenario.publishError != nil {
				deps.Store = publishFailureStore{database, map[string]error{auditTopic: scenario.publishError}}
			}
			service, err := Build(deps, func(runtime *Runtime, service *Service) error {
				return Serve(runtime, service, Endpoint[struct{}, struct{}, any]{
					Name: "create-tariff", Route: "POST /tariffs", Idempotent: true,
					Validate:  func(struct{}) error { return nil },
					Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
					Steps: func(_ context.Context, env Env, _, _ struct{}) (any, error) {
						_, err := env.Tx.Put("draft-tariffs", "central", "Central", platform.Absent)
						if err != nil {
							return "", err
						}
						if scenario.invalidAnswer {
							return make(chan int), nil
						}
						return "central", scenario.workError
					},
					AuditSettings: AuditSettings{Action: "tariff.created", Hide: []string{"internal_note"}},
					Audit: func(_ struct{}, _ any) Change {
						return Change{Subject: "tariffs/central", Detail: map[string]any{"name": "Central", "internal_note": "private"}}
					},
				})
			})
			if err != nil {
				test.Fatal(err)
			}
			startTestService(test, service)

			attempts := 1
			if scenario.wantCommitted != 0 {
				attempts = 2
			}
			var trace string
			for range attempts {
				reply := auditRequest(test, service, http.MethodPost, "/tariffs")
				if reply.Code != scenario.wantStatus {
					test.Fatalf("status = %d, want %d, body = %s", reply.Code, scenario.wantStatus, reply.Body)
				}
				if trace == "" {
					trace = reply.Header().Get(platform.TraceHeader)
				}
			}
			for _, table := range []string{"draft-tariffs", idempotencyTable} {
				if count := documentCount(test, database, "lisbon", table); count != scenario.wantCommitted {
					test.Errorf("%s count = %d, want %d", table, count, scenario.wantCommitted)
				}
			}
			messages := outboxMessages(test, pool, auditTopic)
			if len(messages) != scenario.wantCommitted {
				test.Fatalf("audit records = %d, want %d", len(messages), scenario.wantCommitted)
			}
			if len(messages) == 0 {
				return
			}
			message := messages[0]
			var record auditRecord
			if err := json.Unmarshal(message.Body, &record); err != nil {
				test.Fatal(err)
			}
			if record.ID == "" || record.ID != message.ID || record.Actor != "officer" || record.Tenant != "lisbon" ||
				record.Region != "west" || record.Feature != "create-tariff" || record.Time.IsZero() ||
				record.Action != "tariff.created" || record.Subject != "tariffs/central" || trace == "" || record.TraceID != trace {
				test.Errorf("audit record = %+v, message = %+v", record, message)
			}
			if _, hidden := record.Detail["internal_note"]; hidden || record.Detail["name"] != "Central" {
				test.Errorf("audit detail = %v", record.Detail)
			}
		})
	}
}

func TestAuditRecordsStoredRowAndHidesColumns(test *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodPost} {
		test.Run(method, func(test *testing.T) {
			pool := storetest.New(test, `INSERT INTO public.tariffs (tenant, id, name, status, updated_at, event_surcharge)
				VALUES ('lisbon', 'central', 'Central', 'draft', now(), 500)`)
			deps := platform.Dependencies{Store: postgres.New(pool), Clock: fake.NewClock(), Logger: &fake.Logger{},
				Tokens: fake.Tokens{"officer": {UserID: "officer", Tenant: "lisbon"}}}
			service, err := Build(deps, func(runtime *Runtime, service *Service) error {
				endpoint := Endpoint[struct{}, tables.Tariff, string]{
					Name: "change-tariff", Route: method + " /tariffs/{id}",
					Resource:      &Source{Param: "id", Row: "tariffs"},
					Row:           RowResource(tables.Tariffs, func(row tables.Tariff) (string, int64) { return row.ID, row.Version }),
					Validate:      func(struct{}) error { return nil },
					Authorize:     func(platform.Identity, tables.Tariff, struct{}) error { return nil },
					AuditSettings: AuditSettings{Action: "tariff.changed", Hide: []string{"event_surcharge"}},
				}
				rename := func(_ context.Context, _ Env, row tables.Tariff, _ struct{}) (tables.Tariff, string, error) {
					row.Name = "Central Annex"
					return row, row.Name, nil
				}
				if method == http.MethodPut {
					endpoint.Apply = rename
				} else {
					endpoint.Claim = rename
				}
				return Serve(runtime, service, endpoint)
			})
			if err != nil {
				test.Fatal(err)
			}
			startTestService(test, service)
			if reply := auditRequest(test, service, method, "/tariffs/central"); reply.Code != http.StatusOK {
				test.Fatalf("status = %d, body = %s", reply.Code, reply.Body)
			}
			messages := outboxMessages(test, pool, auditTopic)
			if len(messages) != 1 {
				test.Fatalf("audit records = %d, want 1", len(messages))
			}
			var record auditRecord
			if err := json.Unmarshal(messages[0].Body, &record); err != nil {
				test.Fatal(err)
			}
			if record.Subject != "tariffs/central" || record.Before["name"] != "Central" || record.After["name"] != "Central Annex" ||
				record.Before["version"] != float64(1) || record.After["version"] != float64(2) {
				test.Errorf("audit row snapshots = %+v", record)
			}
			for _, row := range []map[string]any{record.Before, record.After} {
				if _, exists := row["event_surcharge"]; exists {
					test.Errorf("audit row exposed the hidden column: %v", row)
				}
			}
		})
	}
}

func auditRequest(test *testing.T, service Service, method, path string) *httptest.ResponseRecorder {
	test.Helper()
	request := httptest.NewRequestWithContext(test.Context(), method, path, nil)
	request.Header.Set("Authorization", "Bearer officer")
	request.Header.Set("Idempotency-Key", "audit-test")
	request.Header.Set("If-Match", `"1"`)
	reply := httptest.NewRecorder()
	service.HTTP.ServeHTTP(reply, request)
	return reply
}

func TestAuditOfEachKind(test *testing.T) {
	test.Run("http", TestAuditCommitsOnceAndRollsBack)
	for _, kind := range []string{"saga", "consumer", "projection", "schedule"} {
		test.Run(kind, func(test *testing.T) {
			test.Run("commit", func(test *testing.T) { testWorkAudit(test, kind, nil) })
			test.Run("rollback", func(test *testing.T) { testWorkAudit(test, kind, errors.New("audit insert failed")) })
		})
	}
}

func testWorkAudit(test *testing.T, kind string, failure error) {
	test.Helper()
	pool := storetest.New(test)
	database := postgres.New(pool)
	feature := "update-tariff-" + kind
	const topic = "tariff.changed"
	settings := AuditSettings{Action: "tariff.changed"}
	change := Change{Subject: "tariffs/central"}
	deps := platform.Dependencies{
		// The wrapper hides the attempt store, so a pull consumer needs no cleanup job here.
		Store: publishFailureStore{database, map[string]error{auditTopic: failure}},
		Clock: fake.NewClock(), Logger: &fake.Logger{}, Queue: &fake.Queue{Topics: map[string]bool{topic: true}},
		Tokens: fake.Tokens{"officer": {UserID: "officer", Tenant: "lisbon"}},
		Tenants: scheduleListFunc(func(_ context.Context, after string, _ int) ([]string, error) {
			if after == "" {
				return []string{"lisbon"}, nil
			}
			return nil, nil
		}),
	}
	write := func(env Env) error {
		_, err := env.Tx.Put("draft-tariffs", "central", "Central", platform.Absent)
		return err
	}
	audit := func(struct{}) Change { return change }
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		switch kind {
		case "saga":
			return ServeSaga(runtime, service, SagaEndpoint[struct{}, struct{}, struct{}]{
				Name: feature, Route: "POST /tariffs", Deadline: time.Second,
				Validate:  func(struct{}) error { return nil },
				Authorize: func(platform.Identity, struct{}) error { return nil },
				Begin:     func(platform.Identity, struct{}) struct{} { return struct{}{} },
				Steps:     []Step[struct{}]{{Name: "prepare", Do: func(context.Context, *struct{}) error { return nil }}},
				Finish: func(_ context.Context, env Env, _ string, _ struct{}) (struct{}, error) {
					return struct{}{}, write(env)
				},
				AuditSettings: settings, Audit: func(_ struct{}, output struct{}) Change { return audit(output) },
			})
		case "consumer":
			return Subscribe(runtime, service, Subscriber[struct{}]{
				Name: feature, Topic: topic, Attempts: 3, Identify: func(struct{}) string { return "central" },
				Handle:        func(_ context.Context, env Env, _ struct{}) error { return write(env) },
				AuditSettings: settings, Audit: audit,
			})
		case "projection":
			return Follow(runtime, service, Projection[struct{}, string]{
				Name: feature, Topic: topic, View: "tariff-summary", Attempts: 3,
				Order:         func(struct{}) (string, int64) { return "central", 1 },
				Project:       func(string, struct{}) (string, error) { return "Central", nil },
				AuditSettings: settings, Audit: audit,
			})
		default:
			return RegisterSchedule(runtime, service, ScheduleTask{
				Name: feature, Trigger: "startup", Scope: "tenant", Task: "run", Deadline: time.Second,
				Run: func(_ context.Context, env Env, _ Tick) error {
					if err := write(env); err != nil {
						return err
					}
					return settings.Record(env, feature, change)
				},
			})
		}
	})
	if err != nil {
		test.Fatal(err)
	}
	actor := "system:" + feature
	if kind == "schedule" && failure != nil {
		if err := service.Start(test.Context()); !errors.Is(err, failure) {
			test.Fatalf("schedule startup returned %v, want %v", err, failure)
		}
	} else {
		startTestService(test, service)
		switch kind {
		case "saga":
			actor = "officer"
			want := http.StatusCreated
			if failure != nil {
				want = http.StatusInternalServerError
			}
			if reply := auditRequest(test, service, http.MethodPost, "/tariffs"); reply.Code != want {
				test.Fatalf("saga status = %d, want %d, body = %s", reply.Code, want, reply.Body)
			}
		case "consumer", "projection":
			err := service.Subscriptions[topic].Handler(test.Context(), platform.Message{
				ID: "central", Tenant: "lisbon", Topic: topic, Attempt: 1, Body: json.RawMessage("{}"),
			})
			if !errors.Is(err, failure) {
				test.Fatalf("%s delivery returned %v, want %v", kind, err, failure)
			}
		}
	}
	messages := outboxMessages(test, pool, auditTopic)
	if failure != nil {
		if len(messages) != 0 {
			test.Fatalf("rolled-back %s staged %d audit records, want 0", kind, len(messages))
		}
		return
	}
	if len(messages) != 1 {
		test.Fatalf("committed %s staged %d audit records, want 1", kind, len(messages))
	}
	var record auditRecord
	if err := json.Unmarshal(messages[0].Body, &record); err != nil {
		test.Fatal(err)
	}
	if record.Actor != actor || record.Feature != feature || record.Action != settings.Action || record.Subject != change.Subject || record.Tenant != "lisbon" {
		test.Fatalf("%s audit = %+v, want actor %s, feature %s, action %s, subject %s and city lisbon",
			kind, record, actor, feature, settings.Action, change.Subject)
	}
}
