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

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

type tenantCountingStore struct {
	platform.Store
	transactions int
}

func (database *tenantCountingStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	database.transactions++
	return database.Store.Transaction(ctx, options, work)
}

func tenantRequest(test *testing.T, service Service, method, path, token string) *httptest.ResponseRecorder {
	test.Helper()
	request := httptest.NewRequestWithContext(test.Context(), method, path, strings.NewReader("{}"))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Idempotency-Key", "request")
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	return response
}

func TestPathTenantAndPermissionBeforeStore(test *testing.T) {
	database := &tenantCountingStore{Store: newPostgresStore(test)}
	logger := &fake.Logger{}
	dependencies := platform.Dependencies{Store: database, Logger: logger, Clock: fake.NewClock(), Tokens: fake.Tokens{
		"reader": {Tenant: "portugal", Grants: map[string][]string{"lisbon": {"read"}}},
		"writer": {Tenant: "portugal", Grants: map[string][]string{"lisbon": {"write"}}},
	}}
	endpoint := Endpoint[struct{}, struct{}, string]{
		Name: "read-city", Route: "GET /cities/{city}", Tenant: TenantSource{From: "path", Param: "city"}, Permission: "read",
		Validate: func(struct{}) error { return nil },
		Authorize: func(caller platform.Identity, _ struct{}, _ struct{}) error {
			if caller.Tenant != "lisbon" {
				return fmt.Errorf("authorize received %q", caller.Tenant)
			}
			return nil
		},
		Steps: func(_ context.Context, env Env, _, _ struct{}) (string, error) {
			var value string
			_, err := env.Tx.Get("cities", "same", &value)
			return value, err
		},
	}
	for _, city := range []string{"lisbon", "portugal"} {
		if err := database.Store.Transaction(test.Context(), platform.TxOptions{Tenant: city}, func(tx platform.Tx) error {
			_, err := tx.Put("cities", "same", city, platform.Absent)
			return err
		}); err != nil {
			test.Fatal(err)
		}
	}
	write := endpoint
	write.Name, write.Route, write.Permission = "write-city", "PUT /cities/{city}", "write"
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return errors.Join(Serve(runtime, service, endpoint), Serve(runtime, service, write))
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, fixture := range []struct {
		method, city, token string
		status, accesses    int
	}{
		{http.MethodGet, "lisbon", "reader", http.StatusOK, 1},
		{http.MethodPut, "lisbon", "reader", http.StatusForbidden, 0},
		{http.MethodGet, "porto", "reader", http.StatusForbidden, 0},
		{http.MethodGet, "lisbon", "writer", http.StatusOK, 1},
		{http.MethodGet, "%2A", "writer", http.StatusBadRequest, 0},
	} {
		before := database.transactions
		response := tenantRequest(test, service, fixture.method, "/cities/"+fixture.city, fixture.token)
		if response.Code != fixture.status || database.transactions-before != fixture.accesses {
			test.Fatalf("%+v: status %d, store calls %d, body %s", fixture, response.Code, database.transactions-before, response.Body)
		}
		if fixture.status == http.StatusOK && strings.TrimSpace(response.Body.String()) != `"lisbon"` {
			test.Fatalf("wrong city's row: %s", response.Body)
		}
	}
	if len(logger.Lines) != 5 || logger.Lines[0].Fields["tenant"] != "lisbon" || logger.Lines[2].Fields["tenant"] != "porto" {
		test.Fatalf("route logs: %+v", logger.Lines)
	}
}

func TestReadPermissionCannotWriteEvenWithAWriteGrant(test *testing.T) {
	database := newPostgresStore(test)
	dependencies := platform.Dependencies{Store: database, Logger: &fake.Logger{}, Tokens: fake.Tokens{
		"reader": {Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		"writer": {Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}},
	}}
	writeAttempts := 0
	endpoint := Endpoint[struct{}, struct{}, struct{}]{
		Name: "read-tariff", Route: "GET /tariff", Permission: "read",
		Validate:  func(struct{}) error { return nil },
		Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
		Steps: func(_ context.Context, env Env, _, _ struct{}) (struct{}, error) {
			writeAttempts++
			_, err := env.Tx.Put("tariffs", "central", true, platform.Absent)
			return struct{}{}, err
		},
	}
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, caller := range []string{"reader", "writer"} {
		response := tenantRequest(test, service, http.MethodGet, "/tariff", caller)
		if response.Code < http.StatusBadRequest {
			test.Fatalf("%s wrote through a read route: %d %s", caller, response.Code, response.Body)
		}
	}
	var persisted bool
	if writeAttempts != 2 || readDocument(test, database, "lisbon", "tariffs", "central", &persisted) {
		test.Fatalf("write attempts %d, persisted tariff %t", writeAttempts, persisted)
	}
}

// A registered partner's city and grants come from the partner registry.
type tenantPartnerRegistry struct{ platform.Partners }

func (tenantPartnerRegistry) Lookup(_ context.Context, partner string) (platform.PartnerCredentials, bool, error) {
	return platform.PartnerCredentials{Tenant: "lisbon", Active: true, Grants: map[string][]string{"lisbon": {"read"}}}, partner == "provider", nil
}

func TestPartnerTenantResolution(test *testing.T) {
	runtime := New(platform.Dependencies{Partners: tenantPartnerRegistry{}, Tokens: fake.Tokens{
		"partner": {Tenant: "porto", Partner: "provider"},
		"regular": {Tenant: "lisbon"},
	}})
	for _, fixture := range []struct{ token, tenant string }{{"partner", "lisbon"}, {"regular", ""}} {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/", nil)
		request.Header.Set("Authorization", "Bearer "+fixture.token)
		var caller platform.Identity
		err := runtime.routeCaller(request, nil, TenantSource{From: "partner"}, "read", &caller)
		if (err != nil) != (fixture.tenant == "") || caller.Tenant != fixture.tenant {
			test.Fatalf("caller = %+v, error = %v", caller, err)
		}
	}
}

func TestRegionalTenantRequiresRoleAndDeclaredSharedWrites(test *testing.T) {
	type sharedRow struct {
		ID      string `db:"id"`
		Version int64  `db:"version"`
	}
	shared := store.NewTable[sharedRow](relational.Key(), "region_settings", false, struct{}{})
	database := postgres.New(storetest.New(test,
		"CREATE TABLE public.region_settings (id text PRIMARY KEY, version bigint NOT NULL DEFAULT 1)",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON public.region_settings TO service_contracts_app"))
	logger := &fake.Logger{}
	dependencies := platform.Dependencies{Store: database, Clock: fake.NewClock(), Logger: logger, Tokens: fake.Tokens{
		"administrator": {UserID: "regional-admin", Roles: []string{"regional-admin"}},
		"reader":        {},
	}}
	endpoint := Endpoint[struct{}, struct{}, struct{}]{
		Name: "regional", Route: "POST /regional", Tenant: TenantSource{From: "none"}, Roles: []string{"regional-admin"},
		Idempotent: true, Shared: []string{"region_settings"},
		Validate:  func(struct{}) error { return nil },
		Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
		Steps: func(ctx context.Context, env Env, _, _ struct{}) (struct{}, error) {
			if env.Caller.Tenant != "" {
				return struct{}{}, fmt.Errorf("regional caller has a city: %q", env.Caller.Tenant)
			}
			if _, err := tables.Tariffs.Put(ctx, env.Tx, tables.Tariff{}, platform.Absent); !errors.Is(err, platform.ErrRejected) {
				return struct{}{}, fmt.Errorf("regional city write returned %w", err)
			}
			_, err := shared.Put(ctx, env.Tx, sharedRow{ID: "one"}, platform.Absent)
			return struct{}{}, err
		},
	}
	undeclared := endpoint
	undeclared.Name, undeclared.Route, undeclared.Shared = "undeclared", "POST /undeclared", nil
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return errors.Join(Serve(runtime, service, endpoint), Serve(runtime, service, undeclared))
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, fixture := range []struct {
		path, token string
		status      int
	}{
		{"/regional", "reader", http.StatusForbidden},
		{"/regional", "administrator", http.StatusOK},
		{"/regional", "administrator", http.StatusOK},
		{"/undeclared", "administrator", http.StatusUnprocessableEntity},
	} {
		if response := tenantRequest(test, service, http.MethodPost, fixture.path, fixture.token); response.Code != fixture.status {
			test.Fatalf("%+v: status %d, body %s", fixture, response.Code, response.Body)
		}
	}
}

func TestPayloadTenantScopesConsumerAndDeadLettersInvalidTenants(test *testing.T) {
	type event struct{ ID, City string }
	logger, queue := &fake.Logger{}, &fake.Queue{Topics: map[string]bool{"imports": true}}
	database := &tenantCountingStore{Store: newPostgresStore(test)}
	dependencies := platform.Dependencies{Store: database, Logger: logger, Queue: queue, Clock: fake.NewClock()}
	resolutions := 0
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return Subscribe(runtime, service, Subscriber[event]{
			Name: "imports", Topic: "imports", Attempts: 3,
			Tenant: func(event event) (string, error) {
				resolutions++
				switch event.City {
				case "field-error":
					return "", platform.FieldError{Field: "city", Message: "invalid city"}
				case "later":
					return "", platform.ErrUnavailable
				default:
					return event.City, nil
				}
			},
			Identify: func(event event) string { return event.ID },
			Handle: func(_ context.Context, env Env, event event) error {
				_, err := env.Tx.Put("imports", event.ID, env.Caller.Tenant, platform.Absent)
				return err
			},
			Poison: func(error) bool { return false },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	handler := service.Subscriptions["imports"].Handler
	var city string
	for _, envelope := range []string{"", "porto"} {
		if err := handler(test.Context(), platform.Message{Tenant: envelope, Body: json.RawMessage(`{"ID":"same","City":"lisbon"}`), Attempt: 1}); err != nil {
			test.Fatal(err)
		}
	}
	if resolutions != 2 || !readDocument(test, database.Store, "lisbon", "imports", "same", &city) || city != "lisbon" ||
		readDocument(test, database.Store, "porto", "imports", "same", &city) || logger.Lines[0].Fields["tenant"] != "lisbon" {
		test.Fatalf("resolved %d times, stored city %q, logs %+v", resolutions, city, logger.Lines)
	}
	before := database.transactions
	for _, body := range []string{`{"ID":"bad"}`, `{"City":"*"}`, `{"City":"field-error"}`, "{"} {
		if err := handler(test.Context(), platform.Message{Tenant: "porto", Body: json.RawMessage(body), Attempt: 1}); err != nil {
			test.Fatal(err)
		}
	}
	if err := handler(test.Context(), platform.Message{Body: json.RawMessage(`{"City":"later"}`), Attempt: 1}); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatalf("transient tenant error = %v", err)
	}
	if len(queue.DeadLetters()) != 4 || resolutions != 6 || database.transactions != before {
		test.Fatalf("invalid events: %d dead letters, %d resolutions, %d transactions", len(queue.DeadLetters()), resolutions, database.transactions-before)
	}
}

func TestSagaTenantChecksGrantsAndRecoversRegionalWork(test *testing.T) {
	database := newPostgresStore(test)
	clock := fake.NewClock()
	dependencies := platform.Dependencies{Store: database, Clock: clock, Logger: &fake.Logger{}, Tokens: fake.Tokens{
		"writer":        {UserID: "ana", Tenant: "porto", Grants: map[string][]string{"lisbon": {"write"}}},
		"administrator": {UserID: "regional-admin", Roles: []string{"regional-admin"}},
	}}
	path := SagaEndpoint[struct{}, struct{}, string]{
		Name: "city-saga", Route: "POST /cities/{city}", Tenant: TenantSource{From: "path", Param: "city"},
		Permission: "write", Deadline: time.Minute,
		Validate:  func(struct{}) error { return nil },
		Authorize: func(platform.Identity, struct{}) error { return nil },
		Begin:     func(platform.Identity, struct{}) struct{} { return struct{}{} },
		Steps:     []Step[struct{}]{{Name: "run", Do: func(context.Context, *struct{}) error { return nil }}},
		Finish: func(_ context.Context, env Env, _ string, _ struct{}) (string, error) {
			return env.Caller.Tenant, nil
		},
	}
	regional := path
	regional.Name, regional.Route, regional.Permission = "regional-saga", "POST /regional", ""
	regional.Tenant, regional.Roles = TenantSource{From: "none"}, []string{"regional-admin"}
	var runtime *Runtime
	service, err := Build(dependencies, func(active *Runtime, service *Service) error {
		runtime = active
		return errors.Join(ServeSaga(active, service, path), ServeSaga(active, service, regional))
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, fixture := range []struct {
		path   string
		status int
	}{
		{"/cities/lisbon", http.StatusCreated},
		{"/cities/porto", http.StatusForbidden},
	} {
		response := tenantRequest(test, service, http.MethodPost, fixture.path, "writer")
		if response.Code != fixture.status || (fixture.status == http.StatusCreated && strings.TrimSpace(response.Body.String()) != `"lisbon"`) {
			test.Fatalf("%s: status %d, body %s", fixture.path, response.Code, response.Body)
		}
	}
	stopped := sagaRecord{
		ID: "stopped", Saga: regional.Name, Key: "request", Tenant: regionalTenant, Status: sagaRunning,
		Principal: "user:regional-admin", Fingerprint: Fingerprint(struct{}{}), Deadline: clock.Now().Add(time.Minute),
	}
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: regionalTenant}, func(tx platform.Tx) error {
		_, err := tx.Put(sagaTable, regional.Name+"/request", stopped, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	if err := runtime.Recover(test.Context()); err != nil {
		test.Fatal(err)
	}
	var recovered sagaRecord
	if !readDocument(test, database, regionalTenant, sagaTable, regional.Name+"/request", &recovered) || recovered.Status != sagaCompleted {
		test.Fatalf("regional recovery did not finish the run: %+v", recovered)
	}
	if response := tenantRequest(test, service, http.MethodPost, "/regional", "administrator"); response.Code != http.StatusCreated || strings.TrimSpace(response.Body.String()) != `""` {
		test.Fatalf("regional replay: status %d, body %s", response.Code, response.Body)
	}
}

func TestProjectionPayloadTenantOverridesEnvelope(test *testing.T) {
	type event struct{ City string }
	database := newPostgresStore(test)
	dependencies := platform.Dependencies{
		Store: database, Queue: &fake.Queue{Topics: map[string]bool{"events": true}}, Logger: &fake.Logger{}, Clock: fake.NewClock(), Jobs: pushStubJobs{},
	}
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return Follow(runtime, service, Projection[event, string]{
			Name: "summary", Topic: "events", View: "summary",
			Tenant:  func(event event) (string, error) { return event.City, nil },
			Order:   func(event) (string, int64) { return "one", 1 },
			Project: func(_ string, event event) (string, error) { return event.City, nil },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	message := platform.Message{Tenant: "porto", Body: json.RawMessage(`{"City":"lisbon"}`), Attempt: 1}
	if err := service.Subscriptions["events"].Handler(test.Context(), message); err != nil {
		test.Fatal(err)
	}
	var stored view
	if !readDocument(test, database, "lisbon", "summary", "one", &stored) || string(stored.Value) != `"lisbon"` ||
		readDocument(test, database, "porto", "summary", "one", &stored) {
		test.Fatalf("projection was written to the wrong city: %+v", stored)
	}
}

func TestLimiterRetryAfterAndIdleExpiry(test *testing.T) {
	clock := fake.NewClock()
	runtime := New(platform.Dependencies{Clock: clock})
	limiter := runtime.Limiter("quotes", 0.4, 1)
	identity := platform.Identity{Tenant: "lisbon", UserID: "reader"}
	key := callerKey{tenant: identity.Tenant, user: identity.UserID}
	if err := limiter.Allow(identity); err != nil {
		test.Fatal(err)
	}
	clock.Advance(100 * time.Millisecond)
	response := httptest.NewRecorder()
	if status := Fail(response, limiter.Allow(identity)); status != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "3" {
		test.Fatalf("status %d, Retry-After %q", status, response.Header().Get("Retry-After"))
	}
	clock.Advance(2450 * time.Millisecond)
	if _, found := limiter.buckets.GetEntryQuietly(key); !found {
		test.Fatal("a refusal did not renew the idle deadline")
	}
	clock.Advance(50 * time.Millisecond)
	if _, found := limiter.buckets.GetEntryQuietly(key); found {
		test.Fatal("the limiter entry outlived burst/rate of inactivity")
	}
	if limiter.buckets.GetMaximum() != maximumLimiterEntries {
		test.Fatal("limiter cache has no configured bound")
	}
}
