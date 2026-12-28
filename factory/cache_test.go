package factory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/store"
)

type answerTestStore struct {
	platform.Store
	transactions atomic.Int32
}

func (database *answerTestStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	database.transactions.Add(1)
	if database.Store != nil {
		return database.Store.Transaction(ctx, options, work)
	}
	return work(nil)
}

func answerTestDependencies(database platform.Store) platform.Dependencies {
	return platform.Dependencies{Store: database, Clock: fake.NewClock(), Logger: &fake.Logger{}, Tokens: fake.Tokens{
		"officer": {UserID: "officer", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		"reader":  {UserID: "reader", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}, "porto": {"read"}}},
		"porto":   {UserID: "reader", Tenant: "porto", Grants: map[string][]string{"porto": {"read"}}},
		"visitor": {UserID: "visitor", Tenant: "lisbon"},
	}}
}

func answerTestEndpoint(name string) Endpoint[struct{}, struct{}, string] {
	return Endpoint[struct{}, struct{}, string]{
		Name: name, Route: "GET /" + name, Permission: "read", ReadOnly: true,
		Cache:     &CacheSettings{TTL: time.Minute, Entries: 20},
		Validate:  func(struct{}) error { return nil },
		Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
		Steps:     func(context.Context, Env, struct{}, struct{}) (string, error) { return "Central", nil },
	}
}

func TestAnswerCacheCoalescesTransactions(test *testing.T) {
	const requests = 100
	ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	database := &answerTestStore{}
	endpoint := answerTestEndpoint("facilities")
	endpoint.Allowance = &Allowance{Rate: 1, Burst: requests}
	var validated, restricted, authorized atomic.Int32
	endpoint.Validate = func(struct{}) error { validated.Add(1); return nil }
	endpoint.Restrict = func(Flags, struct{}) error { restricted.Add(1); return nil }
	allAuthorized := make(chan struct{})
	endpoint.Authorize = func(platform.Identity, struct{}, struct{}) error {
		if authorized.Add(1) == requests {
			close(allAuthorized)
		}
		return nil
	}
	started := make(chan struct{})
	start := sync.OnceFunc(func() { close(started) })
	endpoint.Steps = func(context.Context, Env, struct{}, struct{}) (string, error) {
		start()
		select {
		case <-allAuthorized:
			return "Central", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	var group sync.WaitGroup
	send := func(token string) {
		reply := tenantRequest(test, service, http.MethodGet, "/facilities", token)
		if reply.Code != http.StatusOK || strings.TrimSpace(reply.Body.String()) != `"Central"` {
			test.Errorf("facility answer = %d %s", reply.Code, reply.Body)
		}
	}
	group.Go(func() { send("officer") })
	select {
	case <-started:
	case <-ctx.Done():
		group.Wait()
		test.Fatal("the first request did not start a transaction")
	}
	for range requests - 1 {
		group.Go(func() { send("reader") })
	}
	group.Wait()
	if database.transactions.Load() != 1 || validated.Load() != requests || restricted.Load() != requests || authorized.Load() != requests {
		test.Fatalf("transactions=%d validate=%d restrict=%d authorize=%d",
			database.transactions.Load(), validated.Load(), restricted.Load(), authorized.Load())
	}
	for token, expected := range map[string]int{"unknown": http.StatusUnauthorized, "visitor": http.StatusForbidden} {
		// The same path and input already have an answer for Lisbon.
		request := tenantRequest(test, service, http.MethodGet, "/facilities", token)
		if request.Code != expected {
			test.Errorf("request with %s token = %d, want %d", token, request.Code, expected)
		}
	}
}

func TestAnswerCacheRetriesLoadErrors(test *testing.T) {
	database := &answerTestStore{}
	endpoint := answerTestEndpoint("facilities")
	endpoint.Steps = func(context.Context, Env, struct{}, struct{}) (string, error) {
		if database.transactions.Load() == 1 {
			return "", platform.ErrUnavailable
		}
		return "Central", nil
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusOK, http.StatusOK} {
		reply := tenantRequest(test, service, http.MethodGet, "/facilities", "reader")
		if reply.Code != status {
			test.Fatalf("facility answer = %d %s, want %d", reply.Code, reply.Body, status)
		}
	}
	if got := database.transactions.Load(); got != 2 {
		test.Fatalf("transactions = %d, want 2", got)
	}
}

func TestAnswerCacheExpiresAfterWrite(test *testing.T) {
	database := &answerTestStore{}
	deps := answerTestDependencies(database)
	clock := fake.NewClock()
	deps.Clock = clock
	endpoint := answerTestEndpoint("facilities")
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, step := range []struct {
		advance time.Duration
		loads   int32
	}{{0, 1}, {30 * time.Second, 1}, {30*time.Second + time.Nanosecond, 2}} {
		clock.Advance(step.advance)
		reply := tenantRequest(test, service, http.MethodGet, "/facilities", "reader")
		if reply.Code != http.StatusOK || database.transactions.Load() != step.loads {
			test.Fatalf("facility answer = %d %s, transactions = %d, want %d", reply.Code, reply.Body, database.transactions.Load(), step.loads)
		}
	}
}

func TestAnswerCachePreservesFileOutput(test *testing.T) {
	type output struct {
		Filename string `json:"-"`
		Zone     string
	}
	database := &answerTestStore{}
	endpoint := Endpoint[struct{}, struct{}, output]{
		Name: "zones", Route: "GET /zones", Permission: "read",
		Cache:     &CacheSettings{TTL: time.Minute, Entries: 20},
		Response:  Response{Format: "file", MaxBytes: 100},
		Validate:  func(struct{}) error { return nil },
		Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
		Steps: func(context.Context, Env, struct{}, struct{}) (output, error) {
			return output{Filename: "zones.csv", Zone: "Central"}, nil
		},
		Format: func(result output) (Download, error) {
			return Download{Filename: result.Filename, ContentType: "text/csv", Data: []byte(result.Zone)}, nil
		},
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for range 2 {
		reply := tenantRequest(test, service, http.MethodGet, "/zones", "reader")
		if reply.Code != http.StatusOK || reply.Body.String() != "Central" || !strings.Contains(reply.Header().Get("Content-Disposition"), "zones.csv") {
			test.Fatalf("zone download = %d %v %s", reply.Code, reply.Header(), reply.Body)
		}
	}
	if got := database.transactions.Load(); got != 2 {
		test.Fatalf("transactions = %d, want 2", got)
	}
}

func TestAnswerCacheClearsOneFeature(test *testing.T) {
	database := &answerTestStore{}
	var caches *AnswerCaches
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		caches = &runtime.Caches
		for _, name := range []string{"facilities", "zones"} {
			if err := Serve(runtime, service, answerTestEndpoint(name)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, step := range []struct {
		path  string
		loads int32
	}{{"/facilities", 1}, {"/zones", 2}, {"/facilities", 3}, {"/zones", 3}} {
		if step.loads == 3 && step.path == "/facilities" {
			caches.Clear("facilities")
		}
		reply := tenantRequest(test, service, http.MethodGet, step.path, "reader")
		if reply.Code != http.StatusOK || database.transactions.Load() != step.loads {
			test.Fatalf("%s = %d %s, transactions = %d, want %d", step.path, reply.Code, reply.Body, database.transactions.Load(), step.loads)
		}
	}
}

func TestAnswerCacheKeysFacilityLists(test *testing.T) {
	database := &answerTestStore{Store: newPostgresStore(test)}
	boundary, err := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}`))
	if err != nil {
		test.Fatal(err)
	}
	for city, names := range map[string][]string{"lisbon": {"Alfama", "Baixa"}, "porto": {"Boavista"}} {
		seedError := database.Store.Transaction(test.Context(), platform.TxOptions{Tenant: city}, func(tx platform.Tx) error {
			if _, putError := tables.Zones.Put(test.Context(), tx, tables.Zone{ID: "central", Name: "Central", Boundary: boundary}, platform.Absent); putError != nil {
				return putError
			}
			for _, name := range names {
				row := tables.Facility{ID: strings.ToLower(name), Name: name, ZoneID: "central", Kind: "garage"}
				row.UpdatedAt.Time, row.UpdatedAt.Valid = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC), true
				if _, putError := tables.Facilities.Put(test.Context(), tx, row, platform.Absent); putError != nil {
					return putError
				}
			}
			return nil
		})
		if seedError != nil {
			test.Fatal(seedError)
		}
	}
	type input struct {
		Name string `json:"-"`
	}
	endpoint := Endpoint[input, struct{}, ListPage[string]]{
		Name: "facilities", Route: "GET /facilities", Permission: "read",
		Cache: &CacheSettings{TTL: time.Minute, Entries: 20},
		Bind: func(input *input, request *http.Request) error {
			input.Name = request.URL.Query().Get("name")
			return nil
		},
		Validate:  func(input) error { return nil },
		Authorize: func(platform.Identity, struct{}, input) error { return nil },
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		options := ListOptions{Sort: "name", Sorts: map[string][]string{"name": {"name"}, "reverse": {"-name"}}, Size: 1, Max: 10}
		return ServeList(runtime, service, endpoint, tables.Facilities, options, func(_ platform.Identity, input input) store.Filter[tables.Facility] {
			return tables.Facilities.C.Name.Has(input.Name)
		}, func(row tables.Facility) string { return row.Name })
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	page := func(token, query, expected string) ListPage[string] {
		test.Helper()
		reply := tenantRequest(test, service, http.MethodGet, "/facilities"+query, token)
		var result ListPage[string]
		if err := json.Unmarshal(reply.Body.Bytes(), &result); err != nil || reply.Code != http.StatusOK ||
			len(result.Items) != 1 || result.Items[0] != expected {
			test.Fatalf("facility page %q (%s) = %d %s, want %q", query, token, reply.Code, reply.Body, expected)
		}
		return result
	}
	first := page("reader", "", "Alfama")
	page("porto", "", "Boavista")
	page("reader", "?after="+url.QueryEscape(first.Next), "Baixa")
	page("reader", "?sort=reverse", "Baixa")
	page("reader", "?name=Baixa", "Baixa")
	page("officer", "", "Alfama")
	if got := database.transactions.Load(); got != 5 {
		test.Fatalf("transactions = %d, want 5", got)
	}
}

func TestAnswerCacheBoundPathAndTenant(test *testing.T) {
	database := &answerTestStore{}
	type input struct {
		ID string `json:"-"`
	}
	endpoint := Endpoint[input, struct{}, string]{
		Name: "read-zone", Route: "GET /zones/{id}", Permission: "read", ReadOnly: true,
		Cache:    &CacheSettings{TTL: time.Minute, Entries: 20},
		Bind:     func(value *input, request *http.Request) error { value.ID = request.PathValue("id"); return nil },
		Validate: func(input) error { return nil }, Authorize: func(platform.Identity, struct{}, input) error { return nil },
		Steps: func(_ context.Context, env Env, _ struct{}, value input) (string, error) {
			return env.Caller.Tenant + "/" + value.ID, nil
		},
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error { return Serve(runtime, service, endpoint) })
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, item := range []struct{ path, token, want string }{{"/zones/a", "officer", `"lisbon/a"`}, {"/zones/a", "officer", `"lisbon/a"`}, {"/zones/b", "officer", `"lisbon/b"`}, {"/zones/a", "porto", `"porto/a"`}} {
		reply := tenantRequest(test, service, http.MethodGet, item.path, item.token)
		if reply.Code != http.StatusOK || strings.TrimSpace(reply.Body.String()) != item.want {
			test.Fatalf("%s: %d %s", item.path, reply.Code, reply.Body)
		}
	}
	if got := database.transactions.Load(); got != 3 {
		test.Fatalf("transactions = %d, want 3", got)
	}
}

func TestDeleteJSONAndEmptyBody(test *testing.T) {
	type input struct {
		Name string `json:"name"`
	}
	endpoint := Endpoint[input, struct{}, string]{
		Name: "delete-zone", Route: "DELETE /zones", Permission: "read", ReadOnly: true,
		Validate: func(input) error { return nil }, Authorize: func(platform.Identity, struct{}, input) error { return nil },
		Steps: func(_ context.Context, _ Env, _ struct{}, value input) (string, error) { return value.Name, nil },
	}
	service, err := Build(answerTestDependencies(&answerTestStore{}), func(runtime *Runtime, service *Service) error { return Serve(runtime, service, endpoint) })
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, item := range []struct {
		body, want string
		status     int
	}{{`{"name":"a"}`, `"a"`, 200}, {"", `""`, 200}, {`{"name":`, "", 400}} {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodDelete, "/zones", strings.NewReader(item.body))
		request.Header.Set("Authorization", "Bearer officer")
		reply := httptest.NewRecorder()
		service.HTTP.ServeHTTP(reply, request)
		if reply.Code != item.status || item.want != "" && strings.TrimSpace(reply.Body.String()) != item.want {
			test.Fatalf("body %q: %d %s", item.body, reply.Code, reply.Body)
		}
	}
}

func TestAnswerCacheResourceAuthorizesEveryRequest(test *testing.T) {
	database := &answerTestStore{Store: newPostgresStore(test)}
	if err := database.Store.Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error { _, err := tx.Put("zones", "a", "value", platform.Absent); return err }); err != nil {
		test.Fatal(err)
	}
	var calls, authorizations int
	endpoint := Endpoint[struct{}, string, string]{
		Name: "read-zone", Route: "GET /zones/{id}", Permission: "read", ReadOnly: true,
		Resource: &Source{Table: "zones", Param: "id"}, Cache: &CacheSettings{TTL: time.Minute, Entries: 20},
		Validate: func(struct{}) error { return nil },
		Authorize: func(caller platform.Identity, _ string, _ struct{}) error {
			authorizations++
			if caller.UserID == "reader" {
				return Forbidden("denied")
			}
			return nil
		},
		Steps: func(_ context.Context, _ Env, value string, _ struct{}) (string, error) { calls++; return value, nil },
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error { return Serve(runtime, service, endpoint) })
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, item := range []struct {
		token  string
		status int
	}{{"officer", 200}, {"reader", 403}, {"officer", 200}} {
		response := tenantRequest(test, service, http.MethodGet, "/zones/a", item.token)
		if response.Code != item.status {
			test.Fatalf("%s: %d %s", item.token, response.Code, response.Body)
		}
	}
	if calls != 1 || authorizations != 3 {
		test.Fatalf("steps=%d authorizations=%d", calls, authorizations)
	}
}

func TestAnswerCacheBindIncludesHeaders(test *testing.T) {
	type input struct {
		Value string `json:"-"`
	}
	database := &answerTestStore{}
	endpoint := Endpoint[input, struct{}, string]{
		Name: "read-zone", Route: "GET /zones", Permission: "read", ReadOnly: true,
		Cache: &CacheSettings{TTL: time.Minute, Entries: 20},
		Bind: func(value *input, request *http.Request) error {
			value.Value = request.Header.Get("X-Selection")
			return nil
		},
		Validate: func(input) error { return nil }, Authorize: func(platform.Identity, struct{}, input) error { return nil },
		Steps: func(_ context.Context, _ Env, _ struct{}, value input) (string, error) { return value.Value, nil },
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error { return Serve(runtime, service, endpoint) })
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, selection := range []string{"a", "b", "a"} {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/zones", nil)
		request.Header.Set("Authorization", "Bearer officer")
		request.Header.Set("X-Selection", selection)
		reply := httptest.NewRecorder()
		service.HTTP.ServeHTTP(reply, request)
		if reply.Code != http.StatusOK || strings.TrimSpace(reply.Body.String()) != `"`+selection+`"` {
			test.Fatalf("selection %s: %d %s", selection, reply.Code, reply.Body)
		}
	}
	if got := database.transactions.Load(); got != 2 {
		test.Fatalf("transactions = %d, want 2", got)
	}
}
