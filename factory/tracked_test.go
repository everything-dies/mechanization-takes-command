package factory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestTrackedEndpointRejectsBind(test *testing.T) {
	endpoint := Endpoint[struct{}, struct{}, struct{}]{
		Process:   func(context.Context, Env, struct{}) error { return nil },
		Validate:  func(struct{}) error { return nil },
		Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
		Capacity:  &Capacity{Waiting: 1, Workers: 1},
		Tracked:   &TrackedSettings{Route: "GET /work/{id}", Attempts: 1, Timeout: time.Second, Retain: time.Hour},
		Bind:      func(*struct{}, *http.Request) error { return nil },
	}
	if err := endpoint.check(); err == nil || !strings.Contains(err.Error(), "cannot use a Bind function") {
		test.Fatalf("check returned %v, want tracked Bind refusal", err)
	}
}

type trackedAcceptanceInput struct {
	Revision string `json:"revision"`
}

func TestConcurrentTrackedAcceptance(test *testing.T) {
	pool := storetest.New(test)
	deps := platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central"}, Store: postgres.New(pool),
		Jobs: postgres.NewJobs(nil), Operations: postgres.Operations{},
	}
	runtime := New(deps)
	endpoint := Endpoint[trackedAcceptanceInput, struct{}, struct{}]{
		Name: "tracked-test", Idempotent: true, Capacity: &Capacity{Waiting: 1, Workers: 1},
		Tracked: &TrackedSettings{Route: "GET /cities/{city}/work/{operation}", Attempts: 2, Timeout: 1, Retain: 1},
		Same:    func(input trackedAcceptanceInput) any { return input },
	}
	caller := platform.Identity{UserID: "ana", Tenant: "lisbon"}
	request := httptest.NewRequestWithContext(test.Context(), "POST", "/cities/lisbon/work", nil)
	request.SetPathValue("city", "lisbon")
	base := (featureScope{}).context(platform.WithTrace(test.Context(), "tracked-acceptance"))
	accept := func(ctx context.Context, key string, input trackedAcceptanceInput) (int, json.RawMessage, string, error) {
		return runtime.acceptTracked(ctx, endpoint, caller, key, input, request)
	}
	prepare := func(key string, identity platform.Identity) context.Context {
		ctx, err := runtime.prepareReplay(base, identity, featureScope{}, idempotencyTable, endpoint.Name, key)
		if err != nil {
			test.Fatal(err)
		}
		return ctx
	}

	const key = "rollback-1"
	ctx := prepare(key, caller)
	var wait sync.WaitGroup
	results := make([]json.RawMessage, 2)
	errorsSeen := make([]error, 2)
	for index := range results {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			status, body, location, err := accept(ctx, key, trackedAcceptanceInput{Revision: "rev-1"})
			if err == nil && (status != 202 || location != "/cities/lisbon/work/"+operationID(body)) {
				err = errors.New("tracked response did not preserve the 202 and status location")
			}
			results[index], errorsSeen[index] = body, err
		}(index)
	}
	wait.Wait()
	for index, err := range errorsSeen {
		if err != nil {
			test.Fatalf("concurrent acceptance %d: %v", index, err)
		}
	}
	if string(results[0]) != string(results[1]) {
		test.Fatalf("repeated acceptance bodies differ: %s vs %s", results[0], results[1])
	}

	changed := prepare(key, caller)
	_, _, _, changedError := accept(changed, key, trackedAcceptanceInput{Revision: "rev-2"})
	if status, _ := Answer(changedError); status != 422 {
		test.Fatalf("changed request with same key status = %d, want 422", status)
	}
	otherPrincipal := caller
	otherPrincipal.UserID = "bruno"
	if _, err := runtime.prepareReplay(base, otherPrincipal, featureScope{}, idempotencyTable, endpoint.Name, key); err == nil {
		test.Fatal("another principal could read the accepted operation id")
	}

	second := prepare("rollback-2", caller)
	if _, _, _, err := accept(second, "rollback-2", trackedAcceptanceInput{Revision: "rev-3"}); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatalf("full tracked capacity = %v, want unavailable", err)
	}
	var jobs int
	if err := pool.QueryRow(test.Context(), "SELECT count(*) FROM public.river_job WHERE queue = 'tracked-test'").Scan(&jobs); err != nil {
		test.Fatal(err)
	}
	if jobs != 1 {
		test.Fatalf("refused tracked acceptance left %d durable jobs", jobs)
	}
}

func operationID(body []byte) string {
	var response struct {
		ID string `json:"operation"`
	}
	_ = json.Unmarshal(body, &response)
	return response.ID
}

func TestTrackedStaleAttemptAfterPrepare(test *testing.T) {
	ctx := test.Context()
	pool := storetest.New(test)
	store := postgres.New(pool)
	runtime := New(platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central"}, Store: store,
		Jobs: postgres.NewJobs(nil), Operations: postgres.Operations{},
	})
	endpoint := Endpoint[trackedAcceptanceInput, struct{}, struct{}]{
		Name: "tracked-test", Capacity: &Capacity{Waiting: 1, Workers: 1},
		Tracked: &TrackedSettings{Route: "GET /cities/{city}/work/{operation}", Attempts: 2, Timeout: time.Minute, Retain: time.Hour},
	}
	caller := platform.Identity{UserID: "ana", Tenant: "lisbon"}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/cities/lisbon/work", nil)
	request.SetPathValue("city", "lisbon")
	_, body, _, acceptErr := runtime.acceptTracked(ctx, endpoint, caller, "", trackedAcceptanceInput{"rev-1"}, request)
	if acceptErr != nil {
		test.Fatal(acceptErr)
	}
	job := platform.JobRef{Queue: endpoint.Name}
	if err := pool.QueryRow(ctx, "UPDATE public.river_job SET state = 'running', attempt = 1, attempted_at = now() WHERE queue = $1 RETURNING id", job.Queue).Scan(&job.ID); err != nil {
		test.Fatal(err)
	}
	endpoint.Prepare = PrepareWork(struct{}{}, func(ctx context.Context, _ struct{}, input trackedAcceptanceInput) (string, error) {
		_, err := pool.Exec(ctx, "UPDATE public.river_job SET attempt = 2 WHERE id = $1", job.ID)
		return input.Revision, err
	}, func(_ context.Context, env Env, _ trackedAcceptanceInput, revision string) error {
		test.Error("stale worker entered Process")
		_, err := env.Tx.Put("revisions", revision, true, platform.Absent)
		return err
	})
	id := operationID(body)
	if err := endpoint.runTracked(ctx, runtime, job, caller.Tenant, id, 1); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatalf("stale attempt returned %v", err)
	}
	op, err := runtime.lookupTracked(ctx, caller.Tenant, endpoint.Name, id, false)
	if err != nil || op.State != "running" || op.FailureCode != "" || documentCount(test, store, caller.Tenant, "revisions") != 0 {
		test.Fatalf("stale attempt changed operation or business data: state=%s, failure=%s, err=%v", op.State, op.FailureCode, err)
	}
}
