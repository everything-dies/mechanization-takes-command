package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	rollbackcitytariffs "github.com/fernandocamargo/contracts-experiment/service-contracts/features/rollback-city-tariffs"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/riverqueue/river"
)

const rollbackRetention = 720 * time.Hour
const rollbackFeature = "rollback-city-tariffs"

type rollbackConfig struct{}

func (rollbackConfig) FeatureEnabled(feature string) bool { return feature == rollbackFeature }

func startCityRollback(test *testing.T, ctx context.Context, store platform.Store, jobs platform.TrackedJobs, clock platform.Clock) factory.Service {
	test.Helper()
	service, err := rollbackcitytariffs.NewService(platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central"}, Config: rollbackConfig{}, Store: store,
		Jobs: jobs, Operations: postgres.Operations{}, Logger: &fake.Logger{}, Clock: clock,
		Tokens: fake.Tokens{
			"member":      {UserID: "ana", Grants: map[string][]string{"lisbon": {"write"}}},
			"other-city":  {UserID: "ana", Grants: map[string][]string{"porto": {"read"}}},
			"other-user":  {UserID: "rui", Grants: map[string][]string{"lisbon": {"read"}}},
			"no-grant":    {UserID: "ana"},
			"member-read": {UserID: "ana", Grants: map[string][]string{"lisbon": {"read"}}},
		},
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(ctx); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := service.Stop(stop); err != nil {
			test.Error(err)
		}
	})
	return service
}

func cityRollbackRequest(ctx context.Context, handler http.Handler, method, path, token, key string) *httptest.ResponseRecorder {
	var body string
	if method == http.MethodPost {
		body = `{"revision":"private revision diagnostic"}`
	}
	request := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func TestOperationStatusVisibility(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test, `INSERT INTO public.tariffs (tenant, id, name, status, updated_at)
		VALUES ('lisbon', 'standard', 'Before', 'active', now()), ('porto', 'standard', 'Porto', 'active', now())`)
	store := postgres.New(pool)
	if err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		tariff, err := tables.Tariffs.Get(ctx, tx, "standard")
		if err != nil {
			return err
		}
		if _, saveError := tx.Put("tariff-revisions", privateRollbackDetail, []tables.Tariff{tariff}, platform.Absent); saveError != nil {
			return saveError
		}
		tariff.Name = "After"
		_, err = tables.Tariffs.Put(ctx, tx, tariff, tariff.Version)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	clock := fake.NewClock()
	jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
	handler := startCityRollback(test, ctx, store, jobs, clock).HTTP
	submit := func() *httptest.ResponseRecorder {
		return cityRollbackRequest(ctx, handler, http.MethodPost, tariffRollbackRoute, "member", "rollback")
	}
	read := func(path, token string) *httptest.ResponseRecorder {
		return cityRollbackRequest(ctx, handler, http.MethodGet, path, token, "")
	}
	accepted := submit()
	location := accepted.Header().Get("Location")

	test.Run("accepted Location points to the status route", func(test *testing.T) {
		var acceptance struct {
			Operation string `json:"operation"`
		}
		if accepted.Code != http.StatusAccepted || json.Unmarshal(accepted.Body.Bytes(), &acceptance) != nil ||
			acceptance.Operation == "" || location != tariffRollbackRoute+"/"+acceptance.Operation {
			test.Fatalf("submission = %d, Location %q, %s", accepted.Code, location, accepted.Body)
		}
		if response := read(location, "member-read"); response.Code != http.StatusOK {
			test.Fatalf("Location status = %d, %s", response.Code, response.Body)
		}
	})
	if accepted.Code != http.StatusAccepted || location == "" {
		test.Fatalf("could not submit rollback: %d %s", accepted.Code, accepted.Body)
	}
	waitForRollbackJob(test, ctx, pool, "completed", 1)

	test.Run("initiator reads the status", func(test *testing.T) {
		assertRollbackStatus(test, ctx, handler, location, "succeeded", "")
		for tenant, want := range map[string]string{"lisbon": "Before", "porto": "Porto"} {
			err := store.Transaction(ctx, platform.TxOptions{Tenant: tenant, ReadOnly: true}, func(tx platform.Tx) error {
				tariff, err := tables.Tariffs.Get(ctx, tx, "standard")
				if err == nil && tariff.Name != want {
					test.Errorf("%s tariff = %q, want %q", tenant, tariff.Name, want)
				}
				return err
			})
			if err != nil {
				test.Fatal(err)
			}
		}
	})
	test.Run("another city gets no status", func(test *testing.T) {
		path := strings.Replace(location, "/lisbon/", "/porto/", 1)
		if response := read(path, "other-city"); response.Code != http.StatusNotFound {
			test.Fatalf("other city = %d, %s", response.Code, response.Body)
		}
	})
	test.Run("another principal with read grant gets status", func(test *testing.T) {
		if response := read(location, "other-user"); response.Code != http.StatusOK {
			test.Fatalf("other principal = %d, %s", response.Code, response.Body)
		}
	})
	test.Run("missing read grant gets no status", func(test *testing.T) {
		response := read(location, "no-grant")
		missing := read(tariffRollbackRoute+"/missing", "no-grant")
		if response.Code != http.StatusForbidden || response.Code != missing.Code || response.Body.String() != missing.Body.String() {
			test.Fatalf("missing read grant = %d, %s; unknown operation = %d, %s", response.Code, response.Body, missing.Code, missing.Body)
		}
	})
	test.Run("keyed repeat keeps the Location and status", func(test *testing.T) {
		before := read(location, "member-read")
		repeated := submit()
		if repeated.Code != http.StatusAccepted || repeated.Header().Get("Location") != location || repeated.Body.String() != accepted.Body.String() {
			test.Fatalf("replayed submission = %d, Location %q, %s", repeated.Code, repeated.Header().Get("Location"), repeated.Body)
		}
		after := read(repeated.Header().Get("Location"), "member-read")
		if before.Code != http.StatusOK || after.Code != http.StatusOK || before.Body.String() != after.Body.String() {
			test.Fatalf("status changed on replay: %d %s, then %d %s", before.Code, before.Body, after.Code, after.Body)
		}
	})
	test.Run("expired operation gets no status", func(test *testing.T) {
		clock.Advance(rollbackRetention - time.Second)
		assertRollbackStatus(test, ctx, handler, location, "succeeded", "")
		clock.Advance(time.Second)
		if response := read(location, "member-read"); response.Code != http.StatusNotFound {
			test.Fatalf("expired status = %d, %s", response.Code, response.Body)
		}
		if response := submit(); response.Code != http.StatusNotFound || response.Header().Get("Location") != "" {
			test.Fatalf("expired acceptance = %d, Location %q, %s", response.Code, response.Header().Get("Location"), response.Body)
		}
	})
}

func TestExpiredTrackedOperationsAreRemoved(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test)
	store := postgres.New(pool)
	clock := fake.NewClock()
	config := river.Config{TestOnly: true}
	handler := startCityRollback(test, ctx, store, admissionJobs{postgres.NewWorkerJobs(pool, config)}, clock).HTTP
	operations := postgres.Operations{}
	fixtures := []struct {
		key   string
		state string
		prune bool
		id    string
	}{
		{key: "succeeded", state: "succeeded", prune: true},
		{key: "failed", state: "failed", prune: true},
		{key: "queued", state: "queued"},
		{key: "running", state: "running"},
		{key: "succeeded-recent", state: "succeeded"},
	}
	for index := range fixtures {
		fixture := &fixtures[index]
		if fixture.key == "succeeded-recent" {
			clock.Advance(time.Hour)
		}
		response := cityRollbackRequest(ctx, handler, http.MethodPost, tariffRollbackRoute, "member", fixture.key)
		if response.Code != http.StatusAccepted || response.Header().Get("Location") == "" {
			test.Fatalf("submit %s = %d, %s", fixture.key, response.Code, response.Body)
		}
		fixture.id = strings.TrimPrefix(response.Header().Get("Location"), tariffRollbackRoute+"/")
		if err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
			operation, err := operations.Lock(ctx, tx, rollbackFeature, fixture.id)
			if err != nil {
				return err
			}
			operation.State = fixture.state
			if fixture.state == "failed" || fixture.state == "succeeded" {
				operation.FinishedAt = clock.Now()
			}
			return operations.Save(ctx, tx, operation)
		}); err != nil {
			test.Fatal(err)
		}
	}
	// Reserve these job rows for the fixture while River runs the retention worker.
	if _, err := pool.Exec(ctx, `UPDATE public.river_job SET state = 'scheduled', scheduled_at = now() + interval '1 day'
		WHERE queue = $1`, rollbackFeature); err != nil {
		test.Fatal(err)
	}
	clock.Advance(rollbackRetention - time.Hour)
	startCityRollback(test, ctx, store, postgres.NewWorkerJobs(pool, config), clock)
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	for {
		var completed bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM public.river_job WHERE kind = 'tracked_retention' AND state = 'completed')`).Scan(&completed)
		if err != nil {
			test.Fatal(err)
		}
		if completed {
			break
		}
		select {
		case <-ctx.Done():
			test.Fatalf("retention job did not complete: %v", ctx.Err())
		case <-ticks.C:
		}
	}
	if err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon", ReadOnly: true}, func(tx platform.Tx) error {
		for _, fixture := range fixtures {
			operation, operationError := operations.Lookup(ctx, tx, rollbackFeature, fixture.id)
			var acceptance json.RawMessage
			_, acceptanceError := tx.Get(documents.Idempotency, rollbackFeature+"/"+fixture.key, &acceptance)
			if fixture.prune {
				if !errors.Is(operationError, platform.ErrNotFound) || !errors.Is(acceptanceError, platform.ErrNotFound) {
					test.Errorf("%s survived cleanup: operation error %v, acceptance error %v", fixture.key, operationError, acceptanceError)
				}
			} else if operationError != nil || operation.State != fixture.state || acceptanceError != nil {
				test.Errorf("%s changed during cleanup: state %q, operation error %v, acceptance error %v", fixture.key, operation.State, operationError, acceptanceError)
			}
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	response := cityRollbackRequest(ctx, handler, http.MethodPost, tariffRollbackRoute, "member", "succeeded")
	if location := response.Header().Get("Location"); response.Code != http.StatusAccepted || location == "" || location == tariffRollbackRoute+"/"+fixtures[0].id {
		test.Fatalf("expired key did not admit fresh work: %d, Location %q, %s", response.Code, response.Header().Get("Location"), response.Body)
	}
}
