package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

const tariffRollbackRoute = "/cities/lisbon/tariff-rollbacks"
const privateRollbackDetail = "private revision diagnostic"
const crashPointEnv = "SC_TRACKED_CRASH_POINT"
const crashDBEnv = "SC_TRACKED_CRASH_DATABASE"
const crashDBUserEnv = "SC_TRACKED_CRASH_LOGIN"
const crashDBAuthEnv = "SC_TRACKED_CRASH_AUTH"

type rollbackInput struct {
	Revision string `json:"revision"`
}

type rollbackWork func(context.Context, factory.Env, rollbackInput) error

type admissionJobs struct{ *postgres.Jobs }

func (admissionJobs) Start(context.Context) error { return nil }

func trackedService(test *testing.T, ctx context.Context, store platform.Store, jobs platform.TrackedJobs, attempts int, work rollbackWork) factory.Service {
	test.Helper()
	return mountRollback(test, ctx, store, jobs, attempts, work, nil)
}

func mountRollback(test *testing.T, ctx context.Context, store platform.Store, jobs platform.TrackedJobs, attempts int, work rollbackWork, prepare func(context.Context, app.Services, rollbackInput) (string, error)) factory.Service {
	test.Helper()
	deps := platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central"}, Store: store, Jobs: jobs, Operations: postgres.Operations{}, Logger: &fake.Logger{},
		Tokens: fake.Tokens{"member": {UserID: "ana", Grants: map[string][]string{"lisbon": {"write"}}}},
	}
	instance, err := app.Build(deps, func(runtime *factory.Runtime, service *factory.Service, services app.Services) error {
		var preparation factory.Preparation[rollbackInput]
		if prepare != nil {
			services.Logger = runtime.Deps.Logger
			preparation = factory.PrepareWork(services, prepare, processRollback)
		}
		service.FeatureEvents["rollback-city-tariffs"] = []string{"tariff-rollback"}
		return factory.Serve(runtime, service, factory.Endpoint[rollbackInput, struct{}, struct{}]{
			Name: "rollback-city-tariffs", Route: "POST /cities/{city}/tariff-rollbacks", Permission: "write",
			Tenant: factory.TenantSource{From: "path", Param: "city"}, Capacity: &factory.Capacity{Waiting: 1, Workers: 1},
			Tracked: &factory.TrackedSettings{Route: "GET /cities/{city}/tariff-rollbacks/{operation}", Attempts: attempts,
				Timeout: 10 * time.Second, Retain: time.Hour},
			Validate: func(rollbackInput) error { return nil }, Authorize: func(platform.Identity, struct{}, rollbackInput) error { return nil },
			Process: work, Prepare: preparation,
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := instance.Start(ctx); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := instance.Stop(stop); err != nil {
			test.Error(err)
		}
	})
	return instance
}

func trackedRequest(ctx context.Context, handler http.Handler, method string, path string, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer member")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(platform.TraceHeader, "tariff-rollback-trace")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func submitRollback(test *testing.T, ctx context.Context, handler http.Handler) string {
	test.Helper()
	response := trackedRequest(ctx, handler, http.MethodPost, tariffRollbackRoute, `{"revision":"private revision diagnostic"}`)
	location := response.Header().Get("Location")
	if response.Code != http.StatusAccepted || !strings.HasPrefix(location, tariffRollbackRoute+"/") {
		test.Fatalf("submission = %d, Location %q, %s", response.Code, location, response.Body)
	}
	return location
}

func writeRollback(ctx context.Context, env factory.Env, input rollbackInput) error {
	id := factory.OperationID(ctx)
	if id == "" || env.Caller.UserID != "ana" || env.Caller.Tenant != "lisbon" || platform.TraceID(ctx) != "tariff-rollback-trace" || input.Revision != privateRollbackDetail {
		return errors.New("worker lost its accepted command context")
	}
	if _, err := env.Tx.Put("tariff-revisions", id+"/"+env.NewID(), input, platform.Any); err != nil {
		return err
	}
	return env.Publish("tariff-rollback", map[string]string{"operation": id})
}

func assertRollbackEffects(test *testing.T, ctx context.Context, pool *pgxpool.Pool, location string, want int) {
	test.Helper()
	var effects, events int
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM public.documents WHERE name = 'tariff-revisions' AND starts_with(key, $1 || '/')),
			(SELECT count(*) FROM public.outbox_messages WHERE topic = 'tariff-rollback' AND body->>'operation' = $1
				AND trace_id = 'tariff-rollback-trace')`, strings.TrimPrefix(location, tariffRollbackRoute+"/")).Scan(&effects, &events)
	})
	if err != nil || effects != want || events != want {
		test.Fatalf("committed effects = %d, outbox records = %d, want %d each (error %v)", effects, events, want, err)
	}
}

func waitForRollbackJob(test *testing.T, ctx context.Context, pool *pgxpool.Pool, state string, attempts int) {
	test.Helper()
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	for {
		var got string
		var attempted int
		err := pool.QueryRow(ctx, "SELECT state::text, attempt FROM public.river_job WHERE queue = 'rollback-city-tariffs'").Scan(&got, &attempted)
		if err != nil {
			test.Fatal(err)
		}
		if got == state {
			if attempted != attempts {
				test.Fatalf("job attempts = %d, want %d", attempted, attempts)
			}
			return
		}
		select {
		case <-ctx.Done():
			test.Fatalf("job state = %s, want %s: %v", got, state, ctx.Err())
		case <-ticks.C:
		}
	}
}

func assertRollbackStatus(test *testing.T, ctx context.Context, handler http.Handler, location string, wantState string, wantCode string) {
	test.Helper()
	response := trackedRequest(ctx, handler, http.MethodGet, location, "")
	var status platform.Status
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &status) != nil {
		test.Fatalf("status response = %d, %s", response.Code, response.Body)
	}
	var code string
	if status.Error != nil {
		code = status.Error.Code
	}
	terminal := wantState == "failed" || wantState == "succeeded"
	if status.State != wantState || code != wantCode || status.ID != strings.TrimPrefix(location, tariffRollbackRoute+"/") ||
		status.AcceptedAt.IsZero() || status.StartedAt == nil || (status.FinishedAt != nil) != terminal ||
		strings.Contains(response.Body.String(), privateRollbackDetail) {
		test.Fatalf("status = %s, want state %q and code %q with timestamps and no private detail", response.Body, wantState, wantCode)
	}
}

func prepareRollback(wantID string, calls *atomic.Int32) func(context.Context, app.Services, rollbackInput) (string, error) {
	return func(ctx context.Context, services app.Services, input rollbackInput) (string, error) {
		if factory.OperationID(ctx) != wantID || platform.TraceID(ctx) != "tariff-rollback-trace" || input.Revision != privateRollbackDetail || services.Logger == nil {
			return "", errors.New("Prepare lost the accepted command context")
		}
		calls.Add(1)
		return factory.OperationID(ctx), nil
	}
}

func processRollback(ctx context.Context, env factory.Env, input rollbackInput, prepared string) error {
	if prepared != factory.OperationID(ctx) || prepared == "" {
		return errors.New("Process lost its prepared operation key")
	}
	return writeRollback(ctx, env, input)
}

func TestTrackedCrashAfterPrepare(test *testing.T) {
	if point := os.Getenv(crashPointEnv); point != "" {
		pool := crashWorkerPool(test)
		jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
		store := &crashStore{Store: postgres.New(pool), point: point}
		mountRollback(test, test.Context(), store, jobs, 3, nil, prepareRollback(os.Getenv("SC_PREPARED_ID"), &store.prepared))
		<-test.Context().Done()
		return
	}
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test)
	store := postgres.New(pool)
	config := river.Config{TestOnly: true}
	admission := trackedService(test, ctx, store, admissionJobs{postgres.NewWorkerJobs(pool, config)}, 3, writeRollback)
	location := submitRollback(test, ctx, admission.HTTP)
	id := strings.TrimPrefix(location, tariffRollbackRoute+"/")
	crashRiverWorker(test, ctx, pool, "after-prepare", "TestTrackedCrashAfterPrepare", "SC_PREPARED_ID="+id)
	waitForRollbackJob(test, ctx, pool, "running", 1)
	assertRollbackEffects(test, ctx, pool, location, 0)
	ageInterruptedJob(test, ctx, pool, "rollback-city-tariffs")
	var calls atomic.Int32
	mountRollback(test, ctx, store, postgres.NewWorkerJobs(pool, config), 3, nil, prepareRollback(id, &calls))
	waitForRollbackJob(test, ctx, pool, "completed", 2)
	if calls.Load() != 1 {
		test.Fatalf("Prepare ran %d times after restart, want one", calls.Load())
	}
	assertRollbackEffects(test, ctx, pool, location, 1)
	assertRollbackStatus(test, ctx, admission.HTTP, location, "succeeded", "")
}

func TestProcessCrashBoundaries(test *testing.T) {
	if point := os.Getenv(crashPointEnv); point != "" {
		runCrashWorker(test, point)
		return
	}
	for _, point := range []string{"before-work", "before-commit", "after-commit"} {
		test.Run(point, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
			defer cancel()
			pool := storetest.New(test)
			store := postgres.New(pool)
			config := river.Config{TestOnly: true}
			admission := trackedService(test, ctx, store, admissionJobs{postgres.NewWorkerJobs(pool, config)}, 3, writeRollback)
			location := submitRollback(test, ctx, admission.HTTP)

			crashTrackedWorker(test, ctx, pool, point)
			switch point {
			case "after-commit":
				waitForRollbackJob(test, ctx, pool, "completed", 1)
				assertRollbackEffects(test, ctx, pool, location, 1)
				assertRollbackStatus(test, ctx, admission.HTTP, location, "succeeded", "")
				retryRollbackJob(test, ctx, pool, "rollback-city-tariffs")
			default:
				waitForRollbackJob(test, ctx, pool, "running", 1)
				assertRollbackEffects(test, ctx, pool, location, 0)
				assertRollbackStatus(test, ctx, admission.HTTP, location, "running", "")
				if point == "before-work" {
					// Model a rescued job waiting for its retry before any status lookup repairs accounting.
					_, err := pool.Exec(ctx, `UPDATE public.river_job SET state = 'retryable', scheduled_at = now() + interval '1 hour'
						WHERE queue = 'rollback-city-tariffs' AND state = 'running'`)
					if err != nil {
						test.Fatal(err)
					}
					waitForRollbackJob(test, ctx, pool, "retryable", 1)
					response := trackedRequest(ctx, admission.HTTP, http.MethodPost, tariffRollbackRoute, `{"revision":"private revision diagnostic"}`)
					if response.Code != http.StatusServiceUnavailable {
						test.Fatalf("delayed retry did not hold capacity: %d %s", response.Code, response.Body)
					}
					retryRollbackJob(test, ctx, pool, "rollback-city-tariffs")
				} else {
					ageInterruptedJob(test, ctx, pool, "rollback-city-tariffs")
				}
			}
			trackedService(test, ctx, store, postgres.NewWorkerJobs(pool, config), 3, writeRollback)
			waitForRollbackJob(test, ctx, pool, "completed", 2)
			assertRollbackEffects(test, ctx, pool, location, 1)
			assertRollbackStatus(test, ctx, admission.HTTP, location, "succeeded", "")
		})
	}
}

func retryRollbackJob(test *testing.T, ctx context.Context, pool *pgxpool.Pool, queue string) {
	test.Helper()
	var id int64
	if err := pool.QueryRow(ctx, "SELECT id FROM public.river_job WHERE queue = $1", queue).Scan(&id); err != nil {
		test.Fatal(err)
	}
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{Schema: "public"})
	if err != nil {
		test.Fatal(err)
	}
	if _, err := client.JobRetry(ctx, id); err != nil {
		test.Fatal(err)
	}
}

func TestTerminalOperationStatus(test *testing.T) {
	for _, fixture := range []struct {
		name, riverState, code    string
		budget, attempts, effects int
	}{
		{"transient", "completed", "", 3, 2, 1},
		{"refusal", "cancelled", "refused", 3, 1, 0},
		{"discard", "discarded", "discarded", 2, 2, 0},
		{"interrupted-failure", "discarded", "discarded", 1, 1, 0},
		{"interrupted-acknowledgement", "cancelled", "refused", 3, 2, 0},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
			defer cancel()
			pool := storetest.New(test)
			store := postgres.New(pool)
			config := river.Config{TestOnly: true}
			var calls atomic.Int32
			process := func(ctx context.Context, env factory.Env, input rollbackInput) error {
				if err := writeRollback(ctx, env, input); err != nil {
					return err
				}
				if fixture.name == "refusal" {
					return factory.Forbidden(privateRollbackDetail)
				}
				if fixture.name == "transient" && calls.Add(1) > 1 {
					return nil
				}
				return fmt.Errorf("%w: %s", platform.ErrUnavailable, privateRollbackDetail)
			}
			admission := trackedService(test, ctx, store, admissionJobs{postgres.NewWorkerJobs(pool, config)}, fixture.budget, process)
			location := submitRollback(test, ctx, admission.HTTP)
			if strings.HasPrefix(fixture.name, "interrupted-") {
				crashTrackedWorker(test, ctx, pool, fixture.name)
				waitForRollbackJob(test, ctx, pool, "running", 1)
				if fixture.name == "interrupted-acknowledgement" {
					assertRollbackStatus(test, ctx, admission.HTTP, location, "failed", "refused")
				}
				ageInterruptedJob(test, ctx, pool, "rollback-city-tariffs")
			}
			trackedService(test, ctx, store, postgres.NewWorkerJobs(pool, config), fixture.budget, process)
			waitForRollbackJob(test, ctx, pool, fixture.riverState, fixture.attempts)
			assertRollbackEffects(test, ctx, pool, location, fixture.effects)
			state := "failed"
			if fixture.effects == 1 {
				state = "succeeded"
			}
			assertRollbackStatus(test, ctx, admission.HTTP, location, state, fixture.code)
			submitRollback(test, ctx, admission.HTTP)
		})
	}
}

func ageInterruptedJob(test *testing.T, ctx context.Context, pool *pgxpool.Pool, queue string) {
	test.Helper()
	result, err := pool.Exec(ctx, "UPDATE public.river_job SET attempted_at = now() - interval '2 hours' WHERE queue = $1 AND state = 'running'", queue)
	if err != nil || result.RowsAffected() != 1 {
		test.Fatalf("age crashed attempt on %s: changed %d rows, error = %v, want one row", queue, result.RowsAffected(), err)
	}
}

func crashTrackedWorker(test *testing.T, ctx context.Context, pool *pgxpool.Pool, point string) {
	test.Helper()
	crashRiverWorker(test, ctx, pool, point, "TestProcessCrashBoundaries")
}

func crashRiverWorker(test *testing.T, ctx context.Context, pool *pgxpool.Pool, point, selector string, extraEnv ...string) {
	test.Helper()
	binary, err := os.Executable()
	if err != nil {
		test.Fatal(err)
	}
	output, childOutput, err := os.Pipe()
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = output.Close() }()
	defer func() { _ = childOutput.Close() }()
	childInput, input, err := os.Pipe()
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = input.Close() }()
	defer func() { _ = childInput.Close() }()
	stderr, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = stderr.Close() }()

	// Execute the current test image directly with a fixed test selector.
	connection := pool.Config().ConnConfig
	env := append(os.Environ(), crashPointEnv+"="+point, crashDBEnv+"="+connection.Database,
		crashDBUserEnv+"="+connection.User, crashDBAuthEnv+"="+connection.Password)
	worker, err := os.StartProcess(binary, []string{binary, "-test.run=^" + selector + "$"}, &os.ProcAttr{
		Env:   append(env, extraEnv...),
		Files: []*os.File{childInput, childOutput, stderr},
	})
	if err != nil {
		test.Fatal(err)
	}
	_ = childInput.Close()
	_ = childOutput.Close()
	stop := context.AfterFunc(ctx, func() { _ = worker.Kill() })
	defer stop()
	var state *os.ProcessState
	defer func() {
		if state == nil {
			_ = worker.Kill()
			_, _ = worker.Wait()
		}
	}()
	events := bufio.NewReader(output)
	if point == "after-commit" {
		line, readError := events.ReadString('\n')
		if readError != nil || line != "attempt started\n" {
			test.Fatalf("worker did not start its attempt: %v", readError)
		}
		waitForRollbackJob(test, ctx, pool, "running", 1)
		if _, writeError := input.Write([]byte{1}); writeError != nil {
			test.Fatal(writeError)
		}
	}
	line, readError := events.ReadString('\n')
	killError := worker.Kill()
	state, waitError := worker.Wait()
	if readError != nil || line != "crash boundary reached\n" || killError != nil || waitError != nil || state.Success() {
		test.Fatalf("worker output at %q = %q, want crash marker: %v / %v / %v", point, line, readError, killError, waitError)
	}
}

type crashStore struct {
	platform.Store
	point        string
	transactions atomic.Int32
	prepared     atomic.Int32
}

func reachCrashBoundary(ctx context.Context) {
	fmt.Println("crash boundary reached")
	<-ctx.Done()
}

func (store *crashStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	if _, err := river.ClientFromContextSafely[pgx.Tx](ctx); err != nil {
		return store.Store.Transaction(ctx, options, work)
	}
	attempt := store.transactions.Add(1)
	if store.point == "interrupted-failure" && attempt == 3 || store.point == "after-prepare" && attempt == 2 && store.prepared.Load() == 1 {
		reachCrashBoundary(ctx)
	}
	err := store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		err := work(tx)
		if err == nil && store.point == "before-commit" && attempt == 2 {
			reachCrashBoundary(ctx)
			return ctx.Err()
		}
		return err
	})
	if err == nil && (store.point == "after-commit" && attempt == 2 || store.point == "interrupted-acknowledgement" && attempt == 3) {
		reachCrashBoundary(ctx)
	}
	return err
}

func crashWorkerPool(test *testing.T) *pgxpool.Pool {
	test.Helper()
	config, err := pgxpool.ParseConfig(os.Getenv("STORETEST_DATABASE_URL"))
	if err != nil {
		test.Fatal("invalid fixture connection configuration")
	}
	config.ConnConfig.Database = os.Getenv(crashDBEnv)
	config.ConnConfig.User = os.Getenv(crashDBUserEnv)
	config.ConnConfig.Password = os.Getenv(crashDBAuthEnv)
	config.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
		_, roleError := connection.Exec(ctx, "SET ROLE service_contracts_app")
		return roleError
	}
	pool, err := pgxpool.NewWithConfig(test.Context(), config)
	if err != nil {
		test.Fatal("cannot create crash worker pool")
	}
	test.Cleanup(pool.Close)
	return pool
}

func runCrashWorker(test *testing.T, point string) {
	pool := crashWorkerPool(test)
	jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
	store := &crashStore{Store: postgres.New(pool), point: point}
	trackedService(test, test.Context(), store, jobs, 3, func(ctx context.Context, env factory.Env, input rollbackInput) error {
		if point == "before-work" {
			reachCrashBoundary(ctx)
			return ctx.Err()
		}
		if point == "after-commit" {
			fmt.Println("attempt started")
			if _, err := bufio.NewReader(os.Stdin).ReadByte(); err != nil {
				return err
			}
		}
		if err := writeRollback(ctx, env, input); err != nil {
			return err
		}
		if strings.HasPrefix(point, "interrupted-") {
			return factory.Forbidden(privateRollbackDetail)
		}
		return nil
	})
	<-test.Context().Done()
}

func TestTrackedBodyCommandSurvivesWorkerRestart(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test)
	store := postgres.New(pool)
	config := river.Config{TestOnly: true}
	admission := trackedService(test, ctx, store, admissionJobs{postgres.NewWorkerJobs(pool, config)}, 3, writeRollback)
	location := submitRollback(test, ctx, admission.HTTP)
	if err := admission.Stop(ctx); err != nil {
		test.Fatal(err)
	}
	worker := trackedService(test, ctx, store, postgres.NewWorkerJobs(pool, config), 3, writeRollback)
	waitForRollbackJob(test, ctx, pool, "completed", 1)
	assertRollbackEffects(test, ctx, pool, location, 1)
	assertRollbackStatus(test, ctx, worker.HTTP, location, "succeeded", "")
}
