package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	rebalance "github.com/fernandocamargo/contracts-experiment/service-contracts/features/rebalance-zone-prices"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/flags"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const (
	rebalanceFlow         = "rebalance-zone-prices"
	rebalanceTopic        = "zone-rebalance.completed"
	rebalanceRequest      = "zone-rebalance.requested"
	rebalanceNotification = "zone-prices.rebalanced"
	rebalanceSubmit       = "/cities/lisbon/zones/central/rebalance-prices"
	rebalanceStatus       = "/cities/lisbon/zone-rebalances/"
	rebalanceSink         = "zone-rebalance"
)

func rebalanceDependencies(pool *pgxpool.Pool, work bool) platform.Dependencies {
	deps := sampleSizeDependencies(pool, work)
	deps.Intervals = map[string]time.Duration{
		rebalanceFlow + ".sweep": time.Hour, "retainSent": 24 * time.Hour, "alertAfter": time.Hour, "alertEvery": time.Hour,
	}
	deps.Deliveries = postgres.New(pool)
	deps.Queue = &fake.Queue{Topics: map[string]bool{rebalanceTopic: true}}
	return deps
}

func rebalanceEndpoint() factory.FlowEndpoint[rebalance.Input, rebalance.State, rebalance.Result] {
	return factory.FlowEndpoint[rebalance.Input, rebalance.State, rebalance.Result]{
		Name: rebalanceFlow, Mode: "event", Topic: rebalanceTopic, Attempts: 3, StateVersion: 1,
		Route: "POST /cities/{city}/zones/{zoneId}/rebalance-prices", StatusRoute: "GET /cities/{city}/zone-rebalances/{runId}",
		Tenant: factory.TenantSource{From: "path", Param: "city"}, Permission: "write", MaxAge: time.Hour, Retain: time.Hour,
		GuardRow: "price_pilots", GuardParam: "zoneId",
		Bind: func(input *rebalance.Input, request *http.Request) error {
			input.ZoneID = request.PathValue("zoneId")
			return nil
		},
		Validate: rebalance.Validate, Authorize: rebalance.Authorize, Same: rebalance.Same, Begin: rebalance.Begin,
		Event: factory.DecodeFlowEvent(rebalance.Correlate, rebalance.Complete),
	}
}

func startRebalance(test *testing.T, deps platform.Dependencies, endpoint factory.FlowEndpoint[rebalance.Input, rebalance.State, rebalance.Result]) factory.Service {
	test.Helper()
	return check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			service.FeatureEvents[rebalanceFlow] = []string{rebalanceRequest, rebalanceNotification}
			service.OutboxRoutes[rebalanceRequest] = []string{rebalanceSink}
			service.OutboxRoutes[rebalanceNotification] = []string{relaySinkName}
			service.OutboxAttempts[rebalanceSink], service.OutboxAttempts[relaySinkName] = 2, 1
			service.OutboxWorkers[rebalanceSink], service.OutboxWorkers[relaySinkName] = 1, 1
			if endpoint.AuditSettings.Action != "" {
				mountFlowAuditSink(service)
			}
			return factory.ServeFlow(runtime, service, endpoint)
		})
	})
}

func rebalanceRequestHTTP(test *testing.T, service factory.Service, key string) *httptest.ResponseRecorder {
	test.Helper()
	return check.Request(test.Context(), service, http.MethodPost, rebalanceSubmit, "officer", `{"occupancyPercent":72}`,
		[2]string{"Idempotency-Key", key})
}

func submitRebalance(test *testing.T, service factory.Service, key string) string {
	test.Helper()
	response := rebalanceRequestHTTP(test, service, key)
	answer := check.Decode[platform.Status](test, response)
	if response.Code != http.StatusAccepted || answer.ID == "" || answer.State != "pending" || response.Header().Get("Location") != rebalanceStatus+answer.ID {
		test.Fatalf("rebalance submit = %d %s, Location %q, want 202 and a pending run", response.Code, response.Body, response.Header().Get("Location"))
	}
	return answer.ID
}

func readRebalance(test *testing.T, deps platform.Dependencies, id string) platform.FlowRun {
	test.Helper()
	var run platform.FlowRun
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) (err error) {
		run, err = deps.Flows.Lookup(test.Context(), tx, rebalanceFlow, id)
		return err
	})
	return run
}

func reviseRebalance(test *testing.T, deps platform.Dependencies, id string, change func(*platform.FlowRun)) {
	test.Helper()
	ctx := test.Context()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run, err := deps.Flows.Lock(ctx, tx, rebalanceFlow, id)
		if err != nil {
			return err
		}
		change(&run)
		return deps.Flows.Save(ctx, tx, run)
	})
}

func deliverRebalance(test *testing.T, service factory.Service, id, tenant, body string, attempt int) error {
	test.Helper()
	return check.Deliver(test.Context(), service, platform.Message{
		ID: id, Topic: rebalanceTopic, Tenant: tenant, Body: []byte(body), Attempt: attempt,
	})
}

func rebalanceBody(id string) string { return fmt.Sprintf(`{"runId":%q,"hourlyRate":350}`, id) }

func ackRebalance(test *testing.T, service factory.Service, id string) {
	test.Helper()
	if err := deliverRebalance(test, service, factory.NewID(), "", rebalanceBody(id), 1); err != nil {
		test.Fatalf("completion of %s = %v, want acknowledgement", id, err)
	}
}

func rebalanceJob(test *testing.T, admin *pgxpool.Pool, delivery string) platform.JobRef {
	test.Helper()
	job := platform.JobRef{Queue: rebalanceSink}
	if err := admin.QueryRow(test.Context(), "SELECT job_id FROM public.outbox_deliveries WHERE tenant = 'lisbon' AND id = $1 AND sink = $2",
		delivery, rebalanceSink).Scan(&job.ID); err != nil {
		test.Fatalf("request delivery %q has no matching outbox job: %v", delivery, err)
	}
	return job
}

func expectRebalanceDelivery(test *testing.T, deps platform.Dependencies, id, state, code string) {
	test.Helper()
	status, err := deps.Deliveries.Status(test.Context(), "lisbon", id)
	if err != nil || status.State != state || status.ErrorCode != code {
		test.Fatalf("delivery %s = %+v, error %v, want %s/%q", id, status, err, state, code)
	}
}

func countRebalanceEffects(test *testing.T, admin *pgxpool.Pool, deliveries, notifications, guards int) {
	test.Helper()
	var gotDeliveries, gotNotifications, gotGuards, markers, tracked int
	err := admin.QueryRow(test.Context(), `SELECT
		(SELECT count(*) FROM public.outbox_deliveries),
		(SELECT count(*) FROM public.outbox_deliveries d
		 JOIN public.outbox_messages m ON (d.tenant, d.message_id) = (m.tenant, m.id)
		 WHERE d.sink = 'tariff-changes' AND m.topic = $1),
		(SELECT count(*) FROM public.flow_guards),
		(SELECT count(*) FROM public.documents WHERE name = $2),
		(SELECT count(*) FROM public.river_job WHERE kind = 'tracked_process')`,
		rebalanceNotification, documents.Handled).Scan(&gotDeliveries, &gotNotifications, &gotGuards, &markers, &tracked)
	if err != nil || gotDeliveries != deliveries || gotNotifications != notifications || gotGuards != guards || markers != 0 || tracked != 0 {
		test.Fatalf("deliveries=%d notifications=%d guards=%d handled markers=%d tracked jobs=%d, error %v, want %d/%d/%d/0/0",
			gotDeliveries, gotNotifications, gotGuards, markers, tracked, err, deliveries, notifications, guards)
	}
}

func TestRebalanceZonePricesLifecycle(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	deps := rebalanceDependencies(pool, true)
	received := make(chan relayAcceptance, 1)
	deps.Sinks = resendSinks{
		rebalanceSink: relaySink(func(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
			select {
			case received <- acceptance(ctx, event, delivery):
			default:
				test.Errorf("extra send for request delivery %s", delivery.ID)
			}
			return nil
		}),
		relaySinkName: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil }),
	}
	service := check.Start(test, deps, rebalance.NewService)
	id := submitRebalance(test, service, "central")
	run := readRebalance(test, deps, id)
	job := rebalanceJob(test, admin, run.DeliveryID)
	waitDispatchJob(test, pool, job, "completed", 1)
	expectRebalanceDelivery(test, deps, run.DeliveryID, "sent", "")
	countRebalanceEffects(test, admin, 1, 0, 0)
	dispatched := readRebalance(test, deps, id)
	if dispatched.State != "running" || dispatched.StartedAt.IsZero() || dispatched.Job.ID != 0 {
		test.Fatalf("dispatched run = %+v, want running with a start time and no tracked job", dispatched)
	}
	var receipt relayAcceptance
	select {
	case receipt = <-received:
	default:
		test.Fatal("relay completed the request job without sending it")
	}
	var request rebalance.State
	want := rebalance.State{RunID: id, City: "lisbon", ZoneID: "central", OccupancyPercent: 72}
	if err := json.Unmarshal([]byte(receipt.Body), &request); err != nil || request != want || receipt.Delivery != run.DeliveryID {
		test.Fatalf("sent request %+v with delivery %s, error %v, want %+v/%s", request, receipt.Delivery, err, want, run.DeliveryID)
	}
	if err := deliverRebalance(test, service, "invalid-rate", "", fmt.Sprintf(`{"runId":%q,"hourlyRate":0}`, id), 1); err != nil {
		test.Fatalf("invalid rate = %v, want dead letter acknowledgement", err)
	}
	dead := deps.Queue.(*fake.Queue).DeadLetters()
	if len(dead) != 1 || !strings.Contains(dead[0].Reason, "hourlyRate") {
		test.Fatalf("invalid rate dead letters = %+v, want one hourlyRate field error", dead)
	}
	ackRebalance(test, service, id)
	response := check.Request(test.Context(), service, http.MethodGet, rebalanceStatus+id, "officer", "")
	answer := check.Decode[platform.Status](test, response)
	var result rebalance.Result
	if err := json.Unmarshal(answer.Result, &result); err != nil || response.Code != http.StatusOK || answer.State != "completed" || result.HourlyRate != 350 {
		test.Fatalf("rebalance status = %d %s, error %v, want completed at 350 cents", response.Code, response.Body, err)
	}
	var notification string
	if err := admin.QueryRow(test.Context(), "SELECT id FROM public.outbox_deliveries WHERE sink = $1", relaySinkName).Scan(&notification); err != nil {
		test.Fatalf("read notification delivery: %v", err)
	}
	awaitStatus(test, "sent notification", func() bool {
		status, err := deps.Deliveries.Status(test.Context(), "lisbon", notification)
		return err == nil && status.State == "sent" && status.Attempts == 1
	})
	countRebalanceEffects(test, admin, 2, 1, 0)
}

type rebalanceLockHook struct {
	platform.Flows
	beforeLock func(context.Context, string) error
}

func (flows rebalanceLockHook) LockByDelivery(ctx context.Context, tx platform.Tx, feature, id string) (platform.FlowRun, error) {
	if err := flows.beforeLock(ctx, id); err != nil {
		return platform.FlowRun{}, err
	}
	return flows.Flows.LockByDelivery(ctx, tx, feature, id)
}

func TestEventFlowCompletesBeforeRelay(test *testing.T) {
	for _, afterFinish := range []bool{false, true} {
		test.Run(fmt.Sprintf("after_finish_%t", afterFinish), func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
			defer cancel()
			pool := storetest.New(test)
			admin := storetest.Admin(test, pool)
			deps := rebalanceDependencies(pool, true)
			paused, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			pause := func(ctx context.Context) error {
				close(paused)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			var sends, locks atomic.Int32
			var requestDelivery atomic.Pointer[string]
			if afterFinish {
				deps.Flows = rebalanceLockHook{Flows: deps.Flows, beforeLock: func(ctx context.Context, id string) error {
					if request := requestDelivery.Load(); request != nil && *request == id && locks.Add(1) == 1 {
						return pause(ctx)
					}
					return nil
				}}
			}
			deps.Sinks = resendSinks{
				rebalanceSink: relaySink(func(ctx context.Context, _ platform.Outbound, delivery platform.Delivery) error {
					if sends.Add(1) == 1 {
						requestDelivery.Store(&delivery.ID)
						if !afterFinish {
							return pause(ctx)
						}
					}
					return nil
				}),
				relaySinkName: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil }),
			}
			service := check.Start(test, deps, rebalance.NewService)
			id := submitRebalance(test, service, "central")
			run := readRebalance(test, deps, id)
			job := rebalanceJob(test, admin, run.DeliveryID)
			select {
			case <-paused:
			case <-ctx.Done():
				test.Fatalf("relay did not reach race boundary: %v", ctx.Err())
			}
			ackRebalance(test, service, id)
			completed := readRebalance(test, deps, id)
			unblock()
			waitDispatchJob(test, pool, job, "completed", 1)
			ackRebalance(test, service, id)
			final := readRebalance(test, deps, id)
			if final.State != "completed" || final.Version != completed.Version || sends.Load() != 1 || afterFinish && locks.Load() != 2 {
				test.Fatalf("run after relay and repeat = %+v, previous version %d, sends=%d locks=%d, want unchanged completion and one send",
					final, completed.Version, sends.Load(), locks.Load())
			}
			expectRebalanceDelivery(test, deps, run.DeliveryID, "sent", "")
			countRebalanceEffects(test, admin, 2, 1, 0)
		})
	}
}

func TestEventFlowRelayFailureReleasesGuard(test *testing.T) {
	for _, fixture := range []struct {
		code, jobState string
		failure        error
		attempts       int
	}{
		{"refused", "cancelled", platform.ErrRejected, 1},
		{"exhausted", "discarded", platform.ErrUnavailable, 2},
	} {
		test.Run(fixture.code, func(test *testing.T) {
			pool := sampleSizePool(test)
			admin := storetest.Admin(test, pool)
			deps := rebalanceDependencies(pool, true)
			deps.Sinks = resendSinks{
				rebalanceSink: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return fixture.failure }),
				relaySinkName: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil }),
			}
			service := startRebalance(test, deps, rebalanceEndpoint())
			id := submitRebalance(test, service, "central")
			run := readRebalance(test, deps, id)
			job := rebalanceJob(test, admin, run.DeliveryID)
			waitDispatchJob(test, pool, job, fixture.jobState, fixture.attempts)
			expectRebalanceDelivery(test, deps, run.DeliveryID, "failed", fixture.code)
			failed := readRebalance(test, deps, id)
			ackRebalance(test, service, id)
			if repeat := readRebalance(test, deps, id); repeat.State != "failed" || repeat.FailureCode != fixture.code || repeat.Version != failed.Version {
				test.Fatalf("run after failed dispatch and completion = %+v, want failed/%s at version %d", repeat, fixture.code, failed.Version)
			}
			countRebalanceEffects(test, admin, 1, 0, 0)
		})
	}
}

func TestEventFlowRelayEndsUnreadableRun(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	submitting := rebalanceDependencies(pool, false)
	submission := startRebalance(test, submitting, rebalanceEndpoint())
	id := submitRebalance(test, submission, "central")
	reviseRebalance(test, submitting, id, func(run *platform.FlowRun) { run.StateData = []byte(`"unreadable"`) })
	job := rebalanceJob(test, admin, readRebalance(test, submitting, id).DeliveryID)
	if err := submission.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}

	deps := rebalanceDependencies(pool, true)
	reader := sdkmetric.NewManualReader()
	deps.Meter = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("flow-test")
	deps.Sinks = resendSinks{
		rebalanceSink: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil }),
		relaySinkName: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil }),
	}
	startRebalance(test, deps, rebalanceEndpoint())
	waitDispatchJob(test, pool, job, "completed", 1)
	run := readRebalance(test, deps, id)
	expectRebalanceDelivery(test, deps, run.DeliveryID, "sent", "")
	if run.State != "failed" || run.FailureCode != "invalid_state_data" {
		test.Fatalf("unreadable run after relay = %+v, want failed with code invalid_state_data", run)
	}
	countRebalanceEffects(test, admin, 1, 0, 0)
	awaitStatus(test, "one counted transition", func() bool { return flowTransitions(test, reader) == 1 })
}

func flowTransitions(test *testing.T, reader sdkmetric.Reader) int64 {
	test.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(test.Context(), &data); err != nil {
		test.Fatal(err)
	}
	var count int64
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name == "flow_transitions_total" {
				for _, point := range instrument.Data.(metricdata.Sum[int64]).DataPoints {
					count += point.Value
				}
			}
		}
	}
	return count
}

func TestEventFlowMessageFailures(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	deps := rebalanceDependencies(pool, false)
	queue := deps.Queue.(*fake.Queue)
	service := startRebalance(test, deps, rebalanceEndpoint())
	id := submitRebalance(test, service, "central")
	for index, message := range []struct{ id, tenant, body string }{
		{"bad-json", "", `{`},
		{"empty-run-id", "", rebalanceBody("")},
		{"wrong-city", "porto", rebalanceBody(id)},
	} {
		err := deliverRebalance(test, service, message.id, message.tenant, message.body, 1)
		dead := queue.DeadLetters()
		if err != nil || len(dead) != index+1 || dead[index].Message.ID != message.id {
			test.Fatalf("first %s delivery = %v, dead letters %+v, want one new dead letter", message.id, err, dead)
		}
	}
	for attempt := 1; attempt <= 3; attempt++ {
		err := deliverRebalance(test, service, "unknown", "porto", rebalanceBody("unknown"), attempt)
		dead := queue.DeadLetters()
		if attempt < 3 && (!errors.Is(err, platform.ErrNotFound) || len(dead) != 3) ||
			attempt == 3 && (err != nil || len(dead) != 4 || dead[3].Message.ID != "unknown") {
			test.Fatalf("unknown run at attempt %d = %v, dead letters %+v, want retry before attempt 3 and then a dead letter", attempt, err, dead)
		}
	}
	reviseRebalance(test, deps, id, func(run *platform.FlowRun) { run.StateVersion++ })
	newer := readRebalance(test, deps, id)
	for attempt := 1; attempt <= 5; attempt++ {
		if err := deliverRebalance(test, service, "newer", "", rebalanceBody(id), attempt); !errors.Is(err, factory.ErrNewerStateVersion) {
			test.Fatalf("newer run attempt %d = %v, want ErrNewerStateVersion", attempt, err)
		}
	}
	if after := readRebalance(test, deps, id); after.State != "pending" || after.Version != newer.Version || len(queue.DeadLetters()) != 4 {
		test.Fatalf("newer run after retries = %+v, dead letters %d, want pending at version %d and four prior dead letters", after, len(queue.DeadLetters()), newer.Version)
	}
	countRebalanceEffects(test, admin, 1, 0, 1)
}

func TestEventFlowAcknowledgesReadyExpiredAndUnreadableRuns(test *testing.T) {
	for _, fixture := range []struct {
		state, code   string
		notifications int
		guards        int
	}{
		{"ready", "", 1, 1},
		{"timed_out", "", 0, 0},
		{"failed", "invalid_state_data", 0, 0},
	} {
		test.Run(fixture.state, func(test *testing.T) {
			pool := sampleSizePool(test)
			admin := storetest.Admin(test, pool)
			deps := rebalanceDependencies(pool, false)
			endpoint := rebalanceEndpoint()
			if fixture.state == "ready" {
				endpoint.ReviewMaxAge = time.Hour
				endpoint.ApplyRoute = "POST /cities/{city}/zone-rebalances/{runId}/apply"
				endpoint.DiscardRoute = "POST /cities/{city}/zone-rebalances/{runId}/discard"
				endpoint.Apply = func(context.Context, factory.Env, rebalance.State, rebalance.Result) error { return nil }
			}
			service := startRebalance(test, deps, endpoint)
			id := submitRebalance(test, service, "central")
			switch fixture.state {
			case "timed_out":
				reviseRebalance(test, deps, id, func(run *platform.FlowRun) { run.ExpiresAt = deps.Clock.Now() })
			case "failed":
				reviseRebalance(test, deps, id, func(run *platform.FlowRun) { run.StateData = []byte(`"unreadable"`) })
			}
			ackRebalance(test, service, id)
			first := readRebalance(test, deps, id)
			ackRebalance(test, service, id)
			repeat := readRebalance(test, deps, id)
			if repeat.State != fixture.state || repeat.Version != first.Version || repeat.FailureCode != fixture.code {
				test.Fatalf("repeated completion = %+v, want %s/%q at version %d", repeat, fixture.state, fixture.code, first.Version)
			}
			countRebalanceEffects(test, admin, 1+fixture.notifications, fixture.notifications, fixture.guards)
		})
	}
}

func TestEventFlowBeginDeliveryCountRollsBack(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	deps := rebalanceDependencies(pool, false)
	endpoint := rebalanceEndpoint()
	var count int
	endpoint.Begin = func(_ context.Context, env factory.Env, _ string, _ rebalance.Input) (rebalance.State, error) {
		for range count {
			if err := env.Publish(rebalanceRequest, struct{}{}); err != nil {
				return rebalance.State{}, err
			}
		}
		return rebalance.State{}, nil
	}
	service := startRebalance(test, deps, endpoint)
	for _, count = range []int{0, 2} {
		response := rebalanceRequestHTTP(test, service, "central")
		if want := fmt.Sprintf("staged %d deliveries", count); response.Code != http.StatusInternalServerError || !strings.Contains(response.Body.String(), want) {
			test.Fatalf("Begin with %d deliveries = %d %s, want 500 and %q", count, response.Code, response.Body, want)
		}
		var runs, requests, messages int
		err := admin.QueryRow(test.Context(), `SELECT (SELECT count(*) FROM public.flow_runs),
			(SELECT count(*) FROM public.documents WHERE name = $1), (SELECT count(*) FROM public.outbox_messages)`,
			documents.Idempotency).Scan(&runs, &requests, &messages)
		if err != nil || runs != 0 || requests != 0 || messages != 0 {
			test.Fatalf("Begin with %d deliveries left runs=%d stored answers=%d messages=%d, error %v, want all zero", count, runs, requests, messages, err)
		}
		countRebalanceEffects(test, admin, 0, 0, 0)
	}
}

func rebalanceFlags(test *testing.T) openfeature.IClient {
	test.Helper()
	api := isolated.NewAPI()
	surcharge := memprovider.InMemoryFlag{State: memprovider.Enabled, DefaultVariant: "on", Variants: map[string]any{"on": true}}
	provider := memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{flags.EventSurcharge.Name(): surcharge})
	if err := api.SetProviderAndWait(test.Context(), provider); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := api.Shutdown(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	return freeHourFlagClient{api.NewClient()}
}

func TestEventFlowCompleteRollback(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	deps := rebalanceDependencies(pool, false)
	deps.Flags = rebalanceFlags(test)
	endpoint := rebalanceEndpoint()
	endpoint.Flags, endpoint.Shared = []string{flags.EventSurcharge.Name()}, []string{"tenants"}
	endpoint.Event = factory.DecodeFlowEvent(rebalance.Correlate, func(ctx context.Context, env factory.Env, state rebalance.State, event rebalance.Event) (rebalance.Result, error) {
		if !env.Flags.On(flags.EventSurcharge) {
			test.Error("completion reads the default of a declared flag, want its evaluated value")
		}
		if err := env.Tx.(interface{ CheckTableWrite(string, bool) error }).CheckTableWrite("tenants", false); err != nil {
			test.Errorf("completion cannot write its declared shared table: %v", err)
		}
		if env.Caller.Tenant != "lisbon" || env.Clock == nil || env.Optimizer != nil {
			test.Errorf("completion environment has city %q, clock %v, optimizer %v, want Lisbon with only the clock", env.Caller.Tenant, env.Clock, env.Optimizer)
		}
		result, err := rebalance.Complete(ctx, env, state, event)
		if err != nil {
			return result, err
		}
		return result, platform.ErrUnavailable
	})
	service := startRebalance(test, deps, endpoint)
	id := submitRebalance(test, service, "central")
	before := readRebalance(test, deps, id)
	if err := deliverRebalance(test, service, "retry-completion", "", rebalanceBody(id), 1); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatalf("completion error = %v, want a retry", err)
	}
	after := readRebalance(test, deps, id)
	if after.State != "pending" || after.Version != before.Version || len(after.Result) != 0 {
		test.Fatalf("run after failed completion = %+v, want pending at version %d with no result", after, before.Version)
	}
	countRebalanceEffects(test, admin, 1, 0, 1)
}

func awaitRebalanceSweeps(test *testing.T, admin *pgxpool.Pool, count int) {
	test.Helper()
	awaitFlowSweeps(test, admin, rebalanceFlow, count)
}

func awaitFlowSweeps(test *testing.T, admin *pgxpool.Pool, feature string, count int) {
	test.Helper()
	awaitStatus(test, "completed "+feature+" sweeps", func() bool {
		var completed bool
		err := admin.QueryRow(test.Context(), `SELECT EXISTS (SELECT 1 FROM public.schedule_state
			WHERE job_name = $1 AND tenant = 'lisbon' AND ran_total + idle_total >= $2)`, feature+".sweep", count).Scan(&completed)
		if err != nil {
			test.Fatalf("read completed rebalance sweeps: %v", err)
		}
		return completed
	})
}

func TestEventFlowSweepReconcilesNewerRuns(test *testing.T) {
	for _, fixture := range []struct {
		name, delivery, code, jobState, want string
		failure                              error
		buildVersion                         int
	}{
		{"newer accepted", "sent", "", "completed", "running", nil, 1},
		{"newer refused", "failed", "refused", "cancelled", "failed", platform.ErrRejected, 1},
		{"inactive relay", "sent", "", "completed", "running", nil, 2},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			pool := sampleSizePool(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
			admin := storetest.Admin(test, pool)
			newer := rebalanceDependencies(pool, false)
			newer.Clock = platform.WallClock{}
			endpoint := rebalanceEndpoint()
			endpoint.StateVersion = 2
			submission := startRebalance(test, newer, endpoint)
			id := submitRebalance(test, submission, "central")
			run := readRebalance(test, newer, id)
			job := rebalanceJob(test, admin, run.DeliveryID)
			awaitRebalanceSweeps(test, admin, 1) // a stop during the first sweep can keep its lease
			if err := submission.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}

			relay := rebalanceDependencies(pool, true)
			relay.Clock = platform.WallClock{}
			relay.Sinks = resendSinks{
				rebalanceSink: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return fixture.failure }),
				relaySinkName: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil }),
			}
			inactive := endpoint
			inactive.StateVersion = fixture.buildVersion
			inactive.Environments = []platform.Environment{platform.EnvTest}
			worker := startRebalance(test, relay, inactive)
			waitDispatchJob(test, pool, job, fixture.jobState, 1)
			expectRebalanceDelivery(test, relay, run.DeliveryID, fixture.delivery, fixture.code)
			after := readRebalance(test, newer, id)
			if err := worker.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
			if fixture.buildVersion < endpoint.StateVersion {
				if after.State != "pending" || after.Version != run.Version {
					test.Fatalf("newer run after old relay = %+v, want pending at version %d", after, run.Version)
				}
				newer = rebalanceDependencies(pool, false)
				newer.Clock = platform.WallClock{}
				newer.Intervals[rebalanceFlow+".sweep"] = 3 * time.Second
				startRebalance(test, newer, endpoint)
				awaitStatus(test, fixture.want, func() bool { return readRebalance(test, newer, id).State == fixture.want })
				after = readRebalance(test, newer, id)
			}
			if after.State != fixture.want || after.FailureCode != fixture.code || after.StateVersion != 2 {
				test.Fatalf("final run = %+v, want %s/%q at state version 2", after, fixture.want, fixture.code)
			}
			guards := 1
			if fixture.want == "failed" {
				guards = 0
			}
			countRebalanceEffects(test, admin, 1, 0, guards)
		})
	}
}

func TestEventFlowSweepDistinguishesMissingJobAndDelivery(test *testing.T) {
	pool := sampleSizePool(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
	admin := storetest.Admin(test, pool)
	deps := rebalanceDependencies(pool, false)
	deps.Clock = platform.WallClock{}
	endpoint := rebalanceEndpoint()
	endpoint.GuardRow, endpoint.GuardParam = "", ""
	submission := startRebalance(test, deps, endpoint)
	missingJob := readRebalance(test, deps, submitRebalance(test, submission, "missing-job"))
	missingDelivery := readRebalance(test, deps, submitRebalance(test, submission, "missing-delivery"))
	awaitRebalanceSweeps(test, admin, 1) // a stop during the first sweep can keep its lease
	if err := submission.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
	for _, fixture := range []struct {
		sql string
		id  any
	}{
		{"DELETE FROM public.river_job WHERE id = $1", rebalanceJob(test, admin, missingJob.DeliveryID).ID},
		{"DELETE FROM public.outbox_deliveries WHERE tenant = 'lisbon' AND id = $1", missingDelivery.DeliveryID},
	} {
		tag, err := admin.Exec(test.Context(), fixture.sql, fixture.id)
		if err != nil || tag.RowsAffected() != 1 {
			test.Fatalf("%s for %v affected %d rows, error %v, want one row", fixture.sql, fixture.id, tag.RowsAffected(), err)
		}
	}
	deps = rebalanceDependencies(pool, false)
	deps.Clock = platform.WallClock{}
	deps.Intervals[rebalanceFlow+".sweep"] = 3 * time.Second
	startRebalance(test, deps, endpoint)
	awaitRebalanceSweeps(test, admin, 2)
	if failed := readRebalance(test, deps, missingJob.ID); failed.State != "failed" || failed.FailureCode != "failed" {
		test.Fatalf("run with missing job = %+v, want failed with code failed", failed)
	}
	if pending := readRebalance(test, deps, missingDelivery.ID); pending.State != "pending" || pending.Version != missingDelivery.Version {
		test.Fatalf("run with missing delivery = %+v, want pending at version %d", pending, missingDelivery.Version)
	}
}
