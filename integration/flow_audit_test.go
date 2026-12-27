package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	rebalance "github.com/fernandocamargo/contracts-experiment/service-contracts/features/rebalance-zone-prices"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const pilotAudit = "pilot.sample-size"
const rebalanceAudit = "zone-prices.rebalance"

type flowAuditRecord struct {
	Action, Subject, Actor, Tenant, Feature string
	Detail                                  map[string]any
}

func expectFlowAudit(test *testing.T, admin *pgxpool.Pool, feature, action, subject, actor string) flowAuditRecord {
	test.Helper()
	rows, err := admin.Query(test.Context(), `SELECT body FROM public.outbox_messages
		WHERE topic = 'audit' AND body->>'action' = $1`, action)
	if err != nil {
		test.Fatal(err)
	}
	defer rows.Close()
	var records []flowAuditRecord
	for rows.Next() {
		var record flowAuditRecord
		if err := rows.Scan(&record); err != nil {
			test.Fatal(err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		test.Fatal(err)
	}
	if len(records) != 1 {
		test.Fatalf("audit %s = %+v, want exactly one record", action, records)
	}
	got := records[0]
	if got.Feature != feature || got.Action != action || got.Subject != subject || got.Actor != actor || got.Tenant != "lisbon" {
		test.Fatalf("audit = %+v, want %s/%s, subject %s, actor %s and city lisbon", got, feature, action, subject, actor)
	}
	return got
}

func expectFlowAuditCount(test *testing.T, admin *pgxpool.Pool, want int) {
	test.Helper()
	var count int
	err := admin.QueryRow(test.Context(), "SELECT count(*) FROM public.outbox_messages WHERE topic = 'audit'").Scan(&count)
	if err != nil || count != want {
		test.Fatalf("audit count = %d, error %v, want %d", count, err, want)
	}
}

func auditedSampleSize(endpoint factory.FlowEndpoint[pilot.Input, pilot.State, pilot.Result]) factory.FlowEndpoint[pilot.Input, pilot.State, pilot.Result] {
	endpoint.AuditSettings, endpoint.Audit = factory.AuditSettings{Action: pilotAudit}, pilot.Audit
	return endpoint
}

func auditedRebalance() factory.FlowEndpoint[rebalance.Input, rebalance.State, rebalance.Result] {
	endpoint := rebalanceEndpoint()
	endpoint.AuditSettings, endpoint.Audit = factory.AuditSettings{Action: rebalanceAudit}, rebalance.Audit
	return endpoint
}

func mountFlowAuditSink(service *factory.Service) {
	service.OutboxRoutes["audit"] = []string{"audit"}
	service.OutboxAttempts["audit"], service.OutboxWorkers["audit"] = 1, 1
}

func TestFlowAuditActors(test *testing.T) {
	for _, decision := range []struct{ route, state string }{{"apply", "applied"}, {"discard", "discarded"}} {
		test.Run(decision.route, func(test *testing.T) {
			pool := sampleSizePool(test)
			admin := storetest.Admin(test, pool)
			deps := sampleSizeDependencies(pool, false)
			deps.Partners = sampleSizeCallbackPartners()
			endpoint := sampleSizeCallbackFlow(test, deps, auditedSampleSize(sampleSizeReviewFlow()))
			service := startSampleSizeFlow(test, deps, endpoint)
			id, location := submitSampleSize(test, service)
			expectFlowAudit(test, admin, sampleSizeQueue, pilotAudit+".submitted", id, "ana")
			expectPartnerReply(test, service, signedFlowCallback(test, location+"/complete", callbackBody, callbackPartner, callbackSecret), http.StatusOK)
			expectFlowAudit(test, admin, sampleSizeQueue, pilotAudit+".ready", "price-pilots/central", callbackPartner)
			decideSampleSize(test, service, location, decision.route, "colleague", http.StatusOK)
			expectFlowAudit(test, admin, sampleSizeQueue, pilotAudit+"."+decision.state, "price-pilots/central", "bruno")
			expectFlowAuditCount(test, admin, 3)
		})
	}
	test.Run("event", func(test *testing.T) {
		pool := sampleSizePool(test)
		admin := storetest.Admin(test, pool)
		deps := rebalanceDependencies(pool, false)
		service := startRebalance(test, deps, auditedRebalance())
		id := submitRebalance(test, service, "central")
		ackRebalance(test, service, id)
		expectFlowAudit(test, admin, rebalanceFlow, rebalanceAudit+".completed", "zones/central", "system:"+rebalanceFlow)
		expectFlowAuditCount(test, admin, 2)
	})
	test.Run("failed dispatch", func(test *testing.T) {
		pool := sampleSizePool(test)
		admin := storetest.Admin(test, pool)
		deps := sampleSizeDependencies(pool, true)
		reader := flowMetricReader(test, &deps)
		endpoint := auditedSampleSize(sampleSizeFlow())
		endpoint.Dispatch = func(context.Context, factory.Services, string, *pilot.State) error { return platform.ErrRejected }
		service := startSampleSizeFlow(test, deps, endpoint)
		id, _ := submitSampleSize(test, service)
		waitDispatchJob(test, pool, sampleSizeRun(test, deps, id).Job, "cancelled", 1)
		record := expectFlowAudit(test, admin, sampleSizeQueue, pilotAudit+".failed", id, "system:"+sampleSizeQueue)
		if record.Detail["code"] != "refused" {
			test.Fatalf("dispatch audit detail = %v, want code refused", record.Detail)
		}
		expectFlowAuditCount(test, admin, 2)
		expectTransitionMetric(test, reader, sampleSizeQueue, "pending", "failed")
	})
	test.Run("relay refusal", func(test *testing.T) {
		pool := sampleSizePool(test)
		admin := storetest.Admin(test, pool)
		deps := rebalanceDependencies(pool, true)
		reader := flowMetricReader(test, &deps)
		accept := relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil })
		deps.Sinks = resendSinks{
			rebalanceSink: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return platform.ErrRejected }),
			relaySinkName: accept, "audit": accept,
		}
		service := startRebalance(test, deps, auditedRebalance())
		id := submitRebalance(test, service, "central")
		run := readRebalance(test, deps, id)
		waitDispatchJob(test, pool, rebalanceJob(test, admin, run.DeliveryID), "cancelled", 1)
		record := expectFlowAudit(test, admin, rebalanceFlow, rebalanceAudit+".failed", id, "system:"+rebalanceFlow)
		if record.Detail["code"] != "refused" {
			test.Fatalf("relay audit detail = %v, want code refused", record.Detail)
		}
		expectFlowAuditCount(test, admin, 2)
		expectTransitionMetric(test, reader, rebalanceFlow, "pending", "failed")
	})
	for _, state := range []string{"completed", "timed_out"} {
		test.Run(state, func(test *testing.T) {
			pool := sampleSizePool(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
			admin := storetest.Admin(test, pool)
			deps := sampleSizeDependencies(pool, false)
			deps.Clock = platform.WallClock{}
			reader := flowMetricReader(test, &deps)
			deps.Intervals = map[string]time.Duration{sampleSizeQueue + ".sweep": 3 * time.Second, sampleSizeQueue + ".poll": 3 * time.Second}
			endpoint := auditedSampleSize(sampleSizeFlow())
			endpoint.Poll = func(context.Context, factory.Services, pilot.State) (factory.PollOutcome[pilot.Result], error) {
				return factory.PollOutcome[pilot.Result]{Status: factory.PollDone, Result: pilot.Result{SampleSize: 410}}, nil
			}
			service := startSampleSizeFlow(test, deps, endpoint)
			id, location := submitSampleSize(test, service)
			changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
				if state == "completed" {
					run.State = "running"
				} else {
					run.ExpiresAt = deps.Clock.Now().Add(-time.Second)
				}
				return nil
			})
			awaitStatus(test, state+" sample size", func() bool {
				reply := check.Request(test.Context(), service, http.MethodGet, location, "officer", "")
				return reply.Code == http.StatusOK && check.Decode[platform.Status](test, reply).State == state
			})
			awaitFlowSweeps(test, admin, sampleSizeQueue, 1)
			subject, from := id, "pending"
			if state == "completed" {
				subject, from = "price-pilots/central", "running"
			}
			record := expectFlowAudit(test, admin, sampleSizeQueue, pilotAudit+"."+state, subject, "system:"+sampleSizeQueue)
			if state == "timed_out" && len(record.Detail) != 0 {
				test.Fatalf("expiry detail = %v, want empty detail", record.Detail)
			}
			expectTransitionMetric(test, reader, sampleSizeQueue, from, state)
			expectFlowAuditCount(test, admin, 2)
		})
	}
}

func flowMetricReader(test *testing.T, deps *platform.Dependencies) *sdkmetric.ManualReader {
	test.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	deps.Meter = provider.Meter("parking-test")
	test.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	return reader
}

func expectTransitionMetric(test *testing.T, reader *sdkmetric.ManualReader, feature, from, to string) {
	test.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(test.Context(), &data); err != nil {
		test.Fatal(err)
	}
	want := attribute.NewSet(attribute.String("feature", feature), attribute.String("from", from), attribute.String("to", to))
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name == "flow_transitions_total" {
				points := instrument.Data.(metricdata.Sum[int64]).DataPoints
				if len(points) != 1 || points[0].Value != 1 || !points[0].Attributes.Equals(&want) {
					test.Fatalf("flow transition points = %+v, want one count with %v", points, want.ToSlice())
				}
				return
			}
		}
	}
	test.Fatal("no flow_transitions_total after a committed transition")
}

func TestFlowAuditCommitsWithTheTransition(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	deps := sampleSizeDependencies(pool, false)
	endpoint := auditedSampleSize(sampleSizeReviewFlow())
	applyFails := true
	endpoint.Apply = func(ctx context.Context, env factory.Env, state pilot.State, result pilot.Result) error {
		if err := pilot.Apply(ctx, env, state, result); err != nil {
			return err
		}
		if applyFails {
			return errors.New("price pilot apply failed")
		}
		return nil
	}
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			mountFlowAuditSink(service)
			return factory.ServeFlow(runtime, service, endpoint)
		})
	})
	id, location := seedSampleSizeReview(test, service, deps)
	before, beforePilot := sampleSizeRun(test, deps, id), reviewPilot(test, deps, id)
	for _, failure := range []string{"apply", "audit delivery"} {
		if failure == "audit delivery" {
			applyFails = false
			if _, err := admin.Exec(test.Context(), "REVOKE INSERT ON public.outbox_deliveries FROM service_contracts_app"); err != nil {
				test.Fatal(err)
			}
		}
		decideSampleSize(test, service, location, "apply", "officer", http.StatusInternalServerError)
		if got := sampleSizeRun(test, deps, id); !reflect.DeepEqual(got, before) {
			test.Fatalf("run after failed %s = %+v, want %+v", failure, got, before)
		}
		if got := reviewPilot(test, deps, id); got != beforePilot {
			test.Fatalf("pilot after failed %s = %+v, want %+v", failure, got, beforePilot)
		}
		expectFlowAuditCount(test, admin, 1)
	}
}

func TestFlowAuditSkipsRepeats(test *testing.T) {
	test.Run("routes and running", func(test *testing.T) {
		pool := sampleSizePool(test)
		admin := storetest.Admin(test, pool)
		deps := sampleSizeDependencies(pool, true)
		deps.Partners = sampleSizeCallbackPartners()
		endpoint := sampleSizeCallbackFlow(test, deps, auditedSampleSize(sampleSizeReviewFlow()))
		endpoint.Dispatch = func(context.Context, factory.Services, string, *pilot.State) error { return nil }
		service := startSampleSizeFlow(test, deps, endpoint)
		id, location := submitSampleSize(test, service)
		if repeat, _ := submitSampleSize(test, service); repeat != id {
			test.Fatalf("repeat submission accepted %s, want %s", repeat, id)
		}
		waitDispatchJob(test, pool, sampleSizeRun(test, deps, id).Job, "completed", 1)
		if got := sampleSizeRun(test, deps, id); got.State != "running" {
			test.Fatalf("dispatch left %s, want running", got.State)
		}
		expectFlowAuditCount(test, admin, 1)
		for range 2 {
			expectPartnerReply(test, service, signedFlowCallback(test, location+"/complete", callbackBody, callbackPartner, callbackSecret), http.StatusOK)
		}
		expectFlowAuditCount(test, admin, 2)
		for range 2 {
			decideSampleSize(test, service, location, "discard", "officer", http.StatusOK)
		}
		expectFlowAuditCount(test, admin, 3)
	})
	test.Run("event", func(test *testing.T) {
		pool := sampleSizePool(test)
		admin := storetest.Admin(test, pool)
		service := startRebalance(test, rebalanceDependencies(pool, false), auditedRebalance())
		id := submitRebalance(test, service, "central")
		ackRebalance(test, service, id)
		ackRebalance(test, service, id)
		expectFlowAuditCount(test, admin, 2)
	})
}

func TestFlowAuditHidesKeys(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	deps := sampleSizeDependencies(pool, false)
	service := check.Start(test, deps, pilot.NewService)
	id, location := seedSampleSizeReview(test, service, deps)
	changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) (err error) {
		run.StateData, err = json.Marshal(pilot.State{City: "lisbon", PilotID: "central", MinimumEffect: 0.05, JobID: "central-job"})
		return err
	})
	decideSampleSize(test, service, location, "apply", "officer", http.StatusOK)
	record := expectFlowAudit(test, admin, sampleSizeQueue, pilotAudit+".applied", "price-pilots/central", "ana")
	if want := (map[string]any{"sampleSize": float64(410), "minimumEffect": 0.05}); !reflect.DeepEqual(record.Detail, want) {
		test.Fatalf("apply audit detail = %v, want %v", record.Detail, want)
	}
}

func TestEventFlowCountsOnlyItsRequest(test *testing.T) {
	pool := sampleSizePool(test)
	admin := storetest.Admin(test, pool)
	deps := rebalanceDependencies(pool, false)
	service := startRebalance(test, deps, auditedRebalance())
	id := submitRebalance(test, service, "central")
	run := readRebalance(test, deps, id)
	var all, request, audit int
	err := admin.QueryRow(test.Context(), `SELECT count(*),
		count(*) FILTER (WHERE m.topic = $1 AND d.id = $2),
		count(*) FILTER (WHERE m.topic = 'audit')
		FROM public.outbox_deliveries d JOIN public.outbox_messages m ON (d.tenant, d.message_id) = (m.tenant, m.id)`,
		rebalanceRequest, run.DeliveryID).Scan(&all, &request, &audit)
	if err != nil || all != 2 || request != 1 || audit != 1 {
		test.Fatalf("deliveries = %d total, %d request, %d audit, error %v, want 2/1/1", all, request, audit, err)
	}
}
