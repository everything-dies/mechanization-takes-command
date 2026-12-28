package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestFlowRetentionVsLateArrivals(test *testing.T) {
	for _, order := range []string{"retention-first", "late-arrival-first"} {
		test.Run(order, func(test *testing.T) {
			fixture := newEventFlowHost(test, nil)
			boundary := newPostgresBoundary("DELETE FROM public.flow_runs")
			boundary.beforeQuery = true
			armed := make(chan struct{})
			boundary.armed = armed
			database, _ := startPostgresProxy(test, fixture.pool, boundary)
			mux := http.NewServeMux()
			mux.HandleFunc("POST /zone-rates", func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(http.StatusAccepted)
			})
			optimizer := httptest.NewServer(mux)
			test.Cleanup(optimizer.Close)
			host := fixture.start(test, "parking-"+order, database, map[string]string{"optimizer": optimizer.URL},
				map[string]string{rebalanceSweep: "3s", zoneFlow + ".sweep": "3s"},
				fmt.Sprintf(`SC_PARTNERS={"optimizer":{"tenant":"lisbon","active":true,"grants":{"lisbon":["write"]},"secrets":[%q]}}`, callbackSecret))
			awaitFlowSweeps(test, fixture.admin, rebalanceFlow, 1)
			awaitFlowSweeps(test, fixture.admin, zoneFlow, 1)

			eventRun := fixture.submitRebalance(test, host, "central-rebalance")
			fixture.waitRelay(test, eventRun, 1)
			fixture.awaitCompletionAck(test, fixture.publishCompletion(test, eventRun), 1)
			callbackRun := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, "/cities/lisbon/zones/central/optimize-rates", "central-optimize")))
			waitFlowState(test, fixture.flowHostFixture, callbackRun, "running")
			completeHostOptimization(test, fixture, host, callbackRun, http.StatusOK)
			runs := []string{eventRun, callbackRun}
			requireRetainedFlows(test, fixture, runs, 2)

			age := func(days int) {
				flowFixtureExec(test, fixture.ctx, fixture.admin, 2, `UPDATE public.flow_runs
					SET finished_at = statement_timestamp() - make_interval(days => $2) WHERE id = ANY($1) AND state = 'completed'`, runs, days)
			}
			wantStatus, deliveries := http.StatusNotFound, 3
			var callbackSweep flowRowLock
			if order == "late-arrival-first" {
				wantStatus, deliveries = http.StatusOK, 1
				callbackSweep = lockRetentionSweep(test, fixture, zoneFlow)
				eventSweep := lockRetentionSweep(test, fixture, rebalanceFlow)
				age(31)
				close(armed)
				eventSweep.release(test, fixture.ctx)
				waitRelayEvent(test, fixture.ctx, boundary.reached)
				requireRetainedFlows(test, fixture, runs, 2)
			} else {
				age(29)
				for _, flow := range []string{rebalanceFlow, zoneFlow} {
					// The first of two sweeps can start before the change.
					awaitFlowSweeps(test, fixture.admin, flow, completedFlowSweeps(test, fixture, flow)+2)
				}
				requireRetainedFlows(test, fixture, runs, 2)
				age(31)
				requireRetainedFlows(test, fixture, runs, 0)
			}

			eventStatus := readHostFlowStatus(test, fixture, host, rebalanceStatus+eventRun, wantStatus)
			callbackStatus := readHostFlowStatus(test, fixture, host, zonePath+callbackRun, wantStatus)
			lateCallback := completeHostOptimization(test, fixture, host, callbackRun, wantStatus)
			if wantStatus == http.StatusOK {
				var status platform.Status
				err := json.Unmarshal(eventStatus, &status)
				if err != nil || status.ID != eventRun || status.State != "completed" || string(status.Result) != rebalanceResult {
					test.Fatalf("late event status = %s, decode error %v, want completed %s with result %s", eventStatus, err, eventRun, rebalanceResult)
				}
				if !bytes.Equal(lateCallback, callbackStatus) {
					test.Fatalf("late callback = %s, want stored status %s", lateCallback, callbackStatus)
				}
			}
			message := fixture.publishCompletion(test, eventRun)
			fixture.awaitCompletionAck(test, message, deliveries)
			if order == "late-arrival-first" {
				close(boundary.release)
				callbackSweep.release(test, fixture.ctx)
			}
			requireRetainedFlows(test, fixture, runs, 0)
			host.stop(test, syscall.SIGTERM)
			requireRetentionNotifications(test, fixture, eventRun, message, wantStatus == http.StatusNotFound)
		})
	}
}

func completedFlowSweeps(test *testing.T, fixture eventFlowHost, flow string) int {
	test.Helper()
	var count int
	if err := fixture.admin.QueryRow(fixture.ctx, `SELECT ran_total + idle_total FROM public.schedule_state
		WHERE job_name = $1 AND tenant = 'lisbon'`, flow+".sweep").Scan(&count); err != nil {
		test.Fatalf("count completed %s sweeps: %v", flow, err)
	}
	return count
}

func lockRetentionSweep(test *testing.T, fixture eventFlowHost, flow string) flowRowLock {
	test.Helper()
	return lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.schedule_state
		WHERE tenant = 'lisbon' AND job_name = $1 FOR UPDATE`, flow+".sweep")
}

func completeHostOptimization(test *testing.T, fixture eventFlowHost, host *runningHost, run string, want int) []byte {
	test.Helper()
	path := zonePath + run + "/complete"
	answer := waitRelayEvent(test, fixture.ctx, flowGateRequest(fixture.ctx, host, http.MethodPost, path, zoneBody, zoneCallbackHeaders(test, path, zoneBody)))
	requireFlowReply(test, answer, want)
	return answer.body
}

func readHostFlowStatus(test *testing.T, fixture eventFlowHost, host *runningHost, path string, want int) []byte {
	test.Helper()
	answer := waitRelayEvent(test, fixture.ctx, flowGateRequest(fixture.ctx, host, http.MethodGet, path, "", fixture.bearer()))
	requireFlowReply(test, answer, want)
	return answer.body
}

func requireRetainedFlows(test *testing.T, fixture eventFlowHost, runs []string, want int) {
	test.Helper()
	check := func() (int, int, int) {
		var rows, mappings, acceptances int
		err := fixture.admin.QueryRow(fixture.ctx, `SELECT
			(SELECT count(*) FROM public.flow_runs WHERE id = ANY($1)),
			(SELECT count(*) FROM public.flow_run_tenants WHERE run_id = ANY($1)),
			(SELECT count(*) FROM public.documents WHERE tenant = 'lisbon' AND name = $2
				AND key IN ('rebalance-zone-prices/central-rebalance', 'optimize-zone-rates/central-optimize'))`,
			runs, documents.Idempotency).Scan(&rows, &mappings, &acceptances)
		if err != nil {
			test.Fatalf("read retained flow records: %v", err)
		}
		return rows, mappings, acceptances
	}
	if want == 0 {
		waitHost(test, fixture.ctx, "both ended runs to be pruned", func() bool {
			rows, _, _ := check()
			return rows == 0
		})
	}
	if rows, mappings, acceptances := check(); rows != want || mappings != want || acceptances != want {
		test.Fatalf("retention rows=%d city links=%d idempotency records=%d, want %d each", rows, mappings, acceptances, want)
	}
}

func requireRetentionNotifications(test *testing.T, fixture eventFlowHost, run, message string, deadLetter bool) {
	test.Helper()
	for _, topic := range []string{rebalanceNotification, zoneNotification} {
		var count int
		err := fixture.admin.QueryRow(fixture.ctx, "SELECT count(*) FROM public.outbox_messages WHERE topic = $1", topic).Scan(&count)
		if err != nil || count != 1 {
			test.Fatalf("topic %s has %d notifications, error %v, want only the original notification", topic, count, err)
		}
	}
	var dead int
	for _, received := range fixture.queue.Messages() {
		if received.Topic != parkingProject+"/topics/parking-dead" {
			continue
		}
		dead++
		if string(received.Data) != rebalanceBody(run) || received.Attributes["message-id"] != message || !strings.HasPrefix(received.Attributes["reason"], "404:") {
			test.Fatalf("dead letter = %s %v, want run %s, message %s and a 404 reason", received.Data, received.Attributes, run, message)
		}
	}
	if dead != 0 && !deadLetter || dead != 1 && deadLetter {
		test.Fatalf("dead letters = %d, want one only after retention wins (retention first = %t)", dead, deadLetter)
	}
}

func TestFlowTwoHostsLeaderFailover(test *testing.T) {
	fixture := newEventFlowHost(test, nil)
	fixture.outside = newFlowExperimentation(test, false, true)
	flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.price_pilots
		SET sample_size = 180 WHERE tenant = 'lisbon' AND id = 'central'`)
	optimizer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusAccepted)
	}))
	test.Cleanup(optimizer.Close)
	services := map[string]string{"experimentation": fixture.outside.url, "optimizer": optimizer.URL}
	intervals := map[string]string{rebalanceSweep: "3s", pilotPoll: "3s"}
	partners := fmt.Sprintf(`SC_PARTNERS={"optimizer":{"tenant":"lisbon","active":true,"grants":{"lisbon":["write"]},"secrets":[%q]}}`, callbackSecret)
	const (
		firstName  = "parking-host-a"
		secondName = "parking-host-b"
	)
	first := fixture.start(test, firstName, "", services, intervals, partners)
	waitFlowLeader(test, fixture, firstName)
	awaitFlowSweeps(test, fixture.admin, rebalanceFlow, 1)
	initialCleanup := waitSignatureCleanup(test, fixture, firstName, 0)
	second := fixture.start(test, secondName, "", services, intervals, partners)
	review := fixture.readyForReview(test, first, "central-review")
	pilot := fixture.reviewGatePilot(test)
	run := fixture.submitRebalance(test, first, "central-failover")
	fixture.waitRelay(test, run, 1)
	callback := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(first, "/cities/lisbon/zones/central/optimize-rates", "central-optimization")))
	waitFlowState(test, fixture.flowHostFixture, callback, "running")
	requireOpen := func() {
		test.Helper()
		requireFlowOutcome(test, fixture.admin, review, "ready", pilotFlowResult, 3, 1, flowMessageCount{"audit", 4})
		requireFlowOutcome(test, fixture.admin, run, "running", "", 3, 0, flowMessageCount{rebalanceNotification, 0})
		requireFlowOutcome(test, fixture.admin, callback, "running", "", 3, 0, flowMessageCount{zoneNotification, 0})
	}
	requireOpen()
	versions := map[string]int64{}
	for _, id := range []string{review, run, callback} {
		versions[id] = fixture.flowRunVersion(test, id)
	}
	waitFlowLeader(test, fixture, firstName)
	flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `INSERT INTO public.partner_signatures (partner, signature, expires_at)
		VALUES ('optimizer', decode('a1', 'hex'), statement_timestamp() - interval '1 minute')`)
	first.stop(test, syscall.SIGKILL)
	waitFlowLeader(test, fixture, secondName)
	requireOpen()
	waitSignatureCleanup(test, fixture, secondName, initialCleanup)
	var expired int
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT count(*) FROM public.partner_signatures WHERE partner = 'optimizer'`).Scan(&expired)
	if err != nil || expired != 0 {
		test.Fatalf("optimizer signatures after cleanup by %s = %d, error %v, want zero", secondName, expired, err)
	}
	answer := waitRelayEvent(test, fixture.ctx, fixture.decideReview(second, review, "apply"))
	fixture.requireStoredFlowReply(test, second, pilotReviewPath+review, answer)
	completeHostOptimization(test, fixture, second, callback, http.StatusOK)
	fixture.awaitCompletionAck(test, fixture.publishCompletion(test, run), 1)
	second.stop(test, syscall.SIGTERM)
	for id, version := range versions {
		fixture.requireFlowRunVersion(test, id, version+1)
	}
	pilot.version++
	pilot.size = 410
	if got := fixture.reviewGatePilot(test); got != pilot {
		test.Fatalf("pilot after failover = %+v, want %+v", got, pilot)
	}
	result, err := json.Marshal(zoneGateResult(callback, zoneBody))
	if err != nil {
		test.Fatal(err)
	}
	requireFlowOutcome(test, fixture.admin, review, "applied", pilotFlowResult, 3, 0, flowMessageCount{"audit", 7})
	requireFlowOutcome(test, fixture.admin, run, "completed", rebalanceResult, 3, 0, flowMessageCount{rebalanceNotification, 1})
	requireFlowOutcome(test, fixture.admin, callback, "completed", string(result), 3, 0, flowMessageCount{zoneNotification, 1})
	key, _, _ := fixture.relay(test, run)
	fixture.requireProduces(test, key)
}

func waitFlowLeader(test *testing.T, fixture eventFlowHost, want string) {
	test.Helper()
	waitHost(test, fixture.ctx, "River leader "+want, func() bool {
		var leader string
		var leaders int
		err := fixture.admin.QueryRow(fixture.ctx, "SELECT coalesce(max(leader_id), ''), count(*) FROM public.river_leader").Scan(&leader, &leaders)
		if err != nil {
			test.Fatalf("read River leader: %v", err)
		}
		if leaders > 1 {
			test.Fatalf("River leaders = %d, want one", leaders)
		}
		return leader == want
	})
}

func waitSignatureCleanup(test *testing.T, fixture eventFlowHost, host string, after int64) int64 {
	test.Helper()
	var id int64
	waitHost(test, fixture.ctx, "completed partner_signature_cleanup on "+host, func() bool {
		err := fixture.admin.QueryRow(fixture.ctx, `SELECT coalesce(max(id), 0) FROM public.river_job
			WHERE id > $1 AND queue = 'partner_signature_cleanup' AND kind = 'partner_signature_cleanup'
			AND state = 'completed' AND $2 = ANY(attempted_by)`, after, host).Scan(&id)
		if err != nil {
			test.Fatalf("read partner signature cleanup job: %v", err)
		}
		return id > after
	})
	return id
}
