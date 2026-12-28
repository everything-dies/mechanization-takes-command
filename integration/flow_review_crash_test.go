package integration

import (
	"bytes"
	"net/http"
	"strings"
	"syscall"
	"testing"
)

const pilotReviewPath = "/cities/lisbon/pilot-sample-size-runs/"

func newReviewGate(test *testing.T) flowHostFixture {
	test.Helper()
	fixture := newFlowHost(test, false, true)
	flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.price_pilots
		SET sample_size = 180 WHERE tenant = 'lisbon' AND id = 'central'`)
	return fixture
}

func (fixture flowHostFixture) readyForReview(test *testing.T, host *runningHost, key string) string {
	test.Helper()
	id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, sampleSizeSubmit, key)))
	poll := waitRelayEvent(test, fixture.ctx, fixture.outside.polls)
	if poll.key != id+"-dispatch" {
		test.Fatalf("review poll job = %q, want %s-dispatch", poll.key, id)
	}
	poll.respond(test, fixture.ctx, http.StatusOK)
	waitFlowState(test, fixture, id, "ready")
	requireFlowOutcome(test, fixture.admin, id, "ready", pilotFlowResult, 1, 1, flowMessageCount{"audit", 2})
	return id
}

func (fixture flowHostFixture) decideReview(host *runningHost, id, decision string) <-chan flowSubmission {
	return flowGateRequest(fixture.ctx, host, http.MethodPost, pilotReviewPath+id+"/"+decision, "", fixture.bearer())
}

type reviewGatePilot struct {
	version int64
	size    int
	fields  string
}

func (fixture flowHostFixture) reviewGatePilot(test *testing.T) reviewGatePilot {
	test.Helper()
	var pilot reviewGatePilot
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT version, sample_size, (to_jsonb(p) - 'version' - 'sample_size')::text
		FROM public.price_pilots p WHERE tenant = 'lisbon' AND id = 'central'`).
		Scan(&pilot.version, &pilot.size, &pilot.fields)
	if err != nil {
		test.Fatalf("read Lisbon central pilot: %v", err)
	}
	return pilot
}

func (fixture flowHostFixture) requireReviewOutcome(test *testing.T, id, state string, version int64, pilot reviewGatePilot) {
	test.Helper()
	requireFlowOutcome(test, fixture.admin, id, state, pilotFlowResult, 1, 0, flowMessageCount{"audit", 3})
	fixture.requireFlowRunVersion(test, id, version+1)
	if state == "applied" {
		pilot.version++
		pilot.size = 410
	}
	if got := fixture.reviewGatePilot(test); got != pilot {
		test.Fatalf("pilot after %s = %+v, want %+v", state, got, pilot)
	}
}

func TestFlowReviewApplyDiscardRaces(test *testing.T) {
	for _, order := range []struct{ first, second, state string }{
		{"apply", "discard", "applied"},
		{"discard", "apply", "discarded"},
		{"apply", "apply", "applied"},
		{"discard", "discard", "discarded"},
	} {
		test.Run(order.first+"-then-"+order.second, func(test *testing.T) {
			fixture := newReviewGate(test)
			host := fixture.start(test, "parking-review-race", "", "3s", "3s")
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
			id := fixture.readyForReview(test, host, "central-review-race")
			pilot, version := fixture.reviewGatePilot(test), fixture.flowRunVersion(test, id)
			lock := fixture.lockGateRun(test, id)
			first := fixture.decideReview(host, id, order.first)
			waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, gateRunLockQuery, 1)
			second := fixture.decideReview(host, id, order.second)
			waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, gateRunLockQuery, 2)
			lock.release(test, fixture.ctx)
			winner := waitRelayEvent(test, fixture.ctx, first)
			other := waitRelayEvent(test, fixture.ctx, second)
			fixture.requireStoredFlowReply(test, host, pilotReviewPath+id, winner)
			if order.first == order.second {
				requireFlowReply(test, other, http.StatusOK)
				if !bytes.Equal(other.body, winner.body) {
					test.Fatalf("first %s = %s, matching decision = %s", order.first, winner.body, other.body)
				}
			} else {
				requireFlowReply(test, other, http.StatusConflict)
			}
			fixture.requireReviewOutcome(test, id, order.state, version, pilot)
		})
	}
}

func TestFlowReviewKillAfterCommit(test *testing.T) {
	for _, decision := range []struct{ name, state string }{{"apply", "applied"}, {"discard", "discarded"}} {
		test.Run(decision.name, func(test *testing.T) {
			fixture := newReviewGate(test)
			boundary, armed := flowGateCommit()
			address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
			host := fixture.start(test, "parking-review-committed-"+decision.name, address, "3s", "3s")
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
			id := fixture.readyForReview(test, host, "central-review-crash")
			pilot, version := fixture.reviewGatePilot(test), fixture.flowRunVersion(test, id)
			close(armed)
			answer := fixture.decideReview(host, id, decision.name)
			waitRelayEvent(test, fixture.ctx, boundary.reached)
			fixture.requireReviewOutcome(test, id, decision.state, version, pilot)
			stored := waitRelayEvent(test, fixture.ctx, flowGateRequest(fixture.ctx, host, http.MethodGet,
				pilotReviewPath+id, "", fixture.bearer()))
			requireFlowReply(test, stored, http.StatusOK)
			host.stop(test, syscall.SIGKILL)
			stopProxy()
			interruptedSubmission(test, fixture.ctx, answer)

			restart := fixture.start(test, "parking-review-recovered-"+decision.name, "", "3s", "3s")
			retry := waitRelayEvent(test, fixture.ctx, fixture.decideReview(restart, id, decision.name))
			fixture.requireStoredFlowReply(test, restart, pilotReviewPath+id, retry)
			if !bytes.Equal(retry.body, stored.body) {
				test.Fatalf("%s retry = %s, committed status = %s", decision.name, retry.body, stored.body)
			}
			fixture.requireReviewOutcome(test, id, decision.state, version, pilot)
		})
	}
}

func TestFlowApplyFailsAfterGuardRemoval(test *testing.T) {
	fixture := newReviewGate(test)
	host := fixture.start(test, "parking-review-rollback", "", "3s", "3s")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	id := fixture.readyForReview(test, host, "central-review-rollback")
	pilot, version := fixture.reviewGatePilot(test), fixture.flowRunVersion(test, id)
	// Reject 410 only after the transaction removes its guard.
	flowFixtureExec(test, fixture.ctx, fixture.admin, 0, `CREATE FUNCTION public.pilot_review_guard(city text, pilot text)
		RETURNS boolean LANGUAGE sql STABLE AS $$
			SELECT EXISTS (SELECT FROM public.flow_guards
				WHERE tenant = city AND row_table = 'price_pilots' AND row_id = pilot)
		$$`)
	flowFixtureExec(test, fixture.ctx, fixture.admin, 0, `ALTER TABLE public.price_pilots ADD CONSTRAINT pilot_review_sample_size
		CHECK (sample_size IS DISTINCT FROM 410 OR public.pilot_review_guard(tenant, id))`)
	answer := waitRelayEvent(test, fixture.ctx, fixture.decideReview(host, id, "apply"))
	requireFlowReply(test, answer, http.StatusUnprocessableEntity)
	requireFlowOutcome(test, fixture.admin, id, "ready", pilotFlowResult, 1, 1, flowMessageCount{"audit", 2})
	fixture.requireFlowRunVersion(test, id, version)
	if got := fixture.reviewGatePilot(test); got != pilot {
		test.Fatalf("pilot after failed Apply = %+v, want %+v", got, pilot)
	}
	var rowTable, rowID, city string
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT row_table, row_id, tenant FROM public.flow_guards WHERE run_id = $1`, id).
		Scan(&rowTable, &rowID, &city)
	if err != nil || rowTable != "price_pilots" || rowID != "central" || city != "lisbon" {
		test.Fatalf("guard after failed Apply = %s/%s/%s, error = %v, want lisbon/price_pilots/central", city, rowTable, rowID, err)
	}
}

func TestFlowReviewDecisionVsExpiry(test *testing.T) {
	for _, order := range []string{"apply-before-expiry", "apply-first-after-expiry", "sweep-first-after-expiry"} {
		test.Run(order, func(test *testing.T) {
			fixture := newReviewGate(test)
			host := fixture.start(test, "parking-review-"+order, "", "3s", "3s")
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
			sweep := lockPilotSweep(test, fixture)
			id := fixture.readyForReview(test, host, order)
			pilot, version := fixture.reviewGatePilot(test), fixture.flowRunVersion(test, id)
			expire := func() {
				test.Helper()
				flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.flow_runs
					SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = $1`, id)
			}
			if order == "apply-before-expiry" {
				answer := waitRelayEvent(test, fixture.ctx, fixture.decideReview(host, id, "apply"))
				fixture.requireStoredFlowReply(test, host, pilotReviewPath+id, answer)
				expire()
				sweep.release(test, fixture.ctx)
				awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 2)
				fixture.requireReviewOutcome(test, id, "applied", version, pilot)
				return
			}

			expire()
			run := fixture.lockGateRun(test, id)
			if order == "sweep-first-after-expiry" {
				sweep.release(test, fixture.ctx)
				waitFlowLocks(test, fixture.ctx, fixture.admin, run.pid, gateRunLockQuery, 1)
			}
			apply := fixture.decideReview(host, id, "apply")
			if order == "apply-first-after-expiry" {
				waitFlowLocks(test, fixture.ctx, fixture.admin, run.pid, gateRunLockQuery, 1)
				sweep.release(test, fixture.ctx)
			}
			waitFlowLocks(test, fixture.ctx, fixture.admin, run.pid, gateRunLockQuery, 2)
			run.release(test, fixture.ctx)
			answer := waitRelayEvent(test, fixture.ctx, apply)
			requireFlowReply(test, answer, http.StatusConflict)
			if expiredInApply := strings.Contains(string(answer.body), "the flow expired"); expiredInApply != (order == "apply-first-after-expiry") {
				test.Fatalf("Apply reply for %s = %s, expected the first waiter to end the expired run", order, answer.body)
			}
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 2)
			fixture.requireReviewOutcome(test, id, "timed_out", version, pilot)
		})
	}
}
