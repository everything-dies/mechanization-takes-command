package integration

import (
	"net/http"
	"syscall"
	"testing"
)

const insertFlowQuery = "INSERT INTO public.flow_runs"

func TestFlowSubmissionKillBeforeCommit(test *testing.T) {
	// Keep River's independent maintenance jobs out of the empty-job assertion.
	fixture := newFlowHost(test, false, false, `INSERT INTO public.river_leader (leader_id, elected_at, expires_at)
		VALUES ('parking-fixture-leader', now(), now() + interval '1 hour')`)
	boundary := newPostgresBoundary(insertFlowQuery)
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	host := fixture.start(test, "parking-submission-rollback", address, "1h", "1h")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	answer := fixture.submit(host, sampleSizeSubmit, "central-rollback")
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	interruptedSubmission(test, fixture.ctx, answer)

	lock := lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.price_pilots
		WHERE tenant = 'lisbon' AND id = 'central' FOR UPDATE`)
	lock.release(test, fixture.ctx)
	restart := fixture.start(test, "parking-submission-retry", "", "1h", "1h")
	requireSubmissionRows(test, fixture.admin, 0)
	requireFlowOutcome(test, fixture.admin, "", "", "", 0, 0, flowMessageCount{"audit", 0})
	acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(restart, sampleSizeSubmit, "central-rollback")))
	requireSubmissionRows(test, fixture.admin, 1)
	restart.stop(test, syscall.SIGTERM)
}

func TestFlowSubmissionKillAfterCommit(test *testing.T) {
	fixture := newFlowHost(test, false, false)
	boundary := newPostgresBoundary(insertFlowQuery)
	boundary.afterCommit = true
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	host := fixture.start(test, "parking-submission-committed", address, "1h", "1h")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	answer := fixture.submit(host, sampleSizeSubmit, "central-committed")
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	var original string
	if err := fixture.admin.QueryRow(fixture.ctx, `SELECT id FROM public.flow_runs
		WHERE request_key = 'central-committed'`).Scan(&original); err != nil {
		test.Fatalf("read committed run before HTTP response: %v", err)
	}
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	interruptedSubmission(test, fixture.ctx, answer)

	restart := fixture.start(test, "parking-submission-replay", "", "1h", "1h")
	replay := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(restart, sampleSizeSubmit, "central-committed")))
	if replay != original {
		test.Fatalf("replayed run ID = %q, want committed run %q", replay, original)
	}
	requireSubmissionRows(test, fixture.admin, 1)
	expectFlowAuditCount(test, fixture.admin, 1)
	restart.stop(test, syscall.SIGTERM)
}

func TestFlowTwoSubmissionsSameRow(test *testing.T) {
	fixture := newFlowHost(test, false, false)
	host := fixture.start(test, "parking-competing-submissions", "", "1h", "1h")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	lock := lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.price_pilots
		WHERE tenant = 'lisbon' AND id = 'central' FOR UPDATE`)
	first := fixture.submit(host, sampleSizeSubmit, "central-first")
	waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, `UPDATE "public"."price_pilots"`, 1)
	second := fixture.submit(host, sampleSizeSubmit, "central-second")
	// The second transaction can wait on the first transaction's uncommitted guard.
	waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, "", 2)
	lock.release(test, fixture.ctx)

	codes := map[int]int{}
	for _, waiting := range []<-chan flowSubmission{first, second} {
		answer := waitRelayEvent(test, fixture.ctx, waiting)
		if answer.err != nil {
			test.Fatalf("submission = %d %s, error = %v", answer.code, answer.body, answer.err)
		}
		codes[answer.code]++
		if answer.code == http.StatusAccepted {
			acceptedFlow(test, answer)
		}
	}
	if codes[http.StatusAccepted] != 1 || codes[http.StatusConflict] != 1 {
		test.Fatalf("submission statuses = %v, want one 202 and one 409", codes)
	}
	requireSubmissionRows(test, fixture.admin, 1)
	host.stop(test, syscall.SIGTERM)
}
