package integration

import (
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestFlowPollKillBeforeTransition(test *testing.T) {
	fixture := newFlowHost(test, false, true)
	boundary := newPostgresBoundary("UPDATE public.flow_runs")
	armed := make(chan struct{})
	boundary.armed = armed
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	host := fixture.start(test, "parking-poll-interrupted", address, "1h", "3s")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, sampleSizeSubmit, "central-poll")))
	poll := waitRelayEvent(test, fixture.ctx, fixture.outside.polls)
	if poll.key != id+"-dispatch" {
		test.Fatalf("polled job = %q, want %s-dispatch", poll.key, id)
	}
	completed, failures := pilotPollTicks(test, fixture)
	close(armed)
	poll.respond(test, fixture.ctx, http.StatusOK)
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	freeKilledFlowLease(test, fixture, pilotPoll)
	requireFlowOutcome(test, fixture.admin, id, "running", "", 1, 1, flowMessageCount{"audit", 1})

	restart := fixture.start(test, "parking-poll-resumed", "", "1h", "3s")
	retry := waitRelayEvent(test, fixture.ctx, fixture.outside.polls)
	if retry.key != poll.key {
		test.Fatalf("replayed poll job = %q, want %q", retry.key, poll.key)
	}
	retry.respond(test, fixture.ctx, http.StatusOK)
	waitFlowState(test, fixture, id, "ready")
	// The next schedule owner can count the aborted occurrence.
	waitPilotPoll(test, fixture, completed+2, failures+1)
	restart.stop(test, syscall.SIGTERM)
	requireFlowOutcome(test, fixture.admin, id, "ready", pilotFlowResult, 1, 1, flowMessageCount{"audit", 2})
	requirePilotTransition(test, fixture, "central-poll", "ready")
}

func TestFlowSweepKillMidPage(test *testing.T) {
	fixture := newFlowHost(test, false, false, `INSERT INTO public.price_pilots (tenant, id, starts_at, ends_at, status)
		VALUES ('lisbon', 'hilltop', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled')`)
	host := fixture.start(test, "parking-sweep-interrupted", "", "3s", "1h")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	pilots := []string{"central", "riverside", "hilltop"}
	ids := make([]string, len(pilots))
	for index, pilot := range pilots {
		path := strings.Replace(sampleSizeSubmit, "/central/", "/"+pilot+"/", 1)
		ids[index] = acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, path, pilot)))
		waitFlowState(test, fixture, ids[index], "running")
	}
	sweep := lockPilotSweep(test, fixture)
	flowFixtureExec(test, fixture.ctx, fixture.admin, 3, `UPDATE public.flow_runs
		SET expires_at = now() - (4 - array_position($1::text[], id)) * interval '1 minute'
		WHERE id = ANY($1::text[])`, ids)
	second := lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.flow_runs WHERE id = $1 FOR UPDATE`, ids[1])
	sweep.release(test, fixture.ctx)
	waitFlowState(test, fixture, ids[0], "timed_out")
	waitFlowLocks(test, fixture.ctx, fixture.admin, second.pid, pilotLockQuery, 1)
	requireFlowOutcome(test, fixture.admin, ids[0], "timed_out", "", 3, 0, flowMessageCount{"audit", 4})
	requireFlowOutcome(test, fixture.admin, ids[1], "running", "", 3, 1, flowMessageCount{"audit", 4})
	host.stop(test, syscall.SIGKILL)
	second.release(test, fixture.ctx)
	freeKilledFlowLease(test, fixture, pilotSweep)

	restart := fixture.start(test, "parking-sweep-resumed", "", "3s", "1h")
	for _, id := range ids {
		waitFlowState(test, fixture, id, "timed_out")
	}
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 2)
	restart.stop(test, syscall.SIGTERM)
	for index, id := range ids {
		requireFlowOutcome(test, fixture.admin, id, "timed_out", "", 3, 0, flowMessageCount{"audit", 6})
		requirePilotTransition(test, fixture, pilots[index], "timed_out")
	}
}

func lockPilotSweep(test *testing.T, fixture flowHostFixture) flowRowLock {
	test.Helper()
	return lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.schedule_state
		WHERE tenant = 'lisbon' AND job_name = $1 FOR UPDATE`, pilotSweep)
}

func requirePilotTransition(test *testing.T, fixture flowHostFixture, trace, state string) {
	test.Helper()
	var count int
	action := pilotAudit + "." + state
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT count(*) FROM public.outbox_messages
		WHERE topic = 'audit' AND trace_id = $1 AND body->>'action' = $2`, trace, action).Scan(&count)
	if err != nil || count != 1 {
		test.Fatalf("audit %s for trace %s = %d, error = %v, want one", action, trace, count, err)
	}
}

func pilotPollTicks(test *testing.T, fixture flowHostFixture) (int, int) {
	test.Helper()
	var done, failed int
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT ran_total + idle_total, failed_total
		FROM public.schedule_state WHERE tenant = 'lisbon' AND job_name = $1`, pilotPoll).Scan(&done, &failed)
	if err != nil {
		test.Fatal(err)
	}
	return done, failed
}

func waitPilotPoll(test *testing.T, fixture flowHostFixture, completed, maxFailed int) {
	test.Helper()
	waitHost(test, fixture.ctx, "completed sample-size polls", func() bool {
		done, failed := pilotPollTicks(test, fixture)
		if failed > maxFailed {
			test.Fatalf("sample-size poll failures = %d, want at most %d", failed, maxFailed)
		}
		return done >= completed
	})
}

func TestFlowExpiryVsCompletion(test *testing.T) {
	for _, order := range []string{"expiry-first", "completion-first"} {
		test.Run(order, func(test *testing.T) {
			fixture := newFlowHost(test, false, true)
			host := fixture.start(test, "parking-"+order, "", "3s", "3s")
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
			sweep := lockPilotSweep(test, fixture)
			id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, sampleSizeSubmit, order)))
			poll := waitRelayEvent(test, fixture.ctx, fixture.outside.polls)
			completed, failures := pilotPollTicks(test, fixture)
			waitFlowLocks(test, fixture.ctx, fixture.admin, sweep.pid, "FROM public.schedule_state", 1)
			want, result, guards := "timed_out", "", 0
			if order == "expiry-first" {
				flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.flow_runs
					SET expires_at = clock_timestamp() - interval '1 second' WHERE id = $1`, id)
				sweep.release(test, fixture.ctx)
				waitFlowState(test, fixture, id, want)
				poll.respond(test, fixture.ctx, http.StatusOK)
			} else {
				want, result, guards = "ready", pilotFlowResult, 1
				var oldExpiry time.Time
				err := fixture.admin.QueryRow(fixture.ctx, `UPDATE public.flow_runs
					SET expires_at = clock_timestamp() + interval '1 minute' WHERE id = $1 RETURNING expires_at`, id).Scan(&oldExpiry)
				if err != nil {
					test.Fatal(err)
				}
				poll.respond(test, fixture.ctx, http.StatusOK)
				waitFlowState(test, fixture, id, want)
				var reviewExpiry time.Time
				err = fixture.admin.QueryRow(fixture.ctx, "SELECT expires_at FROM public.flow_runs WHERE id = $1", id).Scan(&reviewExpiry)
				if err != nil || !reviewExpiry.After(oldExpiry) {
					test.Fatalf("review expires at %s, error = %v, want expiry after original %s", reviewExpiry, err, oldExpiry)
				}
				sweep.release(test, fixture.ctx)
			}
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 2)
			waitPilotPoll(test, fixture, completed+1, failures)
			host.stop(test, syscall.SIGTERM)
			requireFlowOutcome(test, fixture.admin, id, want, result, 1, guards, flowMessageCount{"audit", 2})
			requirePilotTransition(test, fixture, order, want)
		})
	}
}
