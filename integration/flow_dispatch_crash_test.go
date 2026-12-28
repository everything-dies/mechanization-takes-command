package integration

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestFlowKillBeforeDispatch(test *testing.T) {
	fixture := newFlowHost(test, true, true, `INSERT INTO public.price_pilots (tenant, id, starts_at, ends_at, status)
		VALUES ('lisbon', 'hilltop', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled')`)
	host := fixture.start(test, "parking-dispatch-occupied", "", "1h", "1h")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	for _, pilot := range []string{"central", "riverside"} {
		path := strings.Replace(sampleSizeSubmit, "/central/", "/"+pilot+"/", 1)
		id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, path, pilot)))
		call := waitRelayEvent(test, fixture.ctx, fixture.outside.dispatch)
		if call.key != id+"/dispatch" {
			test.Fatalf("occupied dispatch key = %q, want %s/dispatch", call.key, id)
		}
	}
	path := strings.Replace(sampleSizeSubmit, "/central/", "/hilltop/", 1)
	id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, path, "hilltop")))
	job := sampleSizeRun(test, sampleSizeDependencies(fixture.pool, false), id).Job
	waitDispatchJob(test, fixture.pool, job, "available", 0)
	host.stop(test, syscall.SIGKILL)

	restart := fixture.start(test, "parking-dispatch-unoccupied", "", "1h", "3s")
	call := waitRelayEvent(test, fixture.ctx, fixture.outside.dispatch)
	if call.key != id+"/dispatch" {
		test.Fatalf("restarted dispatch key = %q, want %s/dispatch", call.key, id)
	}
	call.respond(test, fixture.ctx, http.StatusAccepted)
	waitDispatchJob(test, fixture.pool, job, "completed", 1)
	poll := waitRelayEvent(test, fixture.ctx, fixture.outside.polls)
	if poll.key != id+"-dispatch" {
		test.Fatalf("polled job = %q, want %s-dispatch", poll.key, id)
	}
	poll.respond(test, fixture.ctx, http.StatusOK)
	waitFlowState(test, fixture, id, "ready")
	discard := waitRelayEvent(test, fixture.ctx, fixture.submit(restart, "/cities/lisbon/pilot-sample-size-runs/"+id+"/discard", "hilltop-review"))
	if discard.err != nil || discard.code != http.StatusOK {
		test.Fatalf("discard = %d %s, error = %v, want 200", discard.code, discard.body, discard.err)
	}
	restart.stop(test, syscall.SIGTERM)
	fixture.outside.requireJob(test, call.key, 1)
	requireFlowOutcome(test, fixture.admin, id, "discarded", pilotFlowResult, 3, 0, flowMessageCount{"audit", 5})
}

func TestFlowKillAfterDispatchBeforeRunning(test *testing.T) {
	fixture := newFlowHost(test, true, false)
	host := fixture.start(test, "parking-dispatch-accepted", "", "1h", "1h")
	awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
	id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, sampleSizeSubmit, "central-dispatch")))
	first := waitRelayEvent(test, fixture.ctx, fixture.outside.dispatch)
	job := sampleSizeRun(test, sampleSizeDependencies(fixture.pool, false), id).Job
	lock := lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.flow_runs WHERE id = $1 FOR UPDATE`, id)
	first.respond(test, fixture.ctx, http.StatusAccepted)
	waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, pilotLockQuery, 1)
	fixture.outside.requireJob(test, id+"/dispatch", 1)
	host.stop(test, syscall.SIGKILL)
	lock.release(test, fixture.ctx)
	requireFlowOutcome(test, fixture.admin, id, "pending", "", 1, 1, flowMessageCount{"audit", 1})
	ageInterruptedJob(test, fixture.ctx, fixture.pool, sampleSizeQueue)
	freeKilledRiverLeader(test, fixture)

	restart := fixture.start(test, "parking-dispatch-rescued", "", "1h", "1h")
	second := waitRelayEvent(test, fixture.ctx, fixture.outside.dispatch)
	if second.key != first.key {
		test.Fatalf("retried dispatch key = %q, want %q", second.key, first.key)
	}
	second.respond(test, fixture.ctx, http.StatusAccepted)
	waitDispatchJob(test, fixture.pool, job, "completed", 2)
	restart.stop(test, syscall.SIGTERM)
	fixture.outside.requireJob(test, id+"/dispatch", 2)
	requireFlowOutcome(test, fixture.admin, id, "running", "", 1, 1, flowMessageCount{"audit", 1})
}

func TestFlowReplacedDispatchWorker(test *testing.T) {
	for _, scenario := range []struct {
		name  string
		reply int
	}{{"acceptance", http.StatusAccepted}, {"permanent-refusal", http.StatusBadRequest}} {
		test.Run(scenario.name, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
			defer cancel()
			pool := sampleSizePool(test, flowTenant)
			admin := storetest.Admin(test, pool)
			outside := newFlowExperimentation(test, true, false)
			deps := sampleSizeDependencies(pool, true)
			deps.Clock = platform.WallClock{}
			dispatchService(&deps, outside.url)
			endpoint := sampleSizeFlow()
			endpoint.Workers, endpoint.Attempts = 2, 3
			// Attempt 2 stays outside until River fetches and commits attempt 3.
			endpoint.Policies = map[string]factory.Policy{"experimentation": {Timeout: 10 * time.Second}}
			service := startSampleSizeFlow(test, deps, endpoint)
			awaitFlowSweeps(test, admin, sampleSizeQueue, 1)

			id, _ := submitSampleSize(test, service)
			first := waitRelayEvent(test, ctx, outside.dispatch)
			pending := sampleSizeRun(test, deps, id)
			requeueDispatch(test, pool, pending.Job, "running")
			second := waitRelayEvent(test, ctx, outside.dispatch)
			waitDispatchJob(test, pool, pending.Job, "running", 2)
			first.respond(test, ctx, scenario.reply)
			waitDispatchJob(test, pool, pending.Job, "running", 3)
			third := waitRelayEvent(test, ctx, outside.dispatch)
			if got := sampleSizeRun(test, deps, id); got.State != "pending" || got.Version != pending.Version {
				test.Fatalf("run after replaced attempt returned = %s version %d, want pending version %d", got.State, got.Version, pending.Version)
			}
			for index, call := range []experimentCall{first, second, third} {
				if call.key != id+"/dispatch" {
					test.Fatalf("attempt %d key = %q, want %s/dispatch", index+1, call.key, id)
				}
			}
			third.respond(test, ctx, http.StatusAccepted)
			waitDispatchJob(test, pool, pending.Job, "completed", 3)
			running := sampleSizeRun(test, deps, id)
			second.respond(test, ctx, http.StatusAccepted)
			if err := service.Stop(ctx); err != nil {
				test.Fatalf("drain dispatch attempts: %v", err)
			}
			got := sampleSizeRun(test, deps, id)
			if got.State != "running" || got.Version != pending.Version+1 || got.Version != running.Version ||
				!bytes.Equal(got.StateData, running.StateData) {
				test.Fatalf("after attempt 2 returned: run = %s version %d data %s, want running version %d data %s",
					got.State, got.Version, got.StateData, pending.Version+1, running.StateData)
			}
			waitDispatchJob(test, pool, pending.Job, "completed", 3)
			outside.requireJob(test, id+"/dispatch", 3)
			requireFlowOutcome(test, admin, id, "running", "", 1, 1, flowMessageCount{"audit", 0})
		})
	}
}

func TestFlowLostOrDiscardedDispatchJob(test *testing.T) {
	for _, state := range []string{"discarded", "missing"} {
		test.Run(state, func(test *testing.T) {
			fixture := newFlowHost(test, true, false)
			deps := sampleSizeDependencies(fixture.pool, false)
			deps.Clock = platform.WallClock{}
			service := check.Start(test, deps, pilot.NewService)
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 1)
			id, _ := submitSampleSize(test, service)
			job := sampleSizeRun(test, deps, id).Job
			if err := service.Stop(fixture.ctx); err != nil {
				test.Fatal(err)
			}
			code := "failed"
			if state == "discarded" {
				code = "discarded"
				flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.river_job
					SET attempt = max_attempts - 1 WHERE id = $1 AND state = 'available'`, job.ID)
				first := fixture.start(test, "parking-last-dispatch", "", "1h", "1h")
				call := waitRelayEvent(test, fixture.ctx, fixture.outside.dispatch)
				if call.key != id+"/dispatch" {
					test.Fatalf("last dispatch key = %q, want %s/dispatch", call.key, id)
				}
				waitDispatchJob(test, fixture.pool, job, "running", 3)
				first.stop(test, syscall.SIGKILL)
				ageInterruptedJob(test, fixture.ctx, fixture.pool, sampleSizeQueue)
				freeKilledRiverLeader(test, fixture)
			} else {
				flowFixtureExec(test, fixture.ctx, fixture.admin, 1, "DELETE FROM public.river_job WHERE id = $1", job.ID)
			}
			lock := lockFlowRow(test, fixture.ctx, fixture.admin, `SELECT pg_backend_pid() FROM public.schedule_state
				WHERE tenant = 'lisbon' AND job_name = $1 FOR UPDATE`, pilotSweep)
			host := fixture.start(test, "parking-lost-dispatch-sweep", "", "3s", "1h")
			if state == "discarded" {
				waitHost(test, fixture.ctx, fmt.Sprintf("River rescuer to discard job %d", job.ID), func() bool {
					var got string
					var attempt int
					if err := fixture.admin.QueryRow(fixture.ctx, "SELECT state, attempt FROM public.river_job WHERE id = $1", job.ID).Scan(&got, &attempt); err != nil {
						test.Fatal(err)
					}
					if attempt != 3 || got != "running" && got != "discarded" {
						test.Fatalf("rescued job = %s attempt %d, want discarded on attempt 3", got, attempt)
					}
					return got == "discarded"
				})
			}
			requireFlowOutcome(test, fixture.admin, id, "pending", "", 1, 1, flowMessageCount{"audit", 1})
			lock.release(test, fixture.ctx)
			waitFlowState(test, fixture, id, "failed")
			awaitFlowSweeps(test, fixture.admin, sampleSizeQueue, 2)
			host.stop(test, syscall.SIGTERM)
			run := sampleSizeRun(test, deps, id)
			if run.FailureCode != code || run.FinishedAt.IsZero() {
				test.Fatalf("swept run failure = %q, finished at %v, want %q and finish time", run.FailureCode, run.FinishedAt, code)
			}
			requireFlowOutcome(test, fixture.admin, id, "failed", "", 1, 0, flowMessageCount{"audit", 2})
		})
	}
}
