package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestGuardedFlowSubmission(test *testing.T) {
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	service := check.Start(test, deps, pilot.NewService)
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	assertCounts := func(want int) {
		test.Helper()
		var runs, guards, cities, jobs int
		err := storetest.Admin(test, pool).QueryRow(ctx, `SELECT
			(SELECT count(*) FROM public.flow_runs), (SELECT count(*) FROM public.flow_guards),
			(SELECT count(*) FROM public.flow_run_tenants), (SELECT count(*) FROM public.river_job)`).Scan(&runs, &guards, &cities, &jobs)
		if err != nil || runs != want || guards != want || cities != want || jobs != want {
			test.Fatalf("runs = %d, guards = %d, cities = %d, jobs = %d, error = %v, want %d each", runs, guards, cities, jobs, err, want)
		}
	}
	missing := requestSampleSize(ctx, service, strings.Replace(sampleSizeSubmit, "/central/", "/unknown/", 1), "missing-pilot")
	if missing.Code != http.StatusNotFound {
		test.Fatalf("submission for missing pilot = %d %s, want 404", missing.Code, missing.Body)
	}
	assertCounts(0)

	start, answers := make(chan struct{}), make(chan *httptest.ResponseRecorder, 2)
	for _, key := range []string{"central-first", "central-second"} {
		go func() {
			<-start
			answers <- requestSampleSize(ctx, service, sampleSizeSubmit, key)
		}()
	}
	close(start)
	counts := map[int]int{}
	for range 2 {
		select {
		case answer := <-answers:
			counts[answer.Code]++
			if answer.Code == http.StatusConflict && !strings.Contains(answer.Body.String(), "guarded by an open flow") {
				test.Errorf("409 = %s, want the reason that an open flow guards the row", answer.Body)
			}
		case <-ctx.Done():
			test.Fatalf("submission answers = %v, waiting for 202 and 409: %v", counts, ctx.Err())
		}
	}
	if counts[http.StatusAccepted] != 1 || counts[http.StatusConflict] != 1 {
		test.Fatalf("submission statuses = %v, want one 202 and one 409", counts)
	}
	assertCounts(1)

	admin := storetest.Admin(test, pool)
	snapshot := func() string {
		test.Helper()
		var rows string
		if err := admin.QueryRow(ctx, `SELECT coalesce(jsonb_agg(price_pilots ORDER BY id)::text, '[]')
			FROM public.price_pilots WHERE tenant = 'lisbon'`).Scan(&rows); err != nil {
			test.Fatal(err)
		}
		return rows
	}
	before := snapshot()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		err := tables.PricePilots.Replace(ctx, tx, store.All[tables.PricePilot](), nil)
		if !errors.Is(err, platform.ErrGuarded) {
			test.Errorf("Replace with an open flow returned %v, want ErrGuarded", err)
		}
		return nil
	})
	if after := snapshot(); after != before {
		test.Errorf("city pilots after Replace = %s, want %s", after, before)
	}
}

func requestSampleSize(ctx context.Context, service factory.Service, path, key string) *httptest.ResponseRecorder {
	return check.Request(ctx, service, http.MethodPost, path, "officer", `{"minimumEffect":0.05}`, [2]string{"Idempotency-Key", key})
}

func assertSampleSizeGuardReleased(test *testing.T, deps platform.Dependencies) {
	test.Helper()
	ctx := test.Context()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		if holder, err := deps.Flows.GuardRun(ctx, tx, "price_pilots", "central"); !errors.Is(err, platform.ErrNotFound) {
			test.Errorf("terminal flow guard holder = %q, error = %v, want ErrNotFound", holder, err)
		}
		row, err := tables.PricePilots.Get(ctx, tx, "central")
		if err != nil {
			return err
		}
		row.StartsAt.Time = row.StartsAt.Time.Add(time.Minute)
		row.EndsAt.Time = row.EndsAt.Time.Add(time.Hour)
		_, err = tables.PricePilots.Put(ctx, tx, row, row.Version)
		return err
	})
}

func TestFlowSweepReleasesPilotGuard(test *testing.T) {
	for _, fixture := range []struct{ name, state, code string }{
		{"discarded", "failed", "discarded"},
		{"expired", "timed_out", ""},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			pool := sampleSizePool(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
			deps := sampleSizeDependencies(pool, false)
			deps.Clock = platform.WallClock{}
			deps.Intervals[sampleSizeQueue+".sweep"] = time.Second
			service := check.Start(test, deps, pilot.NewService)
			id, _ := submitSampleSize(test, service)
			if fixture.name == "expired" {
				changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
					run.ExpiresAt = deps.Clock.Now()
					return nil
				})
			} else {
				job := sampleSizeRun(test, deps, id).Job
				tag, err := pool.Exec(test.Context(), `UPDATE public.river_job SET state = 'discarded', finalized_at = now() WHERE id = $1`, job.ID)
				if err != nil || tag.RowsAffected() != 1 {
					test.Fatalf("discard job %d changed %d rows, error = %v, want one row", job.ID, tag.RowsAffected(), err)
				}
			}
			awaitStatus(test, fixture.state, func() bool {
				return sampleSizeRun(test, deps, id).State == fixture.state
			})
			if run := sampleSizeRun(test, deps, id); run.FailureCode != fixture.code || run.FinishedAt.IsZero() {
				test.Fatalf("swept run = %+v, want a finish time and code %q", run, fixture.code)
			}
			assertSampleSizeGuardReleased(test, deps)
		})
	}
}

func TestFlowGuardRace(test *testing.T) {
	for _, isolation := range []platform.Isolation{platform.ReadCommitted, platform.RepeatableRead, platform.Serializable} {
		for _, order := range []string{"submission first", "edit first"} {
			test.Run(string(isolation)+"/"+order, func(test *testing.T) {
				runGuardRace(test, isolation, order == "submission first")
			})
		}
	}
}

func runGuardRace(test *testing.T, isolation platform.Isolation, submitFirst bool) {
	test.Helper()
	pool := sampleSizePool(test)
	deps := sampleSizeDependencies(pool, false)
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()

	editRead, editAllowed, editWritten, commitEdit := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	beginRead, commitSubmit := make(chan time.Time, 1), make(chan struct{})
	endpoint := sampleSizeFlow()
	endpoint.Begin = func(ctx context.Context, env factory.Env, id string, input pilot.Input) (pilot.State, error) {
		row, err := tables.PricePilots.Get(ctx, env.Tx, input.PilotID)
		if err != nil {
			return pilot.State{}, err
		}
		beginRead <- row.EndsAt.Time
		if err := awaitDispatch(ctx, commitSubmit); err != nil {
			return pilot.State{}, err
		}
		return pilot.Begin(ctx, env, id, input)
	}
	service := startSampleSizeFlow(test, deps, endpoint)

	options := platform.TxOptions{Tenant: "lisbon", Isolation: isolation}
	update := func(tx platform.Tx, row tables.PricePilot) error {
		row.EndsAt.Time = row.EndsAt.Time.Add(time.Hour)
		_, err := tables.PricePilots.Put(ctx, tx, row, row.Version)
		return err
	}
	editResult := make(chan error, 1)
	workers.Go(func() {
		editResult <- deps.Store.Transaction(ctx, options, func(tx platform.Tx) error {
			row, err := tables.PricePilots.Get(ctx, tx, "central")
			if err != nil {
				return err
			}
			close(editRead)
			if err := awaitDispatch(ctx, editAllowed); err != nil {
				return err
			}
			if err := update(tx, row); err != nil {
				return err
			}
			close(editWritten)
			return awaitDispatch(ctx, commitEdit)
		})
	})
	awaitDispatchTest(test, editRead, "the editor's snapshot")
	if !submitFirst {
		close(editAllowed)
		awaitDispatchTest(test, editWritten, "the uncommitted pilot edit")
	}
	submission := make(chan *httptest.ResponseRecorder, 1)
	workers.Go(func() { submission <- requestSampleSize(ctx, service, sampleSizeSubmit, "pilot-guard-race") })
	readBegin := func() time.Time {
		select {
		case end := <-beginRead:
			return end
		case <-ctx.Done():
			test.Fatalf("Begin did not read the pilot: %v", ctx.Err())
			return time.Time{}
		}
	}
	oldEnd := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	wantEnd := oldEnd
	if submitFirst {
		if end := readBegin(); !end.Equal(oldEnd) {
			test.Fatalf("Begin saw ends_at %s, want %s before the edit", end, oldEnd)
		}
		close(editAllowed)
	}
	admin := storetest.Admin(test, pool)
	awaitStatus(test, "a writer blocked on the pilot row", func() bool {
		var blocked bool
		err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname = current_database()
			AND query LIKE '%price_pilots%' AND wait_event_type = 'Lock' AND cardinality(pg_blocking_pids(pid)) > 0)`).Scan(&blocked)
		if err != nil {
			test.Fatalf("observe the blocked pilot writer: %v", err)
		}
		return blocked
	})
	close(commitEdit)
	if !submitFirst {
		wantEnd = oldEnd.Add(time.Hour)
		if end := readBegin(); !end.Equal(wantEnd) {
			test.Fatalf("Begin saw ends_at %s, want the committed edit %s", end, wantEnd)
		}
	}
	close(commitSubmit)
	select {
	case answer := <-submission:
		if answer.Code != http.StatusAccepted {
			test.Fatalf("submission returned %d %s, want 202", answer.Code, answer.Body)
		}
	case <-ctx.Done():
		test.Fatalf("submission never returned: %v", ctx.Err())
	}
	select {
	case err := <-editResult:
		if submitFirst {
			if errors.Is(err, platform.ErrRetryTransaction) {
				err = deps.Store.Transaction(ctx, options, func(tx platform.Tx) error {
					row, readError := tables.PricePilots.Get(ctx, tx, "central")
					if readError != nil {
						return readError
					}
					return update(tx, row)
				})
			}
			if status, _ := factory.Answer(err); !errors.Is(err, platform.ErrGuarded) || status != http.StatusConflict {
				test.Fatalf("edit after submission = %v (HTTP %d), want ErrGuarded (409)", err, status)
			}
		} else if err != nil {
			test.Fatalf("edit committed first with error %v, want success", err)
		}
	case <-ctx.Done():
		test.Fatalf("editor never returned: %v", ctx.Err())
	}
	var persisted time.Time
	if err := admin.QueryRow(ctx, `SELECT ends_at FROM public.price_pilots WHERE tenant = 'lisbon' AND id = 'central'`).Scan(&persisted); err != nil || !persisted.Equal(wantEnd) {
		test.Fatalf("stored ends_at = %s, error = %v, want %s", persisted, err, wantEnd)
	}
}
