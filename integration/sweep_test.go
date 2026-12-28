package integration_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

const sweepCity = "lisbon"

type selectionHook struct {
	platform.Store
	afterRead func(context.Context) error
}

func (hook selectionHook) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	if err := hook.Store.Transaction(ctx, options, work); err != nil {
		return err
	}
	if options.ReadOnly {
		return hook.afterRead(ctx)
	}
	return nil
}

type sweepCompletion struct {
	lease   platform.Lease
	outcome string
	err     error
}

type leaseDecision struct {
	key         platform.ScheduleKey
	scheduledAt time.Time
	outcome     string
}

type observedDecisions struct {
	mutex   sync.Mutex
	items   []leaseDecision
	changed chan struct{}
}

func newObservedDecisions() *observedDecisions {
	return &observedDecisions{changed: make(chan struct{}, 1)}
}

func (decisions *observedDecisions) record(decision leaseDecision) {
	decisions.mutex.Lock()
	decisions.items = append(decisions.items, decision)
	decisions.mutex.Unlock()
	select {
	case decisions.changed <- struct{}{}:
	default:
	}
}

func (decisions *observedDecisions) hasFinalRegional(scheduledAt time.Time) bool {
	decisions.mutex.Lock()
	defer decisions.mutex.Unlock()
	for _, item := range decisions.items {
		if item.key.Name != "replica-regional-interval" || !item.scheduledAt.Equal(scheduledAt) {
			continue
		}
		switch item.outcome {
		case "acquired", "duplicate", "busy":
			return true
		}
	}
	return false
}

type observedLeases struct {
	platform.ScheduleStore
	finished  chan sweepCompletion
	decisions *observedDecisions
}

func (leases observedLeases) Decide(ctx context.Context, key platform.ScheduleKey, scheduledAt time.Time, minHold, maxHold time.Duration) (platform.TickDecision, error) {
	decision, err := leases.ScheduleStore.Decide(ctx, key, scheduledAt, minHold, maxHold)
	if err == nil && leases.decisions != nil {
		leases.decisions.record(leaseDecision{key: key, scheduledAt: scheduledAt, outcome: decision.Outcome})
	}
	return decision, err
}

func (leases observedLeases) Finish(ctx context.Context, lease platform.Lease, outcome string) error {
	err := leases.ScheduleStore.Finish(ctx, lease, outcome)
	leases.finished <- sweepCompletion{lease: lease, outcome: outcome, err: err}
	return err
}

func sweepDatabase(test *testing.T) (*pgxpool.Pool, *postgres.Store) {
	test.Helper()
	pool := storetest.New(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'west')`)
	return pool, postgres.New(pool)
}

func insertTariffs(test *testing.T, database platform.Store, keys ...string) {
	test.Helper()
	ctx := test.Context()
	err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
		for _, key := range keys {
			row := tables.Tariff{ID: key, Name: key, Status: "active", UpdatedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true}}
			_, err := tables.Tariffs.Put(ctx, tx, row, platform.Absent)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
}

const sweepDeadline = 10 * time.Second

func runTariffSweep(test *testing.T, pool *pgxpool.Pool, database platform.Store, size int,
	reconcile func(context.Context, factory.Env, tables.Tariff, factory.Tick) error) sweepCompletion {
	test.Helper()
	deployment := platform.Deployment{Region: "west", Intervals: map[string]time.Duration{"reconcile-tariffs": time.Microsecond}}
	// Each service starts after the previous release on the lease store's clock.
	var now time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	clock := fake.NewControlledClock()
	clock.Advance(now.Sub(clock.Now()))
	leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(pool), finished: make(chan sweepCompletion, 1)}
	deps := platform.Dependencies{Deployment: deployment, Clock: clock, Store: database, Logger: &fake.Logger{},
		Tenants: postgres.NewTenants(pool, deployment), Schedules: leases}
	task := factory.ScheduleTask{Name: "reconcile-tariffs", Scope: "tenant", Trigger: "interval", Interval: "reconcile-tariffs",
		Deadline: sweepDeadline, MaxHold: time.Minute}
	service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
		service.FeatureEvents[task.Name] = []string{"tariff.retired"}
		return factory.RegisterSweep(runtime, service, task, tables.Tariffs, size, time.Hour,
			func(factory.Tick) store.Filter[tables.Tariff] { return tables.Tariffs.C.Status.Is("active") }, reconcile)
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(test.Context()), 5*time.Second)
		defer cancel()
		if err := service.Stop(stop); err != nil {
			test.Error(err)
		}
	}()
	select {
	case result := <-leases.finished:
		if result.err != nil {
			test.Fatal(result.err)
		}
		return result
	case <-time.After(15 * time.Second):
		test.Fatal("sweep did not finish")
		return sweepCompletion{}
	}
}

func TestSweepRechecksEveryItem(test *testing.T) {
	pool, database := sweepDatabase(test)
	admin := storetest.Admin(test, pool)
	insertTariffs(test, database, "a-failed", "b-changed", "c-deleted", "d-current", "e-good")
	var visited []string
	hook := selectionHook{Store: database, afterRead: func(ctx context.Context) error {
		return database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
			if err := tables.Tariffs.Delete(ctx, tx, "c-deleted"); err != nil {
				return err
			}
			for _, key := range []string{"b-changed", "d-current"} {
				row, err := tables.Tariffs.Get(ctx, tx, key)
				if err != nil {
					return err
				}
				if key == "b-changed" {
					row.Status = "retired"
				} else {
					row.Name = "changed after selection"
				}
				if _, err := tables.Tariffs.Put(ctx, tx, row, row.Version); err != nil {
					return err
				}
			}
			return nil
		})
	}}
	completed := runTariffSweep(test, pool, hook, 10, func(ctx context.Context, env factory.Env, row tables.Tariff, tick factory.Tick) error {
		visited = append(visited, row.ID)
		if row.ID == "d-current" && (row.Name != "changed after selection" || row.Version != 2) {
			test.Errorf("reconcile saw stale row %+v", row)
		}
		if !tick.Cutoff.Equal(tick.StartedAt.Add(-time.Hour)) {
			test.Errorf("cutoff = %s for start %s", tick.Cutoff, tick.StartedAt)
		}
		var id string
		err := admin.QueryRow(ctx, `SELECT id FROM public.tariffs WHERE tenant = $1 AND id = $2 FOR UPDATE NOWAIT`,
			sweepCity, row.ID).Scan(&id)
		var lockError *pgconn.PgError
		if !errors.As(err, &lockError) || lockError.Code != "55P03" {
			test.Errorf("candidate %s was not locked during reconcile: %v", row.ID, err)
		}
		row.Status = "retired"
		if _, err := tables.Tariffs.Put(ctx, env.Tx, row, row.Version); err != nil {
			return err
		}
		if err := env.Publish("tariff.retired", row.ID); err != nil {
			return err
		}
		if row.ID == "a-failed" {
			return errors.New("item fails after staging writes")
		}
		return nil
	})
	if completed.outcome != "failed" || !slices.Equal(visited, []string{"a-failed", "d-current", "e-good"}) {
		test.Fatalf("outcome = %q, visited = %v", completed.outcome, visited)
	}
	var active, published int
	err := admin.QueryRow(test.Context(), `SELECT
		(SELECT count(*) FROM public.tariffs WHERE tenant = $1 AND status = 'active' AND id = 'a-failed'),
		(SELECT count(*) FROM public.outbox_messages WHERE tenant = $1 AND topic = 'tariff.retired'
		    AND body IN ('"d-current"'::jsonb, '"e-good"'::jsonb))`, sweepCity).Scan(&active, &published)
	if err != nil || active != 1 || published != 2 {
		test.Fatalf("failed row preserved = %d, successful messages = %d, error = %v", active, published, err)
	}
	var failedMessages int
	err = admin.QueryRow(test.Context(), `SELECT count(*) FROM public.outbox_messages
		WHERE tenant = $1 AND body = '"a-failed"'::jsonb`, sweepCity).Scan(&failedMessages)
	if err != nil || failedMessages != 0 {
		test.Fatalf("failed item messages = %d, error = %v", failedMessages, err)
	}
}

func TestSweepEventuallyVisitsEveryKey(test *testing.T) {
	pool, database := sweepDatabase(test)
	insertTariffs(test, database, "a", "b", "c", "d", "e")
	var old platform.Lease
	var previous time.Time
	for index, want := range [][]string{{"a", "b"}, {"c", "d"}, {"e"}, {"0", "a"}} {
		var page []string
		result := runTariffSweep(test, pool, database, 2, func(_ context.Context, env factory.Env, item tables.Tariff, _ factory.Tick) error {
			page = append(page, item.ID)
			if len(page) == 2 {
				env.Clock.(*fake.Clock).Advance(sweepDeadline)
			}
			if item.ID == "a" {
				return errors.New("permanent failure")
			}
			return nil
		})
		if !result.lease.ScheduledAt.After(previous) {
			test.Fatalf("run %d: occurrence %s must follow %s", index, result.lease.ScheduledAt, previous)
		}
		previous = result.lease.ScheduledAt
		if !slices.Equal(page, want) {
			test.Fatalf("run %d starts after %v: got %v, want %v", index, result.lease.SweepAfter, page, want)
		}
		if index == 0 {
			old = result.lease
			insertTariffs(test, database, "0")
		}
		if index == 1 {
			err := postgres.NewScheduleStore(pool).SaveSweepCursor(test.Context(), old, new("z"))
			if !errors.Is(err, platform.ErrLeaseLost) {
				test.Fatalf("old lease was allowed to move the cursor: %v", err)
			}
		}
	}
}

func TestTwoReplicasOneOwner(test *testing.T) {
	const (
		replicaInterval  = 3 * time.Second
		regionalInterval = 15 * time.Second
		secondStartBound = 5 * time.Second
		busyPollBound    = 5 * time.Second
		heldTaskMargin   = 5 * time.Second
		// The held task deadline must exceed the time this test holds it.
		heldTaskDeadline = secondStartBound + busyPollBound + heldTaskMargin
	)
	pool, _ := sweepDatabase(test)
	admin := storetest.Admin(test, pool)
	newPool := func() *pgxpool.Pool {
		copy, err := pgxpool.NewWithConfig(test.Context(), pool.Config().Copy())
		if err != nil {
			test.Fatal(err)
		}
		test.Cleanup(copy.Close)
		return copy
	}
	stopBusinessWrites := make(chan struct{})
	newService := func(replicaPool *pgxpool.Pool, clockStart time.Time, startContext context.Context, holdInterval bool, entered chan<- struct{}, release <-chan struct{}, finished chan sweepCompletion) (factory.Service, observedLeases, *fake.Clock) {
		clock := fake.NewControlledClock()
		clock.Advance(clockStart.Sub(clock.Now()))
		deployment := platform.Deployment{Region: "west", Cron: map[string]string{"replica-cron": "* * * * *"},
			Intervals: map[string]time.Duration{"replica-interval": replicaInterval, "regional-interval": regionalInterval}}
		leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(replicaPool), finished: finished, decisions: newObservedDecisions()}
		deps := platform.Dependencies{Deployment: deployment, Clock: clock, Store: postgres.New(replicaPool),
			Tenants: postgres.NewTenants(replicaPool, deployment), Schedules: leases}
		mount := func(runtime *factory.Runtime, service *factory.Service) error {
			for _, task := range []factory.ScheduleTask{
				{Name: "replica-cron", Scope: "tenant", Trigger: "cron", Cron: "replica-cron", Task: "run", Deadline: time.Second, MinHold: 2 * time.Second, MaxHold: time.Minute},
				{Name: "replica-interval", Scope: "tenant", Trigger: "interval", Interval: "replica-interval", Task: "run", Deadline: heldTaskDeadline, MinHold: 2 * time.Second, MaxHold: time.Minute},
				{Name: "replica-regional-interval", Scope: "region", Trigger: "interval", Interval: "regional-interval", Task: "run", Deadline: time.Second, MinHold: 2 * time.Second, MaxHold: time.Minute},
			} {
				task.Run = func(ctx context.Context, env factory.Env, tick factory.Tick) error {
					if tick.Tenant == "" {
						return nil
					}
					select {
					case <-stopBusinessWrites:
						return nil
					default:
					}
					if holdInterval && tick.Key[:strings.IndexByte(tick.Key, '/')] == "replica-interval" {
						select {
						case entered <- struct{}{}:
						default:
						}
						select {
						case <-release:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					if _, err := env.Tx.Put("replica-runs", tick.Key, tick.ScheduledAt, platform.Absent); err != nil {
						return err
					}
					return nil
				}
				if err := factory.RegisterSchedule(runtime, service, task); err != nil {
					return err
				}
			}
			return nil
		}
		service, err := factory.Build(deps, mount)
		if err != nil {
			test.Fatal(err)
		}
		if err := service.Start(startContext); err != nil {
			test.Fatal(err)
		}
		return service, leases, clock
	}
	var databaseNow time.Time
	readDatabaseTime := func() {
		test.Helper()
		if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&databaseNow); err != nil {
			test.Fatal(err)
		}
	}
	// Start early enough that the current occurrence's minimum hold clears before the next boundary.
	for {
		readDatabaseTime()
		sinceBoundary := databaseNow.Sub(databaseNow.UTC().Truncate(regionalInterval))
		if sinceBoundary >= 200*time.Millisecond && sinceBoundary <= 3*time.Second {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	regionalBoundary := databaseNow.UTC().Truncate(regionalInterval).Add(regionalInterval)
	clockBucket := databaseNow.UTC().Truncate(replicaInterval)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	firstFinished, secondFinished := make(chan sweepCompletion, 16), make(chan sweepCompletion, 16)
	secondPool := newPool()
	first, firstLeases, _ := newService(pool, clockBucket.Add(time.Millisecond), test.Context(), true, entered, release, firstFinished)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		test.Fatal("first replica did not enter its interval transaction")
	}
	secondStart := clockBucket.Add(replicaInterval + time.Millisecond)
	secondStartContext, cancelSecondStart := context.WithTimeout(test.Context(), secondStartBound)
	defer cancelSecondStart()
	second, secondLeases, secondClock := newService(secondPool, secondStart, secondStartContext, false, entered, release, secondFinished)
	deadline := time.After(busyPollBound)
	for {
		totals, err := secondLeases.Ticks(test.Context(), "west")
		if err != nil {
			test.Fatal(err)
		}
		var busy int64
		for _, total := range totals {
			if total.Job == "replica-interval" {
				busy = total.Busy
			}
		}
		if busy == 1 {
			break
		}
		select {
		case <-deadline:
			test.Fatalf("replica interval busy count = %d, want 1", busy)
		case <-time.After(10 * time.Millisecond):
		}
	}
	close(release)
	seen := make(map[string]int)
	var completions []sweepCompletion
	for range 3 {
		select {
		case result := <-firstFinished:
			completions = append(completions, result)
			if result.err != nil || result.outcome != "success" {
				test.Fatalf("first replica finish = %q: %v", result.outcome, result.err)
			}
			seen[result.lease.Key.Name]++
		case <-time.After(5 * time.Second):
			test.Fatal("cron, interval and regional interval did not commit")
		}
	}
	if seen["replica-cron"] != 1 || seen["replica-interval"] != 1 || seen["replica-regional-interval"] != 1 {
		test.Fatalf("first occurrence counts = %v, want each task once", seen)
	}
	if err := first.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
	restartedFinished := make(chan sweepCompletion, 16)
	restarted, restartedLeases, restartedClock := newService(newPool(), secondStart, test.Context(), false, entered, release, restartedFinished)
	stoppedReplicas := false
	defer func() {
		if stoppedReplicas {
			return
		}
		for _, service := range []factory.Service{second, restarted} {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(test.Context()), 5*time.Second)
			defer cancel()
			if err := service.Stop(ctx); err != nil {
				test.Error(err)
			}
		}
	}()
	for {
		readDatabaseTime()
		if !databaseNow.Before(regionalBoundary) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(stopBusinessWrites)
	secondClock.Advance(regionalBoundary.Sub(secondClock.Now()))
	restartedClock.Advance(regionalBoundary.Sub(restartedClock.Now()))
	regionalDeadline := time.After(5 * time.Second)
	regionalFinished := false
	for !regionalFinished || !secondLeases.decisions.hasFinalRegional(regionalBoundary) || !restartedLeases.decisions.hasFinalRegional(regionalBoundary) {
		select {
		case result := <-secondFinished:
			completions = append(completions, result)
			if result.lease.Key.Name == "replica-regional-interval" && result.lease.ScheduledAt.Equal(regionalBoundary) {
				regionalFinished = true
			}
		case result := <-restartedFinished:
			completions = append(completions, result)
			if result.lease.Key.Name == "replica-regional-interval" && result.lease.ScheduledAt.Equal(regionalBoundary) {
				regionalFinished = true
			}
		case <-secondLeases.decisions.changed:
		case <-restartedLeases.decisions.changed:
		case <-regionalDeadline:
			test.Fatalf("regional interval did not settle at %s (finished=%t second=%t restarted=%t)",
				regionalBoundary, regionalFinished,
				secondLeases.decisions.hasFinalRegional(regionalBoundary),
				restartedLeases.decisions.hasFinalRegional(regionalBoundary))
		}
	}
	stoppedReplicas = true
	for _, service := range []factory.Service{second, restarted} {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(test.Context()), 5*time.Second)
		err := service.Stop(ctx)
		cancel()
		if err != nil {
			test.Fatal(err)
		}
	}
	for _, finished := range []chan sweepCompletion{firstFinished, secondFinished, restartedFinished} {
		for draining := true; draining; {
			select {
			case result := <-finished:
				completions = append(completions, result)
			default:
				draining = false
			}
		}
	}
	type occurrence struct {
		name, region, tenant string
		scheduledAt          time.Time
	}
	seenOccurrences := make(map[occurrence]int)
	regionalRuns := 0
	for _, result := range completions {
		if result.err != nil {
			test.Fatalf("completion %s at %s failed finish: %v", result.lease.Key.Name, result.lease.ScheduledAt, result.err)
		}
		key := occurrence{result.lease.Key.Name, result.lease.Key.Region, result.lease.Key.Tenant, result.lease.ScheduledAt}
		seenOccurrences[key]++
		if seenOccurrences[key] > 1 {
			test.Fatalf("replicas duplicated %s at %s", key.name, key.scheduledAt)
		}
		if key.name == "replica-regional-interval" && key.scheduledAt.Equal(regionalBoundary) {
			if result.outcome != "success" {
				test.Fatalf("regional interval outcome = %q, want success", result.outcome)
			}
			regionalRuns++
		}
	}
	if regionalRuns != 1 {
		test.Fatalf("regional interval ran %d times at %s, want once", regionalRuns, regionalBoundary)
	}
	var rows int
	if err := admin.QueryRow(test.Context(), "SELECT count(*) FROM public.documents WHERE tenant = $1 AND name = 'replica-runs'", sweepCity).Scan(&rows); err != nil || rows != 2 {
		test.Fatalf("fenced business writes = %d, want cron and interval once each: %v", rows, err)
	}
	var acquiredAt, minimumUntil, lockedUntil time.Time
	if err := admin.QueryRow(test.Context(), `SELECT acquired_at, min_until, locked_until FROM public.schedule_state
		WHERE region = 'west' AND tenant_scope = $1 AND job_name = 'replica-interval'`, sweepCity).Scan(&acquiredAt, &minimumUntil, &lockedUntil); err != nil {
		test.Fatal(err)
	}
	if minimumUntil.Before(acquiredAt.Add(2*time.Second)) || lockedUntil.Before(minimumUntil) {
		test.Fatalf("minimum hold not retained: acquired=%s minimum=%s locked=%s", acquiredAt, minimumUntil, lockedUntil)
	}
	totals, err := firstLeases.Ticks(test.Context(), "west")
	if err != nil {
		test.Fatal(err)
	}
	var busyCount int64
	for _, total := range totals {
		if total.Job == "replica-interval" {
			busyCount = total.Busy
		}
	}
	if busyCount != 1 {
		test.Fatalf("busy count = %d, want 1", busyCount)
	}
}

func TestDispatcherRetriesEarlyLeaseWhileOccurrenceIsCurrent(test *testing.T) {
	pool, database := sweepDatabase(test)
	var databaseNow time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&databaseNow); err != nil {
		test.Fatal(err)
	}
	ahead := databaseNow.UTC().Truncate(time.Second).Add(time.Second + 100*time.Millisecond)
	if !ahead.After(databaseNow) {
		test.Fatalf("service clock %s is not ahead of database %s", ahead, databaseNow)
	}
	clock := fake.NewControlledClock()
	clock.Advance(ahead.Sub(clock.Now()))
	deployment := platform.Deployment{Region: "west", Intervals: map[string]time.Duration{"early-retry": time.Second}}
	leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(pool), finished: make(chan sweepCompletion, 1)}
	deps := platform.Dependencies{Deployment: deployment, Clock: clock, Store: database,
		Tenants: postgres.NewTenants(pool, deployment), Schedules: leases}
	task := factory.ScheduleTask{Name: "early-retry", Scope: "tenant", Trigger: "interval", Interval: "early-retry", Task: "run",
		Deadline: 2 * time.Second, MinHold: 0, MaxHold: 10 * time.Second,
		Run: func(_ context.Context, env factory.Env, tick factory.Tick) error {
			_, err := env.Tx.Put("replica-runs", tick.Key, tick.ScheduledAt, platform.Absent)
			return err
		}}
	service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.RegisterSchedule(runtime, service, task)
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(test.Context()), 5*time.Second)
		defer cancel()
		if stopErr := service.Stop(ctx); stopErr != nil {
			test.Error(stopErr)
		}
	})
	select {
	case completed := <-leases.finished:
		if completed.err != nil || completed.outcome != "success" {
			test.Fatalf("early occurrence finished with outcome %q: %v", completed.outcome, completed.err)
		}
	case <-time.After(5 * time.Second):
		test.Fatal("early occurrence was not retried")
	}
	if err := service.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
	var rows int
	if err := storetest.Admin(test, pool).QueryRow(test.Context(), "SELECT count(*) FROM public.documents WHERE tenant = $1 AND name = 'replica-runs'", sweepCity).Scan(&rows); err != nil || rows != 1 {
		test.Fatalf("early occurrence writes = %d, want exactly one: %v", rows, err)
	}
}
