package integration_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(tests *testing.M) { storetest.Run(tests) }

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

type observedLeases struct {
	platform.ScheduleStore
	finished chan sweepCompletion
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
	deps := platform.Dependencies{Deployment: deployment, Clock: clock, Store: database,
		Tenants: postgres.NewTenants(pool, deployment), Schedules: leases}
	task := factory.ScheduleTask{Name: "reconcile-tariffs", Scope: "tenant", Trigger: "interval", Interval: "reconcile-tariffs",
		Deadline: sweepDeadline, MaxHold: time.Minute}
	service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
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
