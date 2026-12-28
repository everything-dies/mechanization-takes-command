package integration_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"example.com/parking/features/check"
	"example.com/parking/store/tables"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func guardedPilots(test *testing.T) (*pgxpool.Pool, platform.Dependencies) {
	test.Helper()
	pool := storetest.New(test,
		`INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'west')`,
		`INSERT INTO public.price_pilots (tenant, id, starts_at, ends_at, status) VALUES
			('lisbon', 'riverside', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled'),
			('lisbon', 'central', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled'),
			('porto', 'central', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled')`,
	)
	deps := check.Dependencies(pool)
	flows := postgres.Flows{}
	ctx := test.Context()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run := platform.FlowRun{Tenant: "lisbon", ID: "pilot-review", Feature: "pilot-sample-size", Region: "west",
			State: "pending", StateVersion: 1, StateData: []byte("{}"), ExpiresAt: deps.Clock.Now().Add(time.Hour)}
		if err := flows.Insert(ctx, tx, run); err != nil {
			return err
		}
		// The second guard has the ID of a pilot in a different table, so it must not hold that pilot.
		for _, row := range []platform.FlowGuard{{RowTable: "price_pilots", RowID: "central"}, {RowTable: "tariffs", RowID: "riverside"}} {
			row.Tenant, row.RunID = run.Tenant, run.ID
			if err := flows.InsertGuard(ctx, tx, row); err != nil {
				return err
			}
		}
		return nil
	})
	return pool, deps
}

func pilotSnapshot(test *testing.T, admin *pgxpool.Pool) string {
	test.Helper()
	var snapshot string
	if err := admin.QueryRow(test.Context(), `SELECT jsonb_agg(price_pilots ORDER BY tenant, id)::text FROM public.price_pilots`).Scan(&snapshot); err != nil {
		test.Fatal(err)
	}
	return snapshot
}

func TestGuardColumnsRejectsInvalidColumns(test *testing.T) {
	admin := storetest.Admin(test, storetest.New(test))
	for _, fixture := range []struct{ columns, diagnostic string }{
		{"ARRAY[]::text[]", "requires at least one column"},
		{"ARRAY['target_occupancy']", "unknown column target_occupancy"},
		{"ARRAY[NULL]::text[]", "unknown column"},
	} {
		_, err := admin.Exec(test.Context(), "SELECT public.guard_columns('public.price_pilots', "+fixture.columns+")")
		if err == nil || !strings.Contains(err.Error(), fixture.diagnostic) {
			test.Errorf("guard_columns(%s) = %v, want %q", fixture.columns, err, fixture.diagnostic)
		}
	}
	_, err := admin.Exec(test.Context(), "SELECT public.guard_columns('public.tenants', ARRAY['name'])")
	if err == nil || !strings.Contains(err.Error(), "unknown column tenant on tenants") {
		test.Errorf("guard_columns on a table without a tenant = %v, want unknown column tenant", err)
	}
}

func TestGuardColumnsReplacesItsList(test *testing.T) {
	pool, deps := guardedPilots(test)
	ctx := test.Context()
	if _, err := storetest.Admin(test, pool).Exec(ctx, "SELECT public.guard_columns('public.price_pilots', ARRAY['status'])"); err != nil {
		test.Fatal(err)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		return postponePilotEnd(ctx, tx)
	})
	err := deps.Store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		row, err := tables.PricePilots.Get(ctx, tx, "central")
		if err != nil {
			return err
		}
		row.Status = "active"
		_, err = tables.PricePilots.Put(ctx, tx, row, row.Version)
		return err
	})
	if !errors.Is(err, platform.ErrGuarded) {
		test.Errorf("status update = %v, want ErrGuarded", err)
	}
}

func TestGuardedPricePilotWrites(test *testing.T) {
	pool, deps := guardedPilots(test)
	admin := storetest.Admin(test, pool)
	before := pilotSnapshot(test, admin)
	ctx := test.Context()
	editStart := func(tx platform.Tx) error {
		row, err := tables.PricePilots.Get(ctx, tx, "central")
		if err != nil {
			return err
		}
		row.StartsAt.Time = row.StartsAt.Time.Add(time.Hour)
		_, err = tables.PricePilots.Put(ctx, tx, row, row.Version)
		return err
	}
	// Changing a key bypasses the typed table API. Check the trigger as the application role.
	for name, statement := range map[string]string{
		"SQL changes ID":     "UPDATE public.price_pilots SET id = 'uptown' WHERE id = 'central'",
		"SQL changes tenant": "UPDATE public.price_pilots SET tenant = 'coimbra' WHERE id = 'central'",
	} {
		test.Run(name, func(test *testing.T) {
			err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, "SET LOCAL app.tenant = 'lisbon'"); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, statement)
				return err
			})
			if failure, ok := errors.AsType[*pgconn.PgError](err); !ok || failure.Code != "SC409" {
				test.Errorf("write returned %v, want SC409", err)
			}
			if got := pilotSnapshot(test, admin); got != before {
				test.Errorf("pilots after refusal = %s, want %s", got, before)
			}
		})
	}
	for _, scenario := range []struct {
		name string
		work func(platform.Tx) error
	}{
		{"Put", editStart},
		{"Delete", func(tx platform.Tx) error { return tables.PricePilots.Delete(ctx, tx, "central") }},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			err := deps.Store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, scenario.work)
			if !errors.Is(err, platform.ErrGuarded) {
				test.Errorf("write returned %v, want ErrGuarded", err)
			}
			if got := pilotSnapshot(test, admin); got != before {
				test.Errorf("pilots after refusal = %s, want %s", got, before)
			}
		})
	}
	test.Run("Replace", func(test *testing.T) {
		check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
			row, err := tables.PricePilots.Get(ctx, tx, "riverside")
			if err != nil {
				return err
			}
			row.ID = "harbour"
			err = tables.PricePilots.Replace(ctx, tx, store.All[tables.PricePilot](), []tables.PricePilot{row})
			if !errors.Is(err, platform.ErrGuarded) {
				test.Errorf("Replace returned %v, want ErrGuarded", err)
				return err
			}
			_, err = tables.PricePilots.Get(ctx, tx, "riverside")
			return err
		})
		if got := pilotSnapshot(test, admin); got != before {
			test.Errorf("pilots after Replace = %s, want %s", got, before)
		}
	})
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		row, err := tables.PricePilots.Get(ctx, tx, "central")
		if err != nil {
			return err
		}
		row.Status = "active"
		_, err = tables.PricePilots.Put(ctx, tx, row, row.Version)
		return err
	})
	check.Transaction(test, deps.Store, "porto", editStart)
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error { return tables.PricePilots.Delete(ctx, tx, "riverside") })
	var lisbonStatus string
	var portoStart time.Time
	err := admin.QueryRow(ctx, `SELECT lisbon.status, porto.starts_at
		FROM public.price_pilots lisbon JOIN public.price_pilots porto USING (id)
		WHERE id = 'central' AND lisbon.tenant = 'lisbon' AND porto.tenant = 'porto'`).Scan(&lisbonStatus, &portoStart)
	if err != nil || lisbonStatus != "active" || !portoStart.Equal(time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)) {
		test.Fatalf("allowed updates left Lisbon status %q and Porto start %s: %v", lisbonStatus, portoStart, err)
	}
}

func TestGuardedApplyKeepsVersionPreconditions(test *testing.T) {
	pool, deps := guardedPilots(test)
	admin := storetest.Admin(test, pool)
	before := pilotSnapshot(test, admin)
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			return factory.Serve(runtime, service, factory.Endpoint[struct{}, tables.PricePilot, struct{}]{
				Name: "reschedule-price-pilot", Route: "PUT /price-pilots/{id}",
				Resource: &factory.Source{Param: "id", Row: "price_pilots"},
				Row: factory.RowResource(tables.PricePilots, func(row tables.PricePilot) (string, int64) {
					return row.ID, row.Version
				}),
				Validate:  func(struct{}) error { return nil },
				Authorize: func(platform.Identity, tables.PricePilot, struct{}) error { return nil },
				Apply: func(_ context.Context, _ factory.Env, row tables.PricePilot, _ struct{}) (tables.PricePilot, struct{}, error) {
					row.StartsAt.Time = row.StartsAt.Time.Add(time.Hour)
					return row, struct{}{}, nil
				},
			})
		})
	})
	for _, fixture := range []struct {
		version string
		status  int
	}{
		{`"1"`, http.StatusConflict},
		{`"8"`, http.StatusPreconditionFailed},
	} {
		answer := check.Request(test.Context(), service, http.MethodPut, "/price-pilots/central", "officer", "{}", [2]string{"If-Match", fixture.version})
		if answer.Code != fixture.status {
			test.Errorf("If-Match %s returned %d %s, want %d", fixture.version, answer.Code, answer.Body, fixture.status)
		}
	}
	if got := pilotSnapshot(test, admin); got != before {
		test.Errorf("pilots after Apply = %s, want %s", got, before)
	}
	ctx := test.Context()
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		row, err := tables.PricePilots.Get(ctx, tx, "riverside")
		if err != nil {
			return err
		}
		row.Status = "active"
		return tables.PricePilots.Replace(ctx, tx, tables.PricePilots.C.ID.Is(row.ID), []tables.PricePilot{row})
	})
	stale := check.Request(ctx, service, http.MethodPut, "/price-pilots/riverside", "officer", "{}", [2]string{"If-Match", `"1"`})
	if stale.Code != http.StatusPreconditionFailed {
		test.Errorf("stale edit after Replace returned %d %s, want 412", stale.Code, stale.Body)
	}
}

func TestGuardedConsumerExhaustsAttempts(test *testing.T) {
	pool, deps := guardedPilots(test)
	admin := storetest.Admin(test, pool)
	before := pilotSnapshot(test, admin)
	queue := &fake.Queue{}
	deps.Queue = queue
	const attempts = 3
	calls := 0
	handler := factory.New(deps).Handler(factory.Consumer{
		Topic: "pilot.rescheduled", Attempts: attempts,
		Poison: factory.DefaultPoison,
		Handle: func(ctx context.Context, tx platform.Tx, _ platform.Message) error {
			calls++
			return postponePilotEnd(ctx, tx)
		},
	})
	for attempt := 1; attempt <= attempts; attempt++ {
		err := handler(test.Context(), platform.Message{ID: "reschedule-central", Topic: "pilot.rescheduled", Tenant: "lisbon", Attempt: attempt})
		if attempt == attempts && err != nil || attempt < attempts && !errors.Is(err, platform.ErrGuarded) {
			test.Errorf("consumer attempt %d returned %v", attempt, err)
		}
		if dead := queue.DeadLetters(); attempt < attempts && len(dead) != 0 {
			test.Errorf("consumer dead letters after attempt %d = %v, want none", attempt, dead)
		}
	}
	dead := queue.DeadLetters()
	if calls != attempts || len(dead) != 1 || dead[0].Message.ID != "reschedule-central" ||
		dead[0].Message.Attempt != attempts || dead[0].Reason != "409: the resource is guarded by an open flow" {
		test.Errorf("consumer made %d attempts and dead letters = %+v, want %d attempts and one guarded dead letter", calls, dead, attempts)
	}
	if got := pilotSnapshot(test, admin); got != before {
		test.Errorf("pilots after consumer = %s, want %s", got, before)
	}
}

func TestGuardedSweepRecordsFailedTick(test *testing.T) {
	pool, deps := guardedPilots(test)
	admin := storetest.Admin(test, pool)
	before := pilotSnapshot(test, admin)
	const name = "reconcile-price-pilot"
	deps.Deployment = platform.Deployment{Region: "west", Intervals: map[string]time.Duration{name: time.Minute}}
	deps.Tenants = postgres.NewTenants(pool, deps.Deployment)
	leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(pool), finished: make(chan sweepCompletion, 1)}
	deps.Schedules = leases
	var now time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	clock := fake.NewControlledClock()
	clock.Advance(now.Sub(clock.Now()))
	deps.Clock = clock
	check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			task := factory.ScheduleTask{Name: name, Scope: "tenant", Trigger: "interval", Interval: name, Deadline: sweepDeadline, MaxHold: time.Minute}
			return factory.RegisterSweep(runtime, service, task, tables.PricePilots, 10, 0,
				func(factory.Tick) store.Filter[tables.PricePilot] { return tables.PricePilots.C.ID.Is("central") },
				func(ctx context.Context, env factory.Env, _ tables.PricePilot, _ factory.Tick) error {
					return postponePilotEnd(ctx, env.Tx)
				})
		})
	})
	select {
	case result := <-leases.finished:
		if result.outcome != "failed" || result.err != nil {
			test.Fatalf("sweep outcome = %q, finish error = %v, want failed tick", result.outcome, result.err)
		}
	case <-time.After(sweepDeadline):
		test.Fatal("guarded sweep did not finish")
	}
	var outcome string
	err := admin.QueryRow(test.Context(), `SELECT last_outcome FROM public.schedule_state
		WHERE region = 'west' AND tenant_scope = 'lisbon' AND job_name = $1`, name).Scan(&outcome)
	if err != nil || outcome != "failed" {
		test.Errorf("stored schedule outcome = %q, error = %v, want failed", outcome, err)
	}
	if got := pilotSnapshot(test, admin); got != before {
		test.Errorf("pilots after sweep = %s, want %s", got, before)
	}
}

func postponePilotEnd(ctx context.Context, tx platform.Tx) error {
	row, err := tables.PricePilots.Get(ctx, tx, "central")
	if err != nil {
		return err
	}
	row.EndsAt.Time = row.EndsAt.Time.Add(time.Hour)
	_, err = tables.PricePilots.Put(ctx, tx, row, row.Version)
	return err
}
