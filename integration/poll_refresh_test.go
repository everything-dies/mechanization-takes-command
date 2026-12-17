package integration_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	checkdrivergroups "github.com/fernandocamargo/contracts-experiment/service-contracts/features/check-driver-groups"
	expirepricepilots "github.com/fernandocamargo/contracts-experiment/service-contracts/features/expire-price-pilots"
	refreshdrivergroups "github.com/fernandocamargo/contracts-experiment/service-contracts/features/refresh-driver-groups"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func startTask(test *testing.T, pool *pgxpool.Pool, database platform.Store, name string, mount factory.Mount) *observedLeases {
	test.Helper()
	var now time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	clock := fake.NewControlledClock()
	clock.Advance(now.Sub(clock.Now()))
	leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(pool), finished: make(chan sweepCompletion, 1)}
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "west", Intervals: map[string]time.Duration{name: time.Microsecond}},
		Clock: clock, Store: database, Tenants: postgres.NewTenants(pool, platform.Deployment{Region: "west"}), Schedules: leases}
	service, err := factory.Build(deps, mount)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(test.Context()), 5*time.Second)
		defer cancel()
		if err := service.Stop(ctx); err != nil {
			test.Error(err)
		}
	})
	return &leases
}

type pilotTestTx struct {
	store.RelationalAccess
	platform.Tx
}

func (tx pilotTestTx) Publish(topic string, message platform.Message) error {
	message.ID, message.TraceID = factory.NewID(), "pilot-test"
	return tx.Tx.Publish(topic, message)
}

func awaitFinish(test *testing.T, leases *observedLeases) sweepCompletion {
	test.Helper()
	select {
	case finished := <-leases.finished:
		if finished.err != nil {
			test.Fatal(finished.err)
		}
		return finished
	case <-time.After(5 * time.Second):
		test.Fatal("scheduled task did not finish")
		return sweepCompletion{}
	}
}

func TestPollDiscardsStaleObservation(test *testing.T) {
	pool, database := sweepDatabase(test)
	ctx := test.Context()
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
		_, err := tables.DriverGroups.Put(ctx, tx, tables.DriverGroup{ID: "resident", Revision: "r1", Name: "Residents"}, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	task := factory.ScheduleTask{Name: "poll-driver-groups", Trigger: "interval", Interval: "poll-driver-groups", Scope: "tenant",
		Deadline: 3 * time.Second, MinHold: time.Second, MaxHold: 5 * time.Second}
	mount := func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.RegisterPoll(runtime, service, task, tables.DriverGroups, 10, func(row tables.DriverGroup) string { return fmt.Sprintf("%d:%s", row.Version, row.Generation) },
			func(factory.Tick) store.Filter[tables.DriverGroup] { return store.Filter[tables.DriverGroup]{} },
			func(context.Context, factory.Services, tables.DriverGroup, factory.Tick) (string, error) {
				close(started)
				<-release
				return "outside-r2", nil
			}, func(ctx context.Context, env factory.Env, row tables.DriverGroup, observation string, _ factory.Tick) error {
				row.Revision = observation
				_, err := tables.DriverGroups.Put(ctx, env.Tx, row, row.Version)
				return err
			})
	}
	leases := startTask(test, pool, database, task.Name, mount)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		test.Fatal("Observe did not start")
	}
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
		if err := tables.DriverGroups.Delete(ctx, tx, "resident"); err != nil {
			return err
		}
		_, err := tables.DriverGroups.Put(ctx, tx, tables.DriverGroup{ID: "resident", Revision: "replacement-r3", Name: "Replacement"}, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	close(release)
	awaitFinish(test, leases)
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity, ReadOnly: true}, func(tx platform.Tx) error {
		row, err := tables.DriverGroups.Get(ctx, tx, "resident")
		if err == nil && (row.Revision != "replacement-r3" || row.Name != "Replacement" || row.Version != 1) {
			test.Errorf("stale observation overwrote callback: %+v", row)
		}
		return err
	}); err != nil {
		test.Fatal(err)
	}
}

func TestGeneratedPollDiscardsObservationForRecreatedRow(test *testing.T) {
	pool, database := sweepDatabase(test)
	ctx := test.Context()
	options := platform.TxOptions{Tenant: sweepCity}
	const id = "resident"
	if err := database.Transaction(ctx, options, func(tx platform.Tx) error {
		_, err := tables.DriverGroups.Put(ctx, tx, tables.DriverGroup{ID: id, Revision: "r1", Name: "Residents"}, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}

	started, release := make(chan struct{}), make(chan struct{})
	signalStarted := sync.OnceFunc(func() { close(started) })
	mux := http.NewServeMux()
	mux.HandleFunc("GET /groups/"+id, func(writer http.ResponseWriter, request *http.Request) {
		signalStarted()
		select {
		case <-release:
			writer.Header().Set("Content-Type", "application/json")
			_, _ = writer.Write([]byte(`{"id":"resident","revision":"outside-r2","name":"Outside residents"}`))
		case <-request.Context().Done():
		}
	})
	server := httptest.NewServer(mux)
	test.Cleanup(server.Close)

	var now time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	clock := fake.NewControlledClock()
	clock.Advance(now.Sub(clock.Now()))
	leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(pool), finished: make(chan sweepCompletion, 1)}
	deployment := platform.Deployment{Region: "west", Cron: map[string]string{"check-driver-groups": "* * * * *"},
		Services: map[string]string{"driver-schema": server.URL}}
	service, buildErr := checkdrivergroups.NewService(platform.Dependencies{Deployment: deployment, Config: startupConfig{},
		Clock: clock, Store: database, Tenants: postgres.NewTenants(pool, deployment), Schedules: leases})
	if buildErr != nil {
		test.Fatal(buildErr)
	}
	if err := service.Start(ctx); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := service.Stop(stop); err != nil {
			test.Error(err)
		}
	})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		test.Fatal("generated poll did not request the driver group")
	}

	var replacement tables.DriverGroup
	if writeErr := database.Transaction(ctx, options, func(tx platform.Tx) error {
		if err := tables.DriverGroups.Delete(ctx, tx, id); err != nil {
			return err
		}
		var err error
		replacement, err = tables.DriverGroups.Put(ctx, tx, tables.DriverGroup{ID: id, Revision: "replacement-r3", Name: "Replacement"}, platform.Absent)
		return err
	}); writeErr != nil {
		test.Fatal(writeErr)
	}
	close(release)
	finished := awaitFinish(test, &leases)
	options.ReadOnly = true
	if readErr := database.Transaction(ctx, options, func(tx platform.Tx) error {
		row, err := tables.DriverGroups.Get(ctx, tx, id)
		if err == nil && row != replacement {
			test.Errorf("stale observation changed replacement: got %+v, want %+v", row, replacement)
		}
		return err
	}); readErr != nil {
		test.Fatal(readErr)
	}
	if finished.outcome != "empty" {
		test.Errorf("generated poll outcome = %q, want empty", finished.outcome)
	}
}

func TestPilotTimeBoundaries(test *testing.T) {
	pool, database := sweepDatabase(test)
	admin := storetest.Admin(test, pool)
	if _, err := admin.Exec(test.Context(), "INSERT INTO public.tenants (id, name, region) VALUES ('porto', 'Porto', 'west')"); err != nil {
		test.Fatal(err)
	}
	var now time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	start := now.UTC().Truncate(time.Microsecond)
	end := start.Add(time.Hour)
	ctx := test.Context()
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
		for _, pilot := range []tables.PricePilot{
			{ID: "starts", StartsAt: pgtype.Timestamptz{Time: start, Valid: true}, EndsAt: pgtype.Timestamptz{Time: end, Valid: true}, Status: "scheduled"},
			{ID: "ends", StartsAt: pgtype.Timestamptz{Time: start.Add(-time.Hour), Valid: true}, EndsAt: pgtype.Timestamptz{Time: start, Valid: true}, Status: "active"},
			{ID: "missed", StartsAt: pgtype.Timestamptz{Time: start.Add(-2 * time.Hour), Valid: true}, EndsAt: pgtype.Timestamptz{Time: start.Add(-time.Hour), Valid: true}, Status: "scheduled"},
			{ID: "cancelled", StartsAt: pgtype.Timestamptz{Time: start, Valid: true}, EndsAt: pgtype.Timestamptz{Time: end, Valid: true}, Status: "cancelled"},
			{ID: "isolation", StartsAt: pgtype.Timestamptz{Time: end, Valid: true}, EndsAt: pgtype.Timestamptz{Time: end.Add(time.Hour), Valid: true}, Status: "scheduled"},
		} {
			if _, err := tables.PricePilots.Put(ctx, tx, pilot, platform.Absent); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: "porto"}, func(tx platform.Tx) error {
		_, err := tables.PricePilots.Put(ctx, tx, tables.PricePilot{ID: "starts", StartsAt: pgtype.Timestamptz{Time: start, Valid: true}, EndsAt: pgtype.Timestamptz{Time: end, Valid: true}, Status: "scheduled"}, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity, ReadOnly: true}, func(tx platform.Tx) error {
		keys, _, err := tables.PricePilots.Keys(ctx, tx, expirepricepilots.Select(factory.Tick{StartedAt: start}), nil, 100)
		if err == nil && !slices.Equal(keys, []string{"ends", "missed", "starts"}) {
			test.Errorf("boundary candidates: %v", keys)
		}
		return err
	}); err != nil {
		test.Fatal(err)
	}
	for id, at := range map[string]time.Time{"starts": start, "ends": start, "missed": start, "cancelled": start} {
		if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
			pilot, err := tables.PricePilots.GetForUpdate(ctx, tx, id)
			if err != nil {
				return err
			}
			return expirepricepilots.Reconcile(ctx, factory.Env{Tx: pilotTestTx{RelationalAccess: store.ForwardRelationalAccess(tx), Tx: tx}}, pilot, factory.Tick{StartedAt: at})
		}); err != nil {
			test.Fatal(err)
		}
	}
	// Revisit a transitioned row as a later sweep would; the state decision must not publish twice.
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
		pilot, err := tables.PricePilots.GetForUpdate(ctx, tx, "starts")
		if err != nil {
			return err
		}
		return expirepricepilots.Reconcile(ctx, factory.Env{Tx: pilotTestTx{RelationalAccess: store.ForwardRelationalAccess(tx), Tx: tx}}, pilot, factory.Tick{StartedAt: start})
	}); err != nil {
		test.Fatal(err)
	}
	for city, expected := range map[string]map[string]string{
		sweepCity: {"starts": "active", "ends": "ended", "missed": "ended", "cancelled": "cancelled", "isolation": "scheduled"},
		"porto":   {"starts": "scheduled"},
	} {
		if err := database.Transaction(ctx, platform.TxOptions{Tenant: city, ReadOnly: true}, func(tx platform.Tx) error {
			for id, status := range expected {
				pilot, err := tables.PricePilots.Get(ctx, tx, id)
				if err != nil || pilot.Status != status {
					test.Errorf("%s/%s status=%q err=%v, want %q", city, id, pilot.Status, err, status)
				}
			}
			return nil
		}); err != nil {
			test.Fatal(err)
		}
	}
	if messages := check.Outbox(test, pool, "price-pilot.changed"); len(messages) != 3 {
		test.Fatalf("pilot transition events=%d, want 3 without duplicates", len(messages))
	}
}

func TestRefreshPagesAndFailures(test *testing.T) {
	pool, database := sweepDatabase(test)
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: sweepCity}, func(tx platform.Tx) error {
		_, err := tables.DriverGroups.Put(test.Context(), tx, tables.DriverGroup{ID: "absent", Revision: "r1", Name: "Absent from partial source"}, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	task := factory.ScheduleTask{Name: "refresh-driver-groups-test", Trigger: "interval", Interval: "refresh-driver-groups-test", Scope: "tenant",
		Deadline: 3 * time.Second, MinHold: time.Second, MaxHold: 5 * time.Second}
	var mu sync.Mutex
	var limits []int
	var reconciled []string
	mount := func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.RegisterRefresh(runtime, service, task, 2,
			func(_ context.Context, _ factory.Services, _ factory.Tick, request factory.PageRequest) (factory.Page[string], error) {
				mu.Lock()
				defer mu.Unlock()
				limits = append(limits, request.Limit)
				switch request.Cursor {
				case "":
					return factory.Page[string]{Items: []string{"a", "b"}, Next: "page-2"}, nil
				case "page-2":
					return factory.Page[string]{}, errors.New("source page failed")
				default:
					return factory.Page[string]{}, errors.New("unexpected cursor")
				}
			}, func(_ context.Context, _ factory.Env, item string, _ factory.Tick) error {
				if item == "b" {
					return errors.New("one item failed")
				}
				mu.Lock()
				reconciled = append(reconciled, item)
				mu.Unlock()
				return nil
			})
	}
	leases := startTask(test, pool, database, task.Name, mount)
	finished := awaitFinish(test, leases)
	mu.Lock()
	gotLimits, gotItems := append([]int(nil), limits...), append([]string(nil), reconciled...)
	mu.Unlock()
	if finished.outcome != "failed" || !reflect.DeepEqual(gotLimits, []int{2, 2}) || !reflect.DeepEqual(gotItems, []string{"a"}) {
		test.Fatalf("refresh outcome=%s limits=%v items=%v", finished.outcome, gotLimits, gotItems)
	}
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: sweepCity, ReadOnly: true}, func(tx platform.Tx) error {
		row, err := tables.DriverGroups.Get(test.Context(), tx, "absent")
		if err != nil || row.Revision != "r1" {
			test.Errorf("partial refresh removed or changed an absent row: %+v, %v", row, err)
		}
		return err
	}); err != nil {
		test.Fatal(err)
	}

	pool, database = sweepDatabase(test)
	repeatTask := factory.ScheduleTask{Name: "refresh-repeat-cursor-test", Trigger: "interval", Interval: "refresh-repeat-cursor-test", Scope: "tenant",
		Deadline: 3 * time.Second, MinHold: time.Second, MaxHold: 5 * time.Second}
	var repeatedItems int
	repeatMount := func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.RegisterRefresh(runtime, service, repeatTask, 1,
			func(_ context.Context, _ factory.Services, _ factory.Tick, request factory.PageRequest) (factory.Page[string], error) {
				return factory.Page[string]{Items: []string{request.Cursor}, Next: "repeat"}, nil
			}, func(context.Context, factory.Env, string, factory.Tick) error { repeatedItems++; return nil })
	}
	leases = startTask(test, pool, database, repeatTask.Name, repeatMount)
	finished = awaitFinish(test, leases)
	if finished.outcome != "failed" || repeatedItems != 1 {
		test.Fatalf("repeated cursor outcome=%s reconciled=%d items", finished.outcome, repeatedItems)
	}
}

func TestGeneratedRefreshUsesDriverSchemaHandle(test *testing.T) {
	pool, database := sweepDatabase(test)
	requests := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.RequestURI()
		if request.URL.Path != "/groups" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"items":[{"id":"resident","revision":"r2","name":"Residents"}],"next":""}`))
	}))
	test.Cleanup(server.Close)
	var now time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	clock := fake.NewControlledClock()
	clock.Advance(now.Sub(clock.Now()))
	leases := observedLeases{ScheduleStore: postgres.NewScheduleStore(pool), finished: make(chan sweepCompletion, 1)}
	deployment := platform.Deployment{Region: "west", Cron: map[string]string{"refresh-driver-groups": "* * * * *"},
		Services: map[string]string{"driver-schema": server.URL}}
	service, err := refreshdrivergroups.NewService(platform.Dependencies{Deployment: deployment, Config: startupConfig{}, Clock: clock,
		Store: database, Tenants: postgres.NewTenants(pool, deployment), Schedules: leases})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(test.Context()), 5*time.Second)
		defer cancel()
		if err := service.Stop(ctx); err != nil {
			test.Error(err)
		}
	})
	finished := awaitFinish(test, &leases)
	if finished.outcome != "success" {
		test.Fatalf("generated refresh outcome = %q", finished.outcome)
	}
	select {
	case request := <-requests:
		if request != "/groups?cursor=&limit=100" {
			test.Fatalf("driver-schema request = %q", request)
		}
	case <-time.After(time.Second):
		test.Fatal("generated refresh did not call the HTTP driver-schema contract")
	}
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: sweepCity, ReadOnly: true}, func(tx platform.Tx) error {
		row, err := tables.DriverGroups.Get(test.Context(), tx, "resident")
		if err != nil || row.Revision != "r2" || row.Name != "Residents" {
			test.Errorf("generated refresh row = %+v, %v", row, err)
		}
		return err
	}); err != nil {
		test.Fatal(err)
	}
}
