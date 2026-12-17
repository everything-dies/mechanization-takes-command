package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func independentPool(test *testing.T, poolConfig *pgxpool.Config) *pgxpool.Pool {
	test.Helper()
	pool, err := pgxpool.NewWithConfig(test.Context(), poolConfig.Copy())
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(pool.Close)
	return pool
}

func setLeaseExpiry(ctx context.Context, pool *pgxpool.Pool, key platform.ScheduleKey, expiry time.Time) error {
	return inTenant(ctx, pool, key.Tenant, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE public.schedule_state SET locked_until = $4
			WHERE region = $1 AND tenant_scope = $2 AND job_name = $3`, key.Region, key.Tenant, key.Name, expiry)
		return err
	})
}

func databaseTime(test *testing.T, pool *pgxpool.Pool) time.Time {
	test.Helper()
	var now time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		test.Fatal(err)
	}
	return now.UTC()
}

// TestTwoPoolsAcquireOneOccurrence races independent pools against the same occurrence.
func TestTwoPoolsAcquireOneOccurrence(test *testing.T) {
	pool := storetest.New(test)
	key := platform.ScheduleKey{Region: "west", Tenant: "lisbon", Name: "refresh"}
	scheduledAt := databaseTime(test, pool).Truncate(time.Second).Add(-5 * time.Second)
	stores := []*postgres.ScheduleStore{
		postgres.NewScheduleStore(pool),
		postgres.NewScheduleStore(independentPool(test, pool.Config())),
	}
	start := make(chan struct{})
	results := make(chan platform.TickDecision, len(stores))
	errorsSeen := make(chan error, len(stores))
	var workers sync.WaitGroup
	for _, store := range stores {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			decision, err := store.Decide(test.Context(), key, scheduledAt, time.Second, time.Minute)
			results <- decision
			errorsSeen <- err
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	close(errorsSeen)
	wins := 0
	for err := range errorsSeen {
		if err != nil {
			test.Fatal(err)
		}
	}
	for decision := range results {
		if decision.Acquired {
			wins++
		}
	}
	totals, err := stores[0].Ticks(test.Context(), key.Region)
	if err != nil || len(totals) != 1 {
		test.Fatalf("tick totals = %v, %v", totals, err)
	}
	if wins != 1 || totals[0].Total != 1 {
		test.Fatalf("winners = %d, logical ticks = %d, want 1 each", wins, totals[0].Total)
	}
}

// TestExpiredOwnerCannotCommit proves a superseded lease rolls back business and outbox writes.
func TestExpiredOwnerCannotCommit(test *testing.T) {
	pool := storetest.New(test)
	store := postgres.NewScheduleStore(pool)
	key := platform.ScheduleKey{Region: "west", Tenant: "lisbon", Name: "fenced"}
	firstAt := databaseTime(test, pool).Truncate(time.Second).Add(-10 * time.Second)
	old, acquireErr := store.Decide(test.Context(), key, firstAt, 0, time.Minute)
	if acquireErr != nil || !old.Acquired {
		test.Fatalf("first owner = %+v, %v", old, acquireErr)
	}
	resume := make(chan struct{})
	var resumeOnce sync.Once
	unpause := func() { resumeOnce.Do(func() { close(resume) }) }
	ready := make(chan error, 1)
	transactionErrors := make(chan error, 1)
	go func() {
		transactionErrors <- postgres.New(pool).Transaction(test.Context(), platform.TxOptions{Tenant: key.Tenant}, func(transaction platform.Tx) error {
			if _, err := transaction.Put("fixture", "fenced", true, platform.Absent); err != nil {
				ready <- err
				return err
			}
			if err := transaction.Publish("schedule.test", platform.Message{ID: "stale", Body: []byte(`{}`), TraceID: "trace", Attempt: 1}); err != nil {
				ready <- err
				return err
			}
			ready <- nil
			<-resume
			return store.Check(test.Context(), transaction, old.Lease)
		})
	}()
	if err := <-ready; err != nil {
		unpause()
		test.Fatalf("old worker preparation: %v (transaction: %v)", err, <-transactionErrors)
	}
	if err := setLeaseExpiry(test.Context(), pool, key, firstAt.Add(time.Second).Add(-time.Microsecond)); err != nil {
		unpause()
		test.Fatalf("expire old lease: %v (transaction: %v)", err, <-transactionErrors)
	}
	newOwner, acquireErr := store.Decide(test.Context(), key, firstAt.Add(time.Second), 0, time.Minute)
	if acquireErr != nil || !newOwner.Acquired || newOwner.Lease.Token <= old.Lease.Token {
		unpause()
		test.Fatalf("takeover = %+v, previous token %d, err %v (transaction: %v)", newOwner, old.Lease.Token, acquireErr, <-transactionErrors)
	}
	unpause()
	transactionErr := <-transactionErrors
	if !errors.Is(transactionErr, platform.ErrLeaseLost) {
		test.Fatalf("old transaction error = %v, want lease lost", transactionErr)
	}
	if err := postgres.New(pool).Transaction(test.Context(), platform.TxOptions{Tenant: key.Tenant}, func(transaction platform.Tx) error {
		var business bool
		if _, err := transaction.Get("fixture", "fenced", &business); !errors.Is(err, platform.ErrNotFound) {
			return errors.Join(errors.New("stale business row committed"), err)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	if err := inTenant(test.Context(), pool, key.Tenant, func(tx pgx.Tx) error {
		var count int
		if err := tx.QueryRow(test.Context(), "SELECT count(*) FROM public.outbox_messages WHERE id = 'stale'").Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return errors.New("stale outbox row committed")
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	if err := store.Finish(test.Context(), old.Lease, "success"); err != nil {
		test.Fatal(err)
	}
	if err := inTenant(test.Context(), pool, key.Tenant, func(tx pgx.Tx) error {
		var outcome string
		err := tx.QueryRow(test.Context(), `SELECT last_outcome FROM public.schedule_state
			WHERE region = $1 AND tenant_scope = $2 AND job_name = $3`, key.Region, key.Tenant, key.Name).Scan(&outcome)
		if err != nil || outcome != "acquired" {
			return errors.Join(errors.New("late release changed current outcome"), err)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
}

func TestExpiredOwnerWithoutTakeoverCannotCommit(test *testing.T) {
	pool := storetest.New(test)
	ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	store := postgres.NewScheduleStore(pool)
	database := postgres.New(pool)
	key := platform.ScheduleKey{Region: "west", Tenant: "lisbon", Name: "expiry"}
	var scheduledAt time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&scheduledAt); err != nil {
		test.Fatal(err)
	}
	decision, acquireErr := store.Decide(ctx, key, scheduledAt, 0, 500*time.Millisecond)
	if acquireErr != nil || !decision.Acquired {
		test.Fatalf("acquire lease = %+v, %v", decision, acquireErr)
	}

	transactionErr := database.Transaction(ctx, platform.TxOptions{Tenant: key.Tenant}, func(transaction platform.Tx) error {
		if _, err := transaction.Put("fixture", "expired", true, platform.Absent); err != nil {
			return err
		}
		if err := transaction.Publish("schedule.test", platform.Message{ID: "expired", Body: []byte(`{}`), TraceID: "trace", Attempt: 1}); err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, "SELECT pg_sleep_until($1::timestamptz)", decision.Lease.Until); err != nil {
			return err
		}
		return store.Check(ctx, transaction, decision.Lease)
	})
	if !errors.Is(transactionErr, platform.ErrLeaseLost) {
		test.Errorf("expired owner's transaction error = %v, want %v", transactionErr, platform.ErrLeaseLost)
	}

	err := inTenant(ctx, pool, key.Tenant, func(tx pgx.Tx) error {
		var business, outbox bool
		if err := tx.QueryRow(ctx, `SELECT
			EXISTS (SELECT FROM public.documents WHERE name = 'fixture' AND key = 'expired'),
			EXISTS (SELECT FROM public.outbox_messages WHERE id = 'expired')`).Scan(&business, &outbox); err != nil {
			return err
		}
		if business || outbox {
			test.Errorf("rows committed by expired owner: business = %t, outbox = %t", business, outbox)
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
}

func TestLateReleaseWithSameGenerationIsIgnored(test *testing.T) {
	pool := storetest.New(test)
	store := postgres.NewScheduleStore(pool)
	key := platform.ScheduleKey{Region: "west", Tenant: "lisbon", Name: "late-release"}
	owner, err := store.Decide(test.Context(), key, databaseTime(test, pool), 0, time.Millisecond)
	if err != nil || !owner.Acquired {
		test.Fatalf("lease = %+v, %v", owner, err)
	}
	if _, err := pool.Exec(test.Context(), "SELECT pg_sleep_until($1::timestamptz)", owner.Lease.Until); err != nil {
		test.Fatal(err)
	}
	if err := store.Finish(test.Context(), owner.Lease, "success"); err != nil {
		test.Fatal(err)
	}
	if err := inTenant(test.Context(), pool, key.Tenant, func(tx pgx.Tx) error {
		var token int64
		var outcome string
		if err := tx.QueryRow(test.Context(), `SELECT owner_token, last_outcome FROM public.schedule_state
			WHERE region = $1 AND tenant_scope = $2 AND job_name = $3`, key.Region, key.Tenant, key.Name).Scan(&token, &outcome); err != nil {
			return err
		}
		if token != owner.Lease.Token || outcome != "acquired" {
			return fmt.Errorf("late release changed token/outcome to %d/%q", token, outcome)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
}

func TestRegionalScheduleScopeIsReserved(test *testing.T) {
	pool := storetest.New(test)
	_, err := storetest.Admin(test, pool).Exec(test.Context(), `INSERT INTO public.tenants (id, region, name)
		VALUES ('__service_contracts_regional_schedule__', 'west', 'reserved')`)
	expectSQLState(test, err, "23514")
}

func TestRegionalScheduleFence(test *testing.T) {
	pool := storetest.New(test)
	schedules := postgres.NewScheduleStore(pool)
	key := platform.ScheduleKey{Region: "west", Name: "regional-summary"}
	at := databaseTime(test, pool).Truncate(time.Second).Add(-2 * time.Second)
	owner, err := schedules.Decide(test.Context(), key, at, 0, time.Minute)
	if err != nil || !owner.Acquired {
		test.Fatalf("regional lease = %+v, %v", owner, err)
	}
	busy, err := schedules.Decide(test.Context(), key, at.Add(time.Second), 0, time.Minute)
	if err != nil || busy.Outcome != "busy" {
		test.Fatalf("contending occurrence = %+v, %v", busy, err)
	}
	err = postgres.New(pool).Transaction(test.Context(), platform.TxOptions{Tenant: platform.RegionalTenant}, func(tx platform.Tx) error {
		return schedules.Check(test.Context(), tx, owner.Lease)
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := schedules.Finish(test.Context(), owner.Lease, "success"); err != nil {
		test.Fatal(err)
	}
	var outcome string
	if err := storetest.Admin(test, pool).QueryRow(test.Context(), `SELECT last_outcome FROM public.schedule_state
		WHERE region = $1 AND tenant_scope = '' AND job_name = $2`, key.Region, key.Name).Scan(&outcome); err != nil || outcome != "success" {
		test.Fatalf("regional outcome = %q, %v", outcome, err)
	}
}

// TestTickMetricCountsEmptyWorkOnce covers duplicate, busy, failure, crash and restart accounting.
func TestTickMetricCountsEmptyWorkOnce(test *testing.T) {
	pool := storetest.New(test)
	store := postgres.NewScheduleStore(pool)
	key := platform.ScheduleKey{Region: "west", Tenant: "lisbon", Name: "metric"}
	at := databaseTime(test, pool).Truncate(time.Second).Add(-20 * time.Second)
	first, acquireErr := store.Decide(test.Context(), key, at, 0, time.Minute)
	if acquireErr != nil || !first.Acquired {
		test.Fatalf("empty-work acquisition = %+v, %v", first, acquireErr)
	}
	if err := store.Finish(test.Context(), first.Lease, "empty"); err != nil {
		test.Fatal(err)
	}
	for range 2 {
		duplicate, err := store.Decide(test.Context(), key, at, 0, time.Minute)
		if err != nil || duplicate.Acquired || duplicate.Outcome != "duplicate" {
			test.Fatalf("contender decision = %+v, %v", duplicate, err)
		}
	}
	busy, busyErr := store.Decide(test.Context(), key, at.Add(time.Second), 0, time.Minute)
	if busyErr != nil || busy.Acquired || busy.Outcome != "busy" {
		test.Fatalf("busy decision = %+v, %v", busy, busyErr)
	}
	if err := setLeaseExpiry(test.Context(), pool, key, at.Add(2*time.Second).Add(-time.Microsecond)); err != nil {
		test.Fatal(err)
	}
	failure, failureErr := store.Decide(test.Context(), key, at.Add(2*time.Second), 0, time.Minute)
	if failureErr != nil || !failure.Acquired {
		test.Fatalf("failure acquisition = %+v, %v", failure, failureErr)
	}
	if err := store.Finish(test.Context(), failure.Lease, "failed"); err != nil {
		test.Fatal(err)
	}
	if err := setLeaseExpiry(test.Context(), pool, key, at.Add(3*time.Second).Add(-time.Microsecond)); err != nil {
		test.Fatal(err)
	}
	if crashed, err := store.Decide(test.Context(), key, at.Add(3*time.Second), 0, time.Minute); err != nil || !crashed.Acquired {
		test.Fatalf("crash-window acquisition = %+v, %v", crashed, err)
	}
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	test.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(test.Context())) })
	registration, metricErr := store.RegisterTickMetric(provider.Meter("schedule-test"), key.Region)
	if metricErr != nil {
		test.Fatal(metricErr)
	}
	test.Cleanup(func() { _ = registration.Unregister() })
	var data metricdata.ResourceMetrics
	if err := reader.Collect(test.Context(), &data); err != nil {
		test.Fatal(err)
	}
	var total int64
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "schedule_ticks_total" {
				continue
			}
			for _, point := range instrument.Data.(metricdata.Sum[int64]).DataPoints {
				job, hasJob := point.Attributes.Value("job")
				region, hasRegion := point.Attributes.Value("region")
				if hasJob && hasRegion && job.AsString() == key.Name && region.AsString() == key.Region {
					total = point.Value
				}
			}
		}
	}
	if total != 4 {
		test.Fatalf("durable logical tick metric = %d, want 4 after restart", total)
	}
}
