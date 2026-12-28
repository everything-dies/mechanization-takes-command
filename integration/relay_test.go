package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

const relayCrashDB = "SC_RELAY_CRASH_DATABASE"
const relayCrashFailure = "SC_RELAY_CRASH_FAILURE"
const relaySinkName = "tariff-changes"

type relaySink func(context.Context, platform.Outbound, platform.Delivery) error

func (sink relaySink) Send(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
	return sink(ctx, event, delivery)
}

func (sink relaySink) Lookup(name string) (platform.Sink, bool) { return sink, name == relaySinkName }

type relayAcceptance struct {
	Key, Event, Delivery, Tenant, Sink, Body, Trace string
	Attempt                                         int
}

func acceptance(ctx context.Context, event platform.Outbound, delivery platform.Delivery) relayAcceptance {
	return relayAcceptance{
		Key: event.DeliveryKey(delivery), Event: event.ID, Delivery: delivery.ID, Tenant: event.Tenant,
		Sink: delivery.Sink, Body: string(event.Body), Trace: platform.TraceID(ctx), Attempt: delivery.Attempt,
	}
}

func TestRelayCrashAfterOutsideAcceptance(test *testing.T) {
	if database := os.Getenv(relayCrashDB); database != "" {
		runRelayCrashWorker(test, database)
		return
	}
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test)
	stageRelay(test, ctx, pool, 3)
	var first relayAcceptance
	crashRelayWorker(test, ctx, pool, false, func(receipt relayAcceptance) {
		first = receipt
		requireRelayState(test, ctx, pool, relayState{"pending", "", "running", 1, 3, 0}, false)
	})
	requireRelayState(test, ctx, pool, relayState{"pending", "", "running", 1, 3, 0}, false)
	result, err := pool.Exec(ctx, "UPDATE public.river_job SET attempted_at = now() - interval '2 hours' WHERE queue = $1 AND state = 'running'", relaySinkName)
	if err != nil || result.RowsAffected() != 1 {
		test.Fatalf("age crashed relay: %v", err)
	}

	repeated := make(chan relayAcceptance, 1)
	startRelay(test, ctx, pool, postgres.New(pool), 2, river.Config{TestOnly: true}, func(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
		select {
		case repeated <- acceptance(ctx, event, delivery):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 2, 3, 1}, true)
	select {
	case second := <-repeated:
		if second.Attempt != 2 {
			test.Fatalf("recovered send ran on attempt %d", second.Attempt)
		}
		second.Attempt = 1
		want := relayAcceptance{"day-rate-event:" + relaySinkName, "day-rate-event", "day-rate-delivery", "lisbon", relaySinkName, fanoutBody, fanoutTrace, 1}
		if first != want || second != first {
			test.Fatalf("received identities and event data %+v and %+v, want %+v", first, second, want)
		}
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
}

func TestRelayDeliveryOutcomes(test *testing.T) {
	for _, scenario := range []struct {
		name       string
		budget     int
		firstError error
		want       relayState
		retry      bool
	}{
		{"transient", 3, platform.ErrUnavailable, relayState{"sent", "", "completed", 2, 3, 1}, true},
		{"refused", 3, platform.ErrRejected, relayState{"failed", "refused", "cancelled", 1, 3, 0}, false},
		{"exhausted", 1, platform.ErrTimeout, relayState{"failed", "exhausted", "discarded", 1, 1, 0}, false},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
			defer cancel()
			pool := storetest.New(test)
			job := stageRelay(test, ctx, pool, scenario.budget)
			startRelay(test, ctx, pool, postgres.New(pool), 2, river.Config{TestOnly: true}, func(_ context.Context, _ platform.Outbound, delivery platform.Delivery) error {
				if delivery.Attempt == 1 {
					return fmt.Errorf("%w: private sink reply", scenario.firstError)
				}
				if delivery.Attempt == 2 && scenario.retry {
					return nil
				}
				test.Errorf("unexpected outside send on attempt %d", delivery.Attempt)
				return platform.ErrRejected
			})
			requireRelayState(test, ctx, pool, scenario.want, true)
			if scenario.retry {
				retryRelay(test, ctx, pool, job)
				requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 3, 3, 1}, true)
			}
			var leaked bool
			if err := pool.QueryRow(ctx, "SELECT errors::text LIKE '%private sink reply%' FROM public.river_job WHERE id = $1", job).Scan(&leaked); err != nil || leaked {
				test.Fatalf("redact sink reply from River history: leaked=%v, error=%v", leaked, err)
			}
		})
	}
}

func TestRelayChangedJobCannotCommitOldAttempt(test *testing.T) {
	for _, scenario := range []struct {
		name       string
		afterBegin bool
		failure    error
	}{
		{name: "accepted_after_snapshot", afterBegin: true},
		{name: "refused_before_snapshot", failure: platform.ErrRejected},
		{name: "refused_after_snapshot", afterBegin: true, failure: platform.ErrRejected},
		{name: "exhausted_after_snapshot", afterBegin: true, failure: platform.ErrUnavailable},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
			defer cancel()
			pool := storetest.New(test)
			job := stageRelay(test, ctx, pool, 1)
			changeAttempt := func(ctx context.Context) error {
				result, err := pool.Exec(ctx, "UPDATE public.river_job SET attempt = 2, max_attempts = 2 WHERE id = $1 AND state = 'running' AND attempt = 1", job)
				if err != nil || result.RowsAffected() != 1 {
					test.Errorf("supersede running relay attempt: rows=%d, error=%v", result.RowsAffected(), err)
					return platform.ErrUnavailable
				}
				return nil
			}
			database := postgres.New(pool)
			var store platform.Store = database
			var writes atomic.Int32
			if scenario.afterBegin {
				store = relayWriteHook{Store: database, write: func(ctx context.Context, finish func() error) error {
					if writes.Add(1) > 1 {
						err := finish()
						if !errors.Is(err, platform.ErrConflict) {
							test.Errorf("complete relay against superseded job: got %v, want conflict", err)
						}
						return err
					}
					if err := changeAttempt(ctx); err != nil {
						return err
					}
					err := finish()
					if !errors.Is(err, platform.ErrRetryTransaction) {
						test.Errorf("complete relay against changed snapshot: got %v, want transaction retry", err)
					}
					return err
				}}
			}
			startRelay(test, ctx, pool, store, 2, river.Config{TestOnly: true, LeaderElectionDisabled: true},
				func(ctx context.Context, _ platform.Outbound, delivery platform.Delivery) error {
					if delivery.Attempt != 1 {
						test.Errorf("unexpected outside send on attempt %d", delivery.Attempt)
						return platform.ErrRejected
					}
					if scenario.afterBegin {
						return scenario.failure
					}
					if err := changeAttempt(ctx); err != nil {
						return err
					}
					return platform.ErrRejected
				})
			requireRelayState(test, ctx, pool, relayState{"pending", "", "discarded", 2, 2, 0}, true)
			if scenario.afterBegin && writes.Load() != 2 {
				test.Errorf("relay persistence attempts = %d, want the changed snapshot and one fresh attempt", writes.Load())
			}
		})
	}
}

func TestRelayRescuedJobRejectsOldFailure(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 30*time.Second)
	defer cancel()
	pool := storetest.New(test)
	store := postgres.New(pool)
	stageRelayDelivery(test, ctx, pool, 2)
	client, clientError := river.NewClient(riverpgxv5.New(pool), &river.Config{Schema: "public"})
	if clientError != nil {
		test.Fatal(clientError)
	}
	jobs, listError := client.JobList(ctx, river.NewJobListParams().Queues(relaySinkName))
	if listError != nil {
		test.Fatal(listError)
	}
	if len(jobs.Jobs) != 1 {
		test.Fatalf("staged jobs = %d, want 1", len(jobs.Jobs))
	}
	jobID := jobs.Jobs[0].ID

	oldTimedOut := make(chan error, 1)
	returnFailure := make(chan struct{})
	oldResult := make(chan error, 1)
	finishOld := make(chan struct{})
	config := river.Config{TestOnly: true, LeaderElectionDisabled: true, JobTimeout: 2 * time.Second}
	oldStore := relayWriteHook{Store: store, write: func(_ context.Context, finish func() error) error {
		err := finish()
		oldResult <- err
		// River finalizes by job ID. Hold it until the replacement commits.
		select {
		case <-finishOld:
		case <-ctx.Done():
		}
		return err
	}}
	stopOld := startRelay(test, ctx, pool, oldStore, 1, config, func(jobCtx context.Context, _ platform.Outbound, delivery platform.Delivery) error {
		if delivery.Attempt != 1 {
			test.Errorf("first client received attempt %d", delivery.Attempt)
			return platform.ErrRejected
		}
		<-jobCtx.Done()
		oldTimedOut <- jobCtx.Err()
		select {
		case <-returnFailure:
			return platform.ErrRejected
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err := waitRelayEvent(test, ctx, oldTimedOut); !errors.Is(err, context.DeadlineExceeded) {
		test.Fatalf("first worker context = %v, want job timeout", err)
	}

	// A new leader looks for stuck jobs at once, and then every 30 seconds.
	ageInterruptedJob(test, ctx, pool, relaySinkName)
	replacement := make(chan relayAcceptance, 1)
	acceptDelivery := make(chan struct{})
	stopNew := startRelay(test, ctx, pool, store, 1, river.Config{
		TestOnly: true, JobTimeout: 2 * time.Second, RescueStuckJobsAfter: 3 * time.Second,
	}, func(jobCtx context.Context, event platform.Outbound, delivery platform.Delivery) error {
		replacement <- acceptance(jobCtx, event, delivery)
		select {
		case <-acceptDelivery:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if receipt := waitRelayEvent(test, ctx, replacement); receipt.Delivery != "day-rate-delivery" || receipt.Attempt != 2 {
		test.Fatalf("replacement received %+v, want the same delivery on attempt 2", receipt)
	}
	row, jobError := client.JobGet(ctx, jobID)
	if jobError != nil || row.State != "running" || row.Attempt != 2 {
		test.Fatalf("rescued job = %+v, error %v, want original job running on attempt 2", row, jobError)
	}
	close(returnFailure)
	if err := waitRelayEvent(test, ctx, oldResult); !errors.Is(err, platform.ErrConflict) {
		test.Fatalf("stale worker result = %v, want a fenced failure", err)
	}
	requireDeliveryStatus(test, ctx, store, "pending", "", 2)

	close(acceptDelivery)
	if err := stopNew(ctx); err != nil {
		test.Fatal(err)
	}
	sent := requireDeliveryStatus(test, ctx, store, "sent", "", 2)
	close(finishOld)
	if err := stopOld(ctx); err != nil {
		test.Fatal(err)
	}
	final := requireDeliveryStatus(test, ctx, store, "sent", "", 2)
	if !final.UpdatedAt.Equal(sent.UpdatedAt) {
		test.Fatalf("final delivery timestamp = %v, want %v", final.UpdatedAt, sent.UpdatedAt)
	}
	row, jobError = client.JobGet(ctx, jobID)
	if jobError != nil || row.State != "completed" || row.Attempt != 2 {
		test.Fatalf("final job = %+v, error %v, want completion on attempt 2", row, jobError)
	}
}

func waitRelayEvent[T any](test *testing.T, ctx context.Context, event <-chan T) T {
	test.Helper()
	select {
	case value := <-event:
		return value
	case <-ctx.Done():
		test.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

type relayWriteHook struct {
	*postgres.Store
	write func(context.Context, func() error) error
}

func (store relayWriteHook) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		// The store establishes the snapshot while setting the tenant scope.
		if !options.ReadOnly {
			return store.write(ctx, func() error { return work(tx) })
		}
		return work(tx)
	})
}

func TestBrokerDeliveryFailureRemainsVisible(test *testing.T) {
	test.Run("exhausted", func(test *testing.T) {
		ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
		defer cancel()
		pool := storetest.New(test)
		store := postgres.New(pool)
		job := stageRelay(test, ctx, pool, 3)
		pending := requireDeliveryStatus(test, ctx, store, "pending", "", 0)
		// Hold delayed retries for the explicit retry below.
		config := river.Config{TestOnly: true, LeaderElectionDisabled: true}
		startRelay(test, ctx, pool, store, 2, config,
			func(context.Context, platform.Outbound, platform.Delivery) error {
				return fmt.Errorf("%w: private broker detail", platform.ErrUnavailable)
			})
		requireRelayState(test, ctx, pool, relayState{"pending", "", "retryable", 2, 3, 0}, true)
		requireDeliveryStatus(test, ctx, store, "pending", "", 2)
		retryRelay(test, ctx, pool, job)
		requireRelayState(test, ctx, pool, relayState{"failed", "exhausted", "discarded", 3, 3, 0}, true)
		failed := requireDeliveryStatus(test, ctx, store, "failed", "exhausted", 3)
		if !failed.UpdatedAt.After(pending.UpdatedAt) {
			test.Fatalf("failure timestamp %v did not advance from %v", failed.UpdatedAt, pending.UpdatedAt)
		}
		for _, tenant := range []string{"porto", platform.EveryTenant} {
			if _, lookupError := store.Status(ctx, tenant, "day-rate-delivery"); !errors.Is(lookupError, platform.ErrNotFound) {
				test.Fatalf("status error for city scope %q = %v, want not found", tenant, lookupError)
			}
		}
	})
	test.Run("interrupted", func(test *testing.T) {
		ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
		defer cancel()
		pool := storetest.New(test)
		store := postgres.New(pool)
		job := stageRelay(test, ctx, pool, 1)
		pending := requireDeliveryStatus(test, ctx, store, "pending", "", 0)
		crashRelayWorker(test, ctx, pool, true, func(receipt relayAcceptance) {
			if receipt.Attempt != 1 {
				test.Fatalf("worker stopped on attempt %d, want 1", receipt.Attempt)
			}
			requireRelayState(test, ctx, pool, relayState{"pending", "", "running", 1, 1, 0}, false)
		})
		// Make the crashed attempt eligible for River's normal rescue pass.
		result, err := pool.Exec(ctx, "UPDATE public.river_job SET attempted_at = now() - interval '2 hours' WHERE id = $1 AND state = 'running'", job)
		if err != nil || result.RowsAffected() != 1 {
			test.Fatalf("age crashed relay: %v", err)
		}
		startRelay(test, ctx, pool, store, 2, river.Config{TestOnly: true}, func(context.Context, platform.Outbound, platform.Delivery) error {
			test.Error("River retried a crashed final attempt")
			return platform.ErrRejected
		})
		requireRelayState(test, ctx, pool, relayState{"pending", "", "discarded", 1, 1, 0}, true)
		failed := requireDeliveryStatus(test, ctx, store, "failed", "discarded", 1)
		if !failed.UpdatedAt.Equal(pending.UpdatedAt) {
			test.Fatalf("reconciled timestamp = %v, want last recorded delivery change %v", failed.UpdatedAt, pending.UpdatedAt)
		}
	})
	test.Run("accepted", func(test *testing.T) {
		ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
		defer cancel()
		pool := storetest.New(test)
		store := postgres.New(pool)
		job := stageRelay(test, ctx, pool, 1)
		pending := requireDeliveryStatus(test, ctx, store, "pending", "", 0)
		startRelay(test, ctx, pool, store, 2, river.Config{TestOnly: true}, func(context.Context, platform.Outbound, platform.Delivery) error { return nil })
		requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 1, 1, 1}, true)
		sent := requireDeliveryStatus(test, ctx, store, "sent", "", 1)
		if !sent.UpdatedAt.After(pending.UpdatedAt) {
			test.Fatalf("send timestamp %v did not advance from %v", sent.UpdatedAt, pending.UpdatedAt)
		}
		client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{Schema: "public"})
		if err != nil {
			test.Fatal(err)
		}
		if _, deleteError := client.JobDelete(ctx, job); deleteError != nil {
			test.Fatal(deleteError)
		}
		retained := requireDeliveryStatus(test, ctx, store, "sent", "", 1)
		if !retained.UpdatedAt.Equal(sent.UpdatedAt) {
			test.Fatalf("retained send timestamp = %v, want %v", retained.UpdatedAt, sent.UpdatedAt)
		}
	})
}

func requireDeliveryStatus(test *testing.T, ctx context.Context, deliveries platform.Deliveries, state, code string, attempts int) platform.DeliveryState {
	test.Helper()
	status, err := deliveries.Status(ctx, "lisbon", "day-rate-delivery")
	if err != nil || status.DeliveryID != "day-rate-delivery" || status.State != state ||
		status.ErrorCode != code || status.Attempts != attempts || status.UpdatedAt.IsZero() {
		test.Fatalf("delivery status = %+v, error %v, want %s/%q after %d attempts with a timestamp", status, err, state, code, attempts)
	}
	return status
}

func retryRelay(test *testing.T, ctx context.Context, pool *pgxpool.Pool, job int64) {
	test.Helper()
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{Schema: "public"})
	if err != nil {
		test.Fatal(err)
	}
	if _, err := client.JobRetry(ctx, job); err != nil {
		test.Fatal(err)
	}
}

func stageRelay(test *testing.T, ctx context.Context, pool *pgxpool.Pool, attempts int) int64 {
	test.Helper()
	stageRelayDelivery(test, ctx, pool, attempts)
	var job int64
	if err := pool.QueryRow(ctx, "SELECT id FROM public.river_job WHERE queue = $1 AND args = '{\"deliveryId\":\"day-rate-delivery\"}'", relaySinkName).Scan(&job); err != nil {
		test.Fatal(err)
	}
	return job
}

func stageRelayDelivery(test *testing.T, ctx context.Context, pool *pgxpool.Pool, attempts int) {
	test.Helper()
	err := postgres.New(pool).Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		if err := tx.Publish(fanoutTopic, platform.Message{
			ID: "day-rate-event", Topic: fanoutTopic, Tenant: "lisbon", Region: "eu-central", TraceID: fanoutTrace, Body: []byte(fanoutBody),
		}); err != nil {
			return err
		}
		return tx.(platform.OutboxTx).InsertDelivery(ctx, platform.Delivery{ID: "day-rate-delivery", MessageID: "day-rate-event", Sink: relaySinkName}, attempts)
	})
	if err != nil {
		test.Fatal(err)
	}
}

type relayState struct {
	delivery, code, job  string
	attempt, limit, sent int
}

func requireRelayState(test testing.TB, ctx context.Context, pool *pgxpool.Pool, want relayState, wait bool) {
	test.Helper()
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	var last relayState
	for {
		var got relayState
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
				return err
			}
			err := tx.QueryRow(ctx, `
				SELECT delivery.state, delivery.error_code, job.state::text, job.attempt, job.max_attempts,
				       (SELECT count(*) FROM public.outbox_deliveries WHERE state = 'sent')
				FROM public.outbox_deliveries AS delivery JOIN public.river_job AS job ON job.id = delivery.job_id
				WHERE delivery.id = 'day-rate-delivery'`).Scan(&got.delivery, &got.code, &got.job, &got.attempt, &got.limit, &got.sent)
			if err == nil {
				last = got
			}
			return err
		})
		if err != nil {
			if ctx.Err() != nil {
				test.Fatalf("relay = %+v, want %+v: %v", last, want, ctx.Err())
			}
			test.Fatal(err)
		}
		if got == want {
			return
		}
		if !wait {
			test.Fatalf("relay = %+v, want %+v", got, want)
		}
		select {
		case <-ctx.Done(): // the next read fails and reports the last state
		case <-ticks.C:
		}
	}
}

type relayFailure struct{ testing.TB }

func (failure relayFailure) Fatalf(format string, args ...any) {
	panic(fmt.Sprintf(format, args...))
}

func TestRequireRelayStateReportsLastStateOnDeadline(test *testing.T) {
	pool := storetest.New(test)
	stageRelay(test, test.Context(), pool, 3)
	last := relayState{"pending", "", "available", 0, 3, 0}
	requireRelayState(test, test.Context(), pool, last, false)
	want := relayState{"sent", "", "completed", 1, 3, 1}
	ctx, cancel := context.WithTimeout(test.Context(), 250*time.Millisecond)
	defer cancel()
	defer func() {
		got := recover()
		expected := fmt.Sprintf("relay = %+v, want %+v: %v", last, want, context.DeadlineExceeded)
		if got != expected {
			test.Errorf("failure = %q, want %q", got, expected)
		}
	}()
	requireRelayState(relayFailure{test}, ctx, pool, want, true)
}

func startRelay(test *testing.T, ctx context.Context, pool *pgxpool.Pool, store platform.Store, workers int, config river.Config, sink relaySink) func(context.Context) error {
	test.Helper()
	instance, err := factory.Build(platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central", Intervals: map[string]time.Duration{
			"retainSent": 24 * time.Hour, "alertAfter": time.Hour, "alertEvery": time.Hour,
		}}, Store: store, Jobs: postgres.NewWorkerJobs(pool, config), Sinks: sink, Logger: &fake.Logger{},
	}, func(_ *factory.Runtime, service *factory.Service) error {
		service.OutboxWorkers[relaySinkName] = workers
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := instance.Start(ctx); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := instance.Stop(stop); err != nil {
			test.Error(err)
		}
	})
	return instance.Stop
}

func crashRelayWorker(test *testing.T, ctx context.Context, pool *pgxpool.Pool, failure bool, verify func(relayAcceptance)) {
	test.Helper()
	binary, err := os.Executable()
	if err != nil {
		test.Fatal(err)
	}
	receipts, output, err := os.Pipe()
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = receipts.Close() }()
	defer func() { _ = output.Close() }()
	stderr, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = stderr.Close() }()
	process, err := os.StartProcess(binary, []string{binary, "-test.run=^TestRelayCrashAfterOutsideAcceptance$"}, &os.ProcAttr{
		Env:   append(os.Environ(), relayCrashDB+"="+pool.Config().ConnConfig.Database, relayCrashFailure+"="+strconv.FormatBool(failure)),
		Files: []*os.File{os.Stdin, output, stderr},
	})
	if err != nil {
		test.Fatal(err)
	}
	_ = output.Close()
	stop := context.AfterFunc(ctx, func() { _ = process.Kill() })
	defer stop()
	defer func() {
		_ = process.Kill()
		_, _ = process.Wait()
	}()
	lines := bufio.NewReader(receipts)
	line, err := lines.ReadString('\n')
	var receipt relayAcceptance
	if err != nil || json.Unmarshal([]byte(line), &receipt) != nil {
		test.Fatalf("read worker acceptance: %v", err)
	}
	line, err = lines.ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "crash boundary reached" {
		test.Fatalf("worker did not reach the uncommitted outcome: %v", err)
	}
	verify(receipt)
	if err := process.Kill(); err != nil {
		test.Fatal(err)
	}
	if state, err := process.Wait(); err != nil || state.Success() {
		test.Fatalf("relay worker did not crash: %v", err)
	}
}

type relayCrashStore struct {
	platform.Store
	platform.OutboxUpkeepStore
	job     platform.JobRef
	failure bool
}

func (store relayCrashStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		if err := work(tx); err != nil {
			return err
		}
		if !options.ReadOnly {
			_, _, deliveryState, err := tx.(platform.RelayTx).LoadDelivery(ctx, store.job, "day-rate-delivery")
			if err != nil {
				return err
			}
			var jobs postgres.Jobs
			jobState, err := jobs.State(ctx, tx, store.job)
			if err != nil {
				return err
			}
			wantDelivery, wantJob := "sent", "completed"
			if store.failure {
				wantDelivery, wantJob = "failed", "running"
			}
			if deliveryState != wantDelivery || jobState.State != wantJob {
				return fmt.Errorf("uncommitted delivery is %s and job is %s", deliveryState, jobState.State)
			}
			// The parent kills the subprocess while this transaction is still open.
			reachCrashBoundary(context.WithoutCancel(ctx))
			return ctx.Err()
		}
		return nil
	})
}

func runRelayCrashWorker(test *testing.T, database string) {
	config, err := pgxpool.ParseConfig(os.Getenv("STORETEST_DATABASE_URL"))
	if err != nil {
		test.Fatal("invalid fixture connection configuration")
	}
	config.ConnConfig.Database = database
	config.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
		_, roleError := connection.Exec(ctx, "SET ROLE service_contracts_app")
		return roleError
	}
	pool, err := pgxpool.NewWithConfig(test.Context(), config)
	if err != nil {
		test.Fatal("cannot create relay worker pool")
	}
	test.Cleanup(pool.Close)
	job := platform.JobRef{Queue: relaySinkName}
	if err := pool.QueryRow(test.Context(), "SELECT id FROM public.river_job WHERE queue = $1", job.Queue).Scan(&job.ID); err != nil {
		test.Fatal("cannot read the crash fixture job")
	}
	failure := os.Getenv(relayCrashFailure) == "true"
	store := postgres.New(pool)
	startRelay(test, test.Context(), pool, relayCrashStore{Store: store, OutboxUpkeepStore: store, job: job, failure: failure},
		2, river.Config{TestOnly: true, LeaderElectionDisabled: true}, func(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
			if encodeError := json.NewEncoder(os.Stdout).Encode(acceptance(ctx, event, delivery)); encodeError != nil {
				return encodeError
			}
			if failure {
				return fmt.Errorf("%w: private broker detail", platform.ErrUnavailable)
			}
			return nil
		})
	<-test.Context().Done()
}
