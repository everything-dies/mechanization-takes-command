package integration

import (
	"context"
	"maps"
	"slices"
	"strings"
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
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func upkeepIntervals() map[string]time.Duration {
	return map[string]time.Duration{"retainSent": 24 * time.Hour, "alertAfter": time.Hour, "alertEvery": 30 * time.Minute}
}

func buildUpkeep(deps platform.Dependencies) (factory.Service, error) {
	deps.Sinks = relaySink(func(context.Context, platform.Outbound, platform.Delivery) error {
		return platform.ErrRejected
	})
	return factory.Build(deps, func(_ *factory.Runtime, service *factory.Service) error {
		service.OutboxWorkers[relaySinkName] = 1
		return nil
	})
}

func TestOutboxUpkeepRequiresIntervals(test *testing.T) {
	for _, name := range slices.Sorted(maps.Keys(upkeepIntervals())) {
		test.Run(name, func(test *testing.T) {
			intervals := upkeepIntervals()
			delete(intervals, name)
			service, err := buildUpkeep(platform.Dependencies{
				Deployment: platform.Deployment{Region: "eu-central", Intervals: intervals},
				Store:      struct{ platform.Store }{},
				Jobs:       postgres.NewWorkerJobs(nil, river.Config{}),
			})
			if err != nil {
				test.Fatal(err)
			}
			if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), name) {
				test.Fatalf("start missing %s: %v", name, err)
			}
		})
	}
}

func TestOutboxUpkeep(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test)
	store := postgres.New(pool)
	clock := fake.NewClock()
	stageUpkeep(test, ctx, pool, store, clock.Now())

	logger := make(upkeepLogger, 32)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	service, err := buildUpkeep(platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central", Intervals: upkeepIntervals()},
		Store:      store, Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true}),
		Clock: clock, Logger: logger, Meter: provider.Meter("outbox-test"),
	})
	if err != nil {
		test.Fatal(err)
	}
	if startError := service.Start(ctx); startError != nil {
		test.Fatal(startError)
	}
	defer func() {
		stop, cancel := context.WithTimeout(test.Context(), 5*time.Second)
		defer cancel()
		if stopError := service.Stop(stop); stopError != nil {
			test.Error(stopError)
		}
	}()

	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{Schema: "public"})
	if err != nil {
		test.Fatal(err)
	}
	// The leader schedules the first run. The later jobs exercise the same worker at controlled clock times.
	params := river.NewJobListParams().Kinds(upkeepTestArgs{}.Kind())
	waitUpkeep(test, ctx, client, params)
	assertUpkeepAlerts(test, ctx, logger, reader, 2, "failed", "mixed-pending")
	assertUpkeepRecords(test, ctx, pool)

	for _, step := range []struct {
		advance time.Duration
		total   int64
		alerts  []string
	}{
		{time.Minute, 3, []string{"pending"}},
		{28 * time.Minute, 3, nil},
		{time.Minute, 5, []string{"failed", "mixed-pending"}},
		{time.Minute, 6, []string{"pending"}},
	} {
		clock.Advance(step.advance)
		job, err := client.Insert(ctx, upkeepTestArgs{}, &river.InsertOpts{Queue: upkeepTestArgs{}.Kind()})
		if err != nil {
			test.Fatal(err)
		}
		waitUpkeep(test, ctx, client, params.IDs(job.Job.ID))
		assertUpkeepAlerts(test, ctx, logger, reader, step.total, step.alerts...)
	}
	assertUpkeepRecords(test, ctx, pool)
}

func stageUpkeep(test *testing.T, ctx context.Context, pool *pgxpool.Pool, store *postgres.Store, now time.Time) {
	test.Helper()
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO public.outbox_messages (id, topic, region, trace_id, attempt, created_at)
			SELECT id, $3, region, $4, 0, $1::timestamptz - age
			FROM (VALUES ('mixed', 'eu-central', interval '2 days'), ('failed', 'eu-central', interval '2 days'),
			             ('replay', 'eu-central', interval '2 days'), ('pending', 'eu-central', interval '1 hour'),
			             ('fresh', 'eu-central', interval '1 hour'), ('event-only', 'eu-central', interval '2 days'),
			             ('other-region', 'west', interval '2 days')) AS events(id, region, age)
			UNION ALL
			SELECT 'expired-' || n, $3, 'eu-central', $4, 0, $2 FROM generate_series(1, 101) AS n`,
			now, now.Add(-48*time.Hour), fanoutTopic, fanoutTrace); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO public.outbox_deliveries (id, message_id, sink, job_id, state, error_code, created_at)
			SELECT id, id, 'zone-rebalance', 1,
			       CASE WHEN id = 'failed' THEN 'failed' WHEN id IN ('pending', 'other-region') THEN 'pending' ELSE 'sent' END,
			       CASE WHEN id = 'failed' THEN 'exhausted' ELSE '' END, created_at
			FROM public.outbox_messages WHERE id <> 'event-only'
			UNION ALL
			SELECT 'mixed-pending', id, 'tariff-changes', 1, 'pending', '', NULL FROM public.outbox_messages WHERE id = 'mixed'`)
		return err
	})
	if err != nil {
		test.Fatal(err)
	}
	// The replay gets a real job in a queue this service does not consume.
	if err := store.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		return tx.(platform.OutboxTx).InsertDelivery(ctx, platform.Delivery{
			ID: "replay-active", MessageID: "replay", Sink: "zone-rebalance", Replay: 1,
		}, 3)
	}); err != nil {
		test.Fatal(err)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE public.outbox_deliveries SET created_at = $1 WHERE id = 'replay-active'", now)
		return err
	}); err != nil {
		test.Fatal(err)
	}
}

func assertUpkeepRecords(test *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	test.Helper()
	var events, deliveries []string
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT
			(SELECT array_agg(id ORDER BY id) FROM public.outbox_messages),
			(SELECT array_agg(id || ':' || state ORDER BY id) FROM public.outbox_deliveries)`).Scan(&events, &deliveries)
	})
	if err != nil {
		test.Fatal(err)
	}
	if want := []string{"event-only", "failed", "fresh", "mixed", "other-region", "pending", "replay"}; !slices.Equal(events, want) {
		test.Errorf("remaining events = %v, want %v", events, want)
	}
	want := []string{"failed:failed", "fresh:sent", "mixed:sent", "mixed-pending:pending", "other-region:pending", "pending:pending", "replay:sent", "replay-active:pending"}
	if !slices.Equal(deliveries, want) {
		test.Errorf("remaining deliveries = %v, want %v", deliveries, want)
	}
}

type upkeepLogger chan fake.Line

func (logger upkeepLogger) Log(ctx context.Context, event string, fields map[string]any) {
	select {
	case logger <- fake.Line{TraceID: platform.TraceID(ctx), Event: event, Fields: fields}:
	case <-ctx.Done():
	}
}

func assertUpkeepAlerts(test *testing.T, ctx context.Context, logger upkeepLogger, reader *sdkmetric.ManualReader, total int64, want ...string) {
	test.Helper()
	ids := make([]string, 0, len(want))
	for len(logger) > 0 {
		line := <-logger
		id, _ := line.Fields["delivery"].(string)
		age, _ := line.Fields["age"].(time.Duration)
		state, code := "pending", ""
		if id == "failed" {
			state, code = "failed", "exhausted"
		}
		if line.Event != "outbox.stalled" || line.TraceID != fanoutTrace || line.Fields["tenant"] != "lisbon" ||
			line.Fields["state"] != state || line.Fields["errorCode"] != code || age <= time.Hour {
			test.Errorf("unexpected alert: %+v", line)
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, want) {
		test.Errorf("alerts = %v, want %v", ids, want)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		test.Fatal(err)
	}
	var count int64
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name == "outbox_stalled_deliveries_total" {
				for _, point := range instrument.Data.(metricdata.Sum[int64]).DataPoints {
					count += point.Value
				}
			}
		}
	}
	if count != total {
		test.Errorf("alert counter = %d, want %d", count, total)
	}
}

type upkeepTestArgs struct{}

func (upkeepTestArgs) Kind() string { return "outbox_upkeep" }

func waitUpkeep(test *testing.T, ctx context.Context, client *river.Client[pgx.Tx], params *river.JobListParams) {
	test.Helper()
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	for {
		result, err := client.JobList(ctx, params)
		if err != nil {
			test.Fatal(err)
		}
		for _, job := range result.Jobs {
			switch job.State {
			case "completed":
				return
			case "cancelled", "discarded", "retryable":
				test.Fatalf("upkeep job %s: %v", job.State, job.Errors)
			}
		}
		select {
		case <-ctx.Done():
			test.Fatal(ctx.Err())
		case <-ticks.C:
		}
	}
}
