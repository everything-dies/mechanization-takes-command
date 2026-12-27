package factory

import (
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestTypedStoreRowMetrics(test *testing.T) {
	deps := platform.Dependencies{Store: newPostgresStore(test), Clock: fake.NewClock(), Logger: &fake.Logger{}}
	reader := metricReader(test, &deps)
	runtime := New(deps)
	const feature = "refresh-tariff-summary"
	ctx := (featureScope{name: feature}).context(test.Context())
	tariffs := tables.Tariffs
	err := runtime.transaction(ctx, "lisbon", func(tx *traced) error {
		first := tables.Tariff{ID: "central", Name: "Central", Status: "active",
			UpdatedAt: pgtype.Timestamptz{Time: deps.Clock.Now(), Valid: true}}
		second := first
		second.ID, second.Name = "riverside", "Riverside"
		if _, err := tariffs.Put(ctx, tx, first, platform.Absent); err != nil {
			return err
		}
		filter := store.All[tables.Tariff]()
		if err := tariffs.Replace(ctx, tx, filter, []tables.Tariff{first, second}); err != nil {
			return err
		}
		if _, err := tariffs.Find(ctx, tx, filter); err != nil {
			return err
		}
		return tariffs.DeleteWhere(ctx, tx, filter)
	})
	if err != nil {
		test.Fatal(err)
	}
	instrument := collectMetrics(test, reader)["store_rows_total"]
	assertMetricCounts(test, instrument, map[attribute.Distinct]int64{
		metricSeries("feature", feature, "table", "tariffs", "operation", "written"):  3,
		metricSeries("feature", feature, "table", "tariffs", "operation", "replaced"): 2,
		metricSeries("feature", feature, "table", "tariffs", "operation", "read"):     2,
	})
}

func TestScheduleTickMetricServiceLifetime(test *testing.T) {
	pool := storetest.New(test)
	schedules := postgres.NewScheduleStore(pool)
	var at time.Time
	if err := pool.QueryRow(test.Context(), "SELECT clock_timestamp()").Scan(&at); err != nil {
		test.Fatal(err)
	}
	const region = "pt"
	const firstJob = "refresh-tariff-summary"
	const secondJob = "expire-price-pilots"
	for _, key := range []platform.ScheduleKey{
		{Region: region, Tenant: "lisbon", Name: firstJob},
		{Region: region, Tenant: "porto", Name: firstJob},
		{Region: region, Tenant: "lisbon", Name: secondJob},
		{Region: "es", Tenant: "madrid", Name: firstJob},
	} {
		decision, err := schedules.Decide(test.Context(), key, at, 0, time.Minute)
		if err != nil || !decision.Acquired {
			test.Fatalf("schedule decision %+v, %v", decision, err)
		}
		if err := schedules.Finish(test.Context(), decision.Lease, "empty"); err != nil {
			test.Fatal(err)
		}
	}
	deps := platform.Dependencies{
		Region: region, Store: postgres.New(pool), Schedules: schedules, Clock: fake.NewClock(), Logger: &fake.Logger{},
	}
	firstReader := metricReader(test, &deps)
	firstDeps := deps
	secondReader := metricReader(test, &deps)
	build := func(deps platform.Dependencies) Service {
		service, err := Build(deps)
		if err != nil {
			test.Fatal(err)
		}
		startTestService(test, service)
		return service
	}
	first := build(firstDeps)
	second := build(deps)
	const name = "schedule_ticks_total"
	check := func(reader *sdkmetric.ManualReader) {
		instrument := collectMetrics(test, reader)[name]
		want := make(map[attribute.Distinct]int64)
		for job, idle := range map[string]int64{firstJob: 2, secondJob: 1} {
			for outcome, count := range map[string]int64{"ran": 0, "idle": idle, "skipped": 0, "failed": 0} {
				want[metricSeries("feature", job, "job", job, "region", region, "outcome", outcome)] = count
			}
		}
		assertMetricCounts(test, instrument, want)
		for _, point := range instrument.(metricdata.Sum[int64]).DataPoints {
			assertMetricAttributes(test, name, point.Attributes)
		}
	}
	stop := func(service Service, reader *sdkmetric.ManualReader) {
		if err := service.Stop(test.Context()); err != nil {
			test.Fatal(err)
		}
		if instrument := collectMetrics(test, reader)[name]; instrument != nil {
			test.Fatalf("stopped service still exported %+v", instrument)
		}
	}
	check(firstReader)
	check(secondReader)
	stop(first, firstReader)
	check(secondReader)
	restarted := build(firstDeps)
	check(firstReader)
	stop(restarted, firstReader)
	stop(second, secondReader)
}
