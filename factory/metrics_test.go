package factory

import (
	"context"
	"errors"
	"maps"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/flags"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestRuntimeCount(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	runtime := New(platform.Dependencies{Meter: provider.Meter("test")})
	ctx := context.WithValue(context.Background(), featureScopeKey{}, featureScope{name: "tariff"})
	runtime.Count(ctx, "test_count")
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	points := data.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64]).DataPoints
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("points = %+v", points)
	}
	feature, ok := points[0].Attributes.Value("feature")
	if !ok || feature.AsString() != "tariff" {
		t.Fatalf("feature = %v, %v", feature, ok)
	}
}

func metricReader(test *testing.T, deps *platform.Dependencies) *sdkmetric.ManualReader {
	test.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	test.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	deps.Meter = provider.Meter("parking-test")
	return reader
}

func collectMetrics(test *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Aggregation {
	test.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(test.Context(), &data); err != nil {
		test.Fatal(err)
	}
	instruments := make(map[string]metricdata.Aggregation)
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if _, duplicate := instruments[instrument.Name]; duplicate {
				test.Fatalf("duplicate instrument %s", instrument.Name)
			}
			instruments[instrument.Name] = instrument.Data
		}
	}
	return instruments
}

func metricSeries(values ...string) attribute.Distinct {
	attributes := make([]attribute.KeyValue, 0, len(values)/2)
	if len(values)%2 != 0 {
		panic("metric attributes require pairs of keys and values")
	}
	for len(values) >= 2 {
		attributes = append(attributes, attribute.String(values[0], values[1]))
		values = values[2:]
	}
	set := attribute.NewSet(attributes...)
	return set.Equivalent()
}

func assertMetricCounts(test *testing.T, data metricdata.Aggregation, want map[attribute.Distinct]int64) {
	test.Helper()
	got := make(map[attribute.Distinct]int64)
	var points int
	switch data := data.(type) {
	case metricdata.Sum[int64]:
		points = len(data.DataPoints)
		for _, point := range data.DataPoints {
			got[point.Attributes.Equivalent()] = point.Value
		}
	case metricdata.Histogram[float64]:
		points = len(data.DataPoints)
		for _, point := range data.DataPoints {
			count := point.Count
			if count > math.MaxInt64 {
				test.Errorf("unexpected histogram count %d", count)
				continue
			}
			got[point.Attributes.Equivalent()] = int64(count)
			if point.Sum < 0 {
				test.Errorf("negative duration %+v", point)
			}
		}
	default:
		test.Fatalf("unexpected instrument data %T", data)
	}
	if points != len(want) || !maps.Equal(got, want) {
		test.Fatalf("points = %v, want %v", got, want)
	}
}

type metricTestStore struct {
	scheduleTestStore
	tx metricTestTx
}

func (database *metricTestStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(&database.tx)
}

type metricTestTx struct {
	platform.Tx
	handled map[string]bool
}

func (tx *metricTestTx) Lock(string, string) error { return nil }

func (tx *metricTestTx) Get(_ string, key string, _ any) (int64, error) {
	if tx.handled[key] {
		return 1, nil
	}
	return 0, platform.ErrNotFound
}

func (tx *metricTestTx) Put(table, key string, _ any, _ int64) (int64, error) {
	if table == handledTable {
		tx.handled[key] = true
	}
	return 1, nil
}

func TestRuntimeInstruments(test *testing.T) {
	database := &metricTestStore{tx: metricTestTx{handled: make(map[string]bool)}}
	deps := answerTestDependencies(database)
	deps.Queue = &fake.Queue{}
	reader := metricReader(test, &deps)
	const requestFeature = "list-facilities"
	const messageFeature = "sync-parking-facilities"
	const jobFeature = "refresh-tariff-summary"
	const outsideFeature = "estimate-tariff"
	const flagFeature = "preview-tariff"
	endpoint := answerTestEndpoint(requestFeature)
	loads := 0
	endpoint.Steps = func(context.Context, Env, struct{}, struct{}) (string, error) {
		loads++
		if loads == 1 {
			return "", platform.ErrUnavailable
		}
		return "Central", nil
	}
	var runtime *Runtime
	service, buildError := Build(deps, func(built *Runtime, service *Service) error {
		runtime = built
		if err := Serve(runtime, service, endpoint); err != nil {
			return err
		}
		return RegisterSchedule(runtime, service, ScheduleTask{
			Name: jobFeature, Trigger: "startup", Scope: "region", Task: "run", Deadline: time.Second,
			Run: func(context.Context, Env, Tick) error { return nil },
		})
	})
	if buildError != nil {
		test.Fatal(buildError)
	}
	startTestService(test, service)
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusOK, http.StatusOK} {
		reply := tenantRequest(test, service, http.MethodGet, "/"+requestFeature, "reader")
		if reply.Code != status {
			test.Fatalf("facility response %d, want %d", reply.Code, status)
		}
	}

	consumer := runtime.Handler(Consumer{name: messageFeature, Topic: "facility.changed", Attempts: 3,
		Handle: func(_ context.Context, tx platform.Tx, message platform.Message) error {
			if message.ID == "unavailable-facility" {
				return platform.ErrUnavailable
			}
			_, err := tx.Put("facility-sync", message.ID, true, platform.Absent)
			return err
		}})
	for _, delivery := range []struct {
		id      string
		attempt int
		err     error
	}{
		{"central-facility", 1, nil}, {"central-facility", 2, nil},
		{"unavailable-facility", 1, platform.ErrUnavailable}, {"unavailable-facility", 3, nil},
	} {
		if err := consumer(test.Context(), platform.Message{Tenant: "lisbon", ID: delivery.id, Attempt: delivery.attempt}); !errors.Is(err, delivery.err) {
			test.Fatalf("delivery %+v returned %v", delivery, err)
		}
	}

	outside := runtime.metricContext(test.Context(), featureScope{name: outsideFeature})
	policy := Policy{Dependency: "optimizer", Attempts: 2, Base: time.Millisecond, Max: 10 * time.Millisecond, Failures: 1, Cooldown: time.Minute}
	attempts := 0
	if _, err := RunService(outside, policy, NewBreaker(5, time.Minute), true, func(context.Context) (int, error) {
		attempts++
		if attempts == 1 {
			return 0, platform.ErrUnavailable
		}
		return 45, nil
	}); err != nil || attempts != 2 {
		test.Fatalf("rate estimate attempts = %d, error = %v", attempts, err)
	}
	breaker := NewBreaker(policy.Failures, policy.Cooldown)
	failure := func(context.Context) (int, error) { return 0, platform.ErrUnavailable }
	if _, err := RunService(outside, policy, breaker, false, failure); !errors.Is(err, platform.ErrUnavailable) {
		test.Fatal(err)
	}
	if _, err := RunService(outside, policy, breaker, false, failure); !errors.Is(err, ErrBreakerOpen) {
		test.Fatal(err)
	}
	if _, ok := Degrade(outside, runtime, policy, func(context.Context) (int, error) {
		return 0, platform.ErrRejected
	}); ok {
		test.Fatal("expected degraded estimate")
	}

	const fileFeature = "import-facilities"
	fileContext := runtime.metricContext(test.Context(), featureScope{name: fileFeature})
	files := NewFiles(&testFiles{}, "lisbon", map[string]FilePolicy{"imports": {Mode: "write", Limit: 16}})
	if _, err := files.Save(fileContext, "imports", "central.csv", strings.NewReader("central"), platform.FileInfo{}, platform.SaveOptions{}); err != nil {
		test.Fatal(err)
	}
	body, _, openError := files.Open(fileContext, "imports", "central.csv")
	if openError != nil {
		test.Fatal(openError)
	}
	if err := body.Close(); err != nil {
		test.Fatal(err)
	}
	if _, err := files.Info(fileContext, "imports", "central.csv"); err != nil {
		test.Fatal(err)
	}

	runtime.FlagDefault = flags.Default
	flagContext := runtime.metricContext(test.Context(), featureScope{name: flagFeature})
	if runtime.flags(flagContext, "lisbon", []string{flags.EventSurcharge.Name()}).On(flags.EventSurcharge) {
		test.Fatal("expected default surcharge flag")
	}
	retries := 0
	if err := runtime.retrySerializable(flagContext, 1, func() error {
		retries++
		if retries == 1 {
			return &pgconn.PgError{Code: "40001"}
		}
		return nil
	}); err != nil || retries != 2 {
		test.Fatalf("serialization attempts = %d, error = %v", retries, err)
	}

	instruments := collectMetrics(test, reader)
	expected := map[string]map[attribute.Distinct]int64{
		"unit_runs_total": {
			metricSeries("feature", requestFeature, "kind", "request", "outcome", "2xx"):       2,
			metricSeries("feature", requestFeature, "kind", "request", "outcome", "5xx"):       1,
			metricSeries("feature", messageFeature, "kind", "message", "outcome", "handled"):   1,
			metricSeries("feature", messageFeature, "kind", "message", "outcome", "duplicate"): 1,
			metricSeries("feature", messageFeature, "kind", "message", "outcome", "retry"):     1,
			metricSeries("feature", messageFeature, "kind", "message", "outcome", "dead"):      1,
			metricSeries("feature", jobFeature, "kind", "job", "outcome", "handled"):           1,
		},
		"unit_duration_seconds": {
			metricSeries("feature", requestFeature, "kind", "request"): 3,
			metricSeries("feature", messageFeature, "kind", "message"): 4,
			metricSeries("feature", jobFeature, "kind", "job"):         1,
		},
		"unit_absorbed_total": {
			metricSeries("feature", messageFeature, "reason", "dead-letter"): 1,
			metricSeries("feature", outsideFeature, "reason", "optional"):    1,
			metricSeries("feature", flagFeature, "reason", "flag-default"):   1,
		},
		"outside_calls_total": {
			metricSeries("feature", outsideFeature, "service", "optimizer", "outcome", "retry"):  1,
			metricSeries("feature", outsideFeature, "service", "optimizer", "outcome", "ok"):     1,
			metricSeries("feature", outsideFeature, "service", "optimizer", "outcome", "failed"): 2,
			metricSeries("feature", fileFeature, "service", "files", "outcome", "ok"):            3,
			metricSeries("feature", outsideFeature, "service", "optimizer", "outcome", "open"):   1,
		},
		"outside_call_duration_seconds": {
			metricSeries("feature", outsideFeature, "service", "optimizer"): 5,
			metricSeries("feature", fileFeature, "service", "files"):        3,
		},
		"store_retries_total": {
			metricSeries("feature", flagFeature): 1,
		},
		"store_rows_total": {
			metricSeries("feature", messageFeature, "table", "documents", "operation", "written"): 1,
		},
		"cache_requests_total": {
			metricSeries("feature", requestFeature, "outcome", "hit"):   1,
			metricSeries("feature", requestFeature, "outcome", "load"):  1,
			metricSeries("feature", requestFeature, "outcome", "error"): 1,
		},
		"flag_defaults_total": {
			metricSeries("feature", flagFeature, "flag", flags.EventSurcharge.Name()): 1,
		},
	}
	for name, counts := range expected {
		test.Run(name, func(test *testing.T) { assertMetricCounts(test, instruments[name], counts) })
	}
	test.Run("attributes", func(test *testing.T) {
		if len(instruments) != len(expected) {
			test.Fatalf("unexpected instruments: %v", instruments)
		}
		for name, instrument := range instruments {
			switch data := instrument.(type) {
			case metricdata.Sum[int64]:
				for _, point := range data.DataPoints {
					assertMetricAttributes(test, name, point.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, point := range data.DataPoints {
					assertMetricAttributes(test, name, point.Attributes)
				}
			default:
				test.Fatalf("instrument %s has unexpected aggregation %T", name, instrument)
			}
		}
	})
}

func assertMetricAttributes(test *testing.T, instrument string, attributes attribute.Set) {
	test.Helper()
	feature, ok := attributes.Value("feature")
	if !ok || feature.AsString() == "" {
		test.Errorf("%s is missing its feature attribute", instrument)
	}
	for iterator := attributes.Iter(); iterator.Next(); {
		switch iterator.Attribute().Key {
		case "feature", "kind", "outcome", "reason", "service", "table", "operation", "flag", "job", "region", "from", "to":
		default:
			test.Errorf("%s has unexpected attribute %s", instrument, iterator.Attribute().Key)
		}
	}
}
