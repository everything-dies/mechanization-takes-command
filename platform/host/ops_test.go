package host

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

func TestMetricsRendering(test *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	meter := provider.Meter("test")
	counter, _ := meter.Int64Counter("mtc_agent_revoked_rejections_total")
	counter.Add(test.Context(), 2, metric.WithAttributes(attribute.String("reason", "revoked")))
	gauge, _ := meter.Int64Gauge("active_agents")
	gauge.Record(test.Context(), 3)
	hist, _ := meter.Float64Histogram("request_seconds")
	hist.Record(test.Context(), 0.5)
	w := httptest.NewRecorder()
	metricsHandler(reader).ServeHTTP(w, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/metrics", nil))
	for _, want := range []string{"# TYPE mtc_agent_revoked_rejections_total counter", `mtc_agent_revoked_rejections_total{reason="revoked"} 2`, "active_agents 3", "request_seconds_bucket{le=\"+Inf\"} 1", "request_seconds_sum 0.5", "request_seconds_count 1"} {
		if !strings.Contains(w.Body.String(), want) {
			test.Errorf("missing %q in %s", want, w.Body.String())
		}
	}
}

func TestPoolMetricsRendering(test *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	reg, err := registerPoolMetrics(provider.Meter("test"), func() poolStatSnapshot {
		return poolStatSnapshot{
			acquired:        6,
			idle:            2,
			total:           8,
			max:             16,
			emptyAcquires:   4,
			acquireDuration: 250 * time.Millisecond,
		}
	})
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = reg.Unregister() }()
	w := httptest.NewRecorder()
	metricsHandler(reader).ServeHTTP(w, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/metrics", nil))
	body := w.Body.String()
	for _, want := range []string{
		"db_pool_acquired_connections 6",
		"db_pool_idle_connections 2",
		"db_pool_total_connections 8",
		"db_pool_max_connections 16",
		"db_pool_empty_acquires_total 4",
		"db_pool_acquire_duration_seconds_total 0.25",
	} {
		if !strings.Contains(body, want) {
			test.Errorf("missing %q in %s", want, body)
		}
	}
}

func TestSettingsRegisterMetricsHook(test *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	unregistered := false
	settings := Settings{
		RegisterMetrics: func(meter metric.Meter) (func(context.Context) error, error) {
			g, err := meter.Int64ObservableGauge("mtc_guard_concurrency_limit")
			if err != nil {
				return nil, err
			}
			reg, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
				obs.ObserveInt64(g, 64)
				return nil
			}, g)
			if err != nil {
				return nil, err
			}
			return func(context.Context) error {
				unregistered = true
				return reg.Unregister()
			}, nil
		},
	}
	cleanup, err := settings.RegisterMetrics(provider.Meter("test"))
	if err != nil {
		test.Fatal(err)
	}
	w := httptest.NewRecorder()
	metricsHandler(reader).ServeHTTP(w, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/metrics", nil))
	if !strings.Contains(w.Body.String(), "mtc_guard_concurrency_limit 64") {
		test.Fatalf("missing custom metric in %s", w.Body.String())
	}
	if err := cleanup(test.Context()); err != nil || !unregistered {
		test.Fatalf("cleanup failed: err=%v unregistered=%v", err, unregistered)
	}
}
func TestReadyzAndLivez(test *testing.T) {
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	var routes atomic.Pointer[http.Handler]
	failure := false
	h := healthHandler(ctx, &routes, func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			test.Error("ping has no deadline")
		}
		if failure {
			return errors.New("offline")
		}
		return nil
	})
	check := func(path string, want int) {
		test.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(test.Context(), http.MethodGet, path, nil))
		if w.Code != want {
			test.Errorf("%s = %d, want %d", path, w.Code, want)
		}
	}
	check("/livez", 200)
	check("/readyz", 503)
	var handler http.Handler = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	routes.Store(&handler)
	check("/readyz", 200)
	failure = true
	check("/readyz", 503)
	cancel()
	check("/readyz", 503)
	check("/livez", 200)
}
func TestMigrateValidation(test *testing.T) {
	if err := RunMigrate(test.Context(), " ", nil); err == nil {
		test.Fatal("expected error")
	}
}

func TestWrapServiceHandler(test *testing.T) {
	calls := 0
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; next.ServeHTTP(w, r) })
	}
	var routes atomic.Pointer[http.Handler]
	service := wrapServiceHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }), wrap)
	routes.Store(&service)
	mux := http.NewServeMux()
	mux.Handle("GET /livez", healthHandler(test.Context(), &routes, func(context.Context) error { return nil }))
	mux.Handle("GET /readyz", healthHandler(test.Context(), &routes, func(context.Context) error { return nil }))
	mux.Handle("/", service)
	for _, tc := range []struct {
		path   string
		status int
		calls  int
	}{{"/livez", 200, 0}, {"/readyz", 200, 0}, {"/service", 204, 1}} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(test.Context(), "GET", tc.path, nil))
		if w.Code != tc.status || calls != tc.calls {
			test.Fatalf("%s: status %d, calls %d", tc.path, w.Code, calls)
		}
	}
	if wrapServiceHandler(service, nil) == nil {
		test.Fatal("nil wrapper lost handler")
	}
}
