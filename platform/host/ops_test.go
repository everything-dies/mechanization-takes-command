package host

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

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
