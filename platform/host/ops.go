package host

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func healthHandler(ctx context.Context, routes *atomic.Pointer[http.Handler], ping func(context.Context) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/livez" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if routes.Load() == nil || ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		pingCtx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if ping(pingCtx) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

func metricsHandler(reader *sdkmetric.ManualReader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(r.Context(), &rm); err != nil {
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		for _, scope := range rm.ScopeMetrics {
			for _, metric := range scope.Metrics {
				renderMetric(w, metric)
			}
		}
	})
}

func metricName(name string) string {
	return strings.Map(func(r rune) rune {
		if r == '_' || r == ':' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return r
		}
		return '_'
	}, name)
}
func labels(set attribute.Set, extra string) string {
	var parts []string
	for _, kv := range set.ToSlice() {
		parts = append(parts, metricName(string(kv.Key))+"=\""+strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"").Replace(kv.Value.String())+"\"")
	}
	if extra != "" {
		parts = append(parts, extra)
	}
	if len(parts) == 0 {
		return ""
	}
	return "{" + strings.Join(parts, ",") + "}"
}
func points[N int64 | float64](w io.Writer, name string, data []metricdata.DataPoint[N]) {
	for _, p := range data {
		_, _ = fmt.Fprintf(w, "%s%s %v\n", name, labels(p.Attributes, ""), p.Value)
	}
}
func histogram[N int64 | float64](w io.Writer, name string, data []metricdata.HistogramDataPoint[N]) {
	for _, p := range data {
		var count uint64
		for i, n := range p.BucketCounts {
			count += n
			bound := "+Inf"
			if i < len(p.Bounds) {
				bound = strconv.FormatFloat(p.Bounds[i], 'g', -1, 64)
			}
			_, _ = fmt.Fprintf(w, "%s_bucket%s %d\n", name, labels(p.Attributes, "le=\""+bound+"\""), count)
		}
		_, _ = fmt.Fprintf(w, "%s_sum%s %v\n%s_count%s %d\n", name, labels(p.Attributes, ""), p.Sum, name, labels(p.Attributes, ""), p.Count)
	}
}
func renderMetric(w io.Writer, m metricdata.Metrics) {
	name := metricName(m.Name)
	if name == "" {
		return
	}
	if unicode.IsDigit(rune(name[0])) {
		name = "_" + name
	}
	kind := "gauge"
	switch d := m.Data.(type) {
	case metricdata.Sum[int64]:
		if d.IsMonotonic {
			kind = "counter"
		}
	case metricdata.Sum[float64]:
		if d.IsMonotonic {
			kind = "counter"
		}
	case metricdata.Histogram[int64], metricdata.Histogram[float64]:
		kind = "histogram"
	}
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, strings.NewReplacer("\\", "\\\\", "\n", "\\n").Replace(m.Description), name, kind)
	switch d := m.Data.(type) {
	case metricdata.Sum[int64]:
		points(w, name, d.DataPoints)
	case metricdata.Sum[float64]:
		points(w, name, d.DataPoints)
	case metricdata.Gauge[int64]:
		points(w, name, d.DataPoints)
	case metricdata.Gauge[float64]:
		points(w, name, d.DataPoints)
	case metricdata.Histogram[int64]:
		histogram(w, name, d.DataPoints)
	case metricdata.Histogram[float64]:
		histogram(w, name, d.DataPoints)
	}
}

func drain(ctx context.Context, delay time.Duration) {
	if delay <= 0 {
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
