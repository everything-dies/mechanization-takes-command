package factory

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestOTelHTTPAndTransactionSpansPropagateW3CTraceparent(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	deps := platform.Dependencies{
		Store:  &benchNoDBStore{},
		Clock:  fake.NewClock(),
		Logger: &fake.Logger{},
		Tracer: tp.Tracer("mtc-test"),
		Meter:  mp.Meter("mtc-test"),
		Tokens: fake.Tokens{
			"tok": {UserID: "u1", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		},
	}

	svc, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, map[string]string]{
			Name:       "ping",
			Route:      "GET /ping",
			Permission: "read",
			ReadOnly:   true,
			Validate:   func(struct{}) error { return nil },
			Authorize:  func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(_ context.Context, _ Env, _ struct{}, _ struct{}) (map[string]string, error) {
				return map[string]string{"ok": "true"}, nil
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := svc.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Stop(context.WithoutCancel(t.Context())) })

	const inboundTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const inboundParentID = "00f067aa0ba902b7"
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ping", nil)
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("traceparent", "00-"+inboundTraceID+"-"+inboundParentID+"-01")
	rec := httptest.NewRecorder()
	svc.HTTP.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	spans := recorder.Ended()
	var httpSpan, txSpan sdktrace.ReadOnlySpan
	for _, sp := range spans {
		switch sp.Name() {
		case "mtc.http ping":
			httpSpan = sp
		case "mtc.tx ping":
			txSpan = sp
		}
	}
	if httpSpan == nil || txSpan == nil {
		t.Fatalf("expected mtc.http ping and mtc.tx ping spans, got %d spans", len(spans))
	}
	if got := httpSpan.SpanContext().TraceID().String(); got != inboundTraceID {
		t.Fatalf("http span TraceID = %q, want %q", got, inboundTraceID)
	}
	if got := httpSpan.Parent().SpanID().String(); got != inboundParentID {
		t.Fatalf("http span ParentSpanID = %q, want %q", got, inboundParentID)
	}
	if got := txSpan.Parent().SpanID(); got != httpSpan.SpanContext().SpanID() {
		t.Fatalf("tx span parent = %s, want http span %s", got, httpSpan.SpanContext().SpanID())
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	foundRuns, foundDuration := false, false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "unit_runs_total":
				foundRuns = true
			case "unit_duration_seconds":
				foundDuration = true
			}
		}
	}
	if !foundRuns || !foundDuration {
		t.Fatalf("expected unit_runs_total and unit_duration_seconds metrics, got runs=%v duration=%v", foundRuns, foundDuration)
	}
}

func TestOTelFlowGuardConflictCounterAndErrorSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	deps := platform.Dependencies{
		Store:  &benchNoDBStore{},
		Clock:  fake.NewClock(),
		Logger: &fake.Logger{},
		Tracer: tp.Tracer("mtc-test"),
		Meter:  mp.Meter("mtc-test"),
		Tokens: fake.Tokens{
			"tok": {UserID: "u1", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}},
		},
	}

	svc, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
			Name:       "guarded-write",
			Route:      "POST /guarded",
			Permission: "write",
			Validate:   func(struct{}) error { return nil },
			Authorize:  func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(_ context.Context, _ Env, _ struct{}, _ struct{}) (struct{}, error) {
				return struct{}{}, platform.ErrGuarded
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := svc.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Stop(context.WithoutCancel(t.Context())) })

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/guarded", bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	svc.HTTP.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rec.Code)
	}

	var txSpan sdktrace.ReadOnlySpan
	for _, sp := range recorder.Ended() {
		if sp.Name() == "mtc.tx guarded-write" {
			txSpan = sp
		}
	}
	if txSpan == nil || txSpan.Status().Code != codes.Error {
		t.Fatalf("expected error status on mtc.tx guarded-write span, got %v", txSpan)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	var guardConflicts int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "flow_guard_conflicts_total" {
				if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
					for _, dp := range sum.DataPoints {
						guardConflicts += dp.Value
					}
				}
			}
		}
	}
	if guardConflicts != 1 {
		t.Fatalf("flow_guard_conflicts_total = %d, want 1", guardConflicts)
	}
}

func TestOTelSagaStepAndUndoSpans(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	deps := platform.Dependencies{
		Store:  newPostgresStore(t),
		Clock:  fake.NewClock(),
		Logger: &fake.Logger{},
		Tracer: tp.Tracer("mtc-test"),
	}
	runtime := New(deps)
	type sagaState struct {
		Done bool `json:"done"`
	}
	runner, err := Register(runtime, Saga[sagaState]{
		Name:     "reserve",
		Deadline: 5 * time.Second,
		Steps: []Step[sagaState]{{
			Name: "hold-inventory",
			Do: func(_ context.Context, state *sagaState) error {
				state.Done = true
				return nil
			},
			Undo: func(_ context.Context, _ sagaState) error { return nil },
		}},
		Finish: func(_ context.Context, _ platform.Tx, _ string, _ sagaState) (int, any, error) {
			return 0, nil, errors.New("db commit rejected")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runner.scope.name = runner.saga.Name

	ctx := platform.WithTrace(t.Context(), "trace-saga-1")
	_, _, runErr := runner.Run(ctx, "lisbon", "k1", Fingerprint("k1"), sagaState{})
	if runErr == nil {
		t.Fatal("expected saga error after Finish failure")
	}

	sawStep, sawUndo := false, false
	for _, sp := range recorder.Ended() {
		switch sp.Name() {
		case "mtc.saga.step hold-inventory":
			sawStep = true
		case "mtc.saga.undo hold-inventory":
			sawUndo = true
		}
	}
	if !sawStep || !sawUndo {
		t.Fatalf("expected both saga step and undo spans, got step=%v undo=%v", sawStep, sawUndo)
	}
}
