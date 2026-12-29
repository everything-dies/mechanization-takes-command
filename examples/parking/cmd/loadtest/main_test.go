package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLoadtestSmokeAndOTLPExport(t *testing.T) {
	dbURL := os.Getenv("STORETEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("STORETEST_DATABASE_URL not set")
	}

	cfg := Config{
		Concurrency: 4,
		Duration:    400 * time.Millisecond,
		DB:          dbURL,
	}

	report, otlpJSON, err := Run(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if report.TotalRequests <= 0 {
		t.Errorf("TotalRequests = %d, want > 0", report.TotalRequests)
	}
	if report.ServerErrors != 0 {
		t.Errorf("ServerErrors = %d, want 0", report.ServerErrors)
	}
	if report.OutboxDelivered < report.OutboxStaged {
		t.Errorf("OutboxDelivered = %d, want >= OutboxStaged (%d)", report.OutboxDelivered, report.OutboxStaged)
	}

	var doc otlpResourceSpans
	if err := json.Unmarshal(otlpJSON, &doc); err != nil {
		t.Fatalf("unmarshal OTLP JSON: %v", err)
	}
	if len(doc.ResourceSpans) == 0 {
		t.Fatal("expected at least one ResourceSpan")
	}

	var spanCount int
	var foundSagaStep, foundTx, foundHTTP bool
	for _, rs := range doc.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			spanCount += len(ss.Spans)
			for _, sp := range ss.Spans {
				if strings.Contains(sp.Name, "mtc.saga.step") {
					foundSagaStep = true
				}
				if strings.Contains(sp.Name, "mtc.tx") {
					foundTx = true
				}
				if strings.Contains(sp.Name, "mtc.http") {
					foundHTTP = true
				}
			}
		}
	}

	if spanCount == 0 {
		t.Fatal("expected non-empty spans in OTLP export")
	}
	if !foundHTTP || !foundTx || !foundSagaStep {
		t.Errorf("expected http, tx, and saga step spans in OTLP JSON (http=%v, tx=%v, sagaStep=%v)", foundHTTP, foundTx, foundSagaStep)
	}
}

func TestPrintReportTable(t *testing.T) {
	rep := Report{
		Duration:      time.Second,
		Concurrency:   4,
		TotalRequests: 100,
		RPS:           100.0,
		StatusCodes:   map[int]int{http.StatusOK: 80, http.StatusPreconditionFailed: 20},
		OverallLatency: LatencyStats{
			Count:  100,
			P50Ms:  1.2,
			P95Ms:  2.5,
			P99Ms:  4.0,
			P999Ms: 5.5,
		},
		BucketLatency: map[string]LatencyStats{
			"read": {Count: 50, P50Ms: 1.0, P95Ms: 2.0, P99Ms: 3.0, P999Ms: 4.0},
		},
		Memory: MemoryReport{
			HeapAllocBytes: 1024 * 1024,
			HeapInuseBytes: 2 * 1024 * 1024,
			NumGC:          2,
			AvgGCPauseUs:   12.34,
		},
	}
	var buf bytes.Buffer
	printReportTo(&buf, rep)
	output := buf.String()
	if !strings.Contains(output, "PARKING SERVICE LOAD TEST REPORT") {
		t.Errorf("unexpected report output:\n%s", output)
	}
	if !strings.Contains(output, "read") {
		t.Errorf("missing bucket in report output:\n%s", output)
	}
}
