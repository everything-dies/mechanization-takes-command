package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	pilot "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-sample-size"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func awaitStatus(test *testing.T, label string, reached func() bool) {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 30*time.Second)
	defer cancel()
	ticks := time.NewTicker(50 * time.Millisecond)
	defer ticks.Stop()
	for !reached() {
		select {
		case <-ctx.Done():
			test.Fatalf("waiting for %s: %v", label, ctx.Err())
		case <-ticks.C:
		}
	}
}

// A run goes from its submission to the outcome of the outside job, and then its retention removes it.
func TestPilotSampleSizeLifecycle(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
	var polls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sample-size-jobs", func(writer http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(writer, http.StatusAccepted, map[string]string{"jobId": "central-job"})
	})
	mux.HandleFunc("GET /sample-size-jobs/central-job", func(writer http.ResponseWriter, _ *http.Request) {
		if polls.Add(1) == 1 {
			platform.WriteJSON(writer, http.StatusOK, map[string]string{"state": "pending"})
			return
		}
		platform.WriteJSON(writer, http.StatusOK, map[string]any{"state": "done", "sampleSize": 410})
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	deps := sampleSizeDependencies(pool, true)
	deps.Clock = platform.WallClock{}
	deps.Intervals = map[string]time.Duration{sampleSizeQueue + ".sweep": time.Hour, sampleSizeQueue + ".poll": time.Second}
	dispatchService(&deps, server.URL)
	service := check.Start(test, deps, pilot.NewService)
	id, location := submitSampleSize(test, service)
	awaitStatus(test, "the outcome of the outside job", func() bool {
		response := check.Request(test.Context(), service, http.MethodGet, location, "officer", "")
		status := check.Decode[platform.Status](test, response)
		return response.Code == http.StatusOK && status.State == "completed" && status.FinishedAt != nil && string(status.Result) == `{"sampleSize":410}`
	})
	if got := polls.Load(); got != 2 {
		test.Errorf("outside polls = %d, want 2", got)
	}

	replica := sampleSizeDependencies(pool, false)
	replica.Clock = platform.WallClock{}
	replica.Intervals = map[string]time.Duration{sampleSizeQueue + ".sweep": time.Second, sampleSizeQueue + ".poll": time.Hour}
	replica.Schedules = postgres.NewScheduleStore(pool)
	endpoint := sampleSizeFlow()
	endpoint.Retain = time.Millisecond
	startSampleSizeFlow(test, replica, endpoint)
	awaitStatus(test, "the removal of the run", func() bool {
		return check.Request(test.Context(), service, http.MethodGet, location, "officer", "").Code == http.StatusNotFound
	})
	if again, _ := submitSampleSize(test, service); again == id {
		test.Errorf("submission after retention replayed run %s, want a new run", id)
	}
}
