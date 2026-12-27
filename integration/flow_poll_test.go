package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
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
	pool := sampleSizePool(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`)
	var polls atomic.Int32
	allowPoll := make(chan struct{})
	releasePoll := sync.OnceFunc(func() { close(allowPoll) })
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sample-size-jobs", func(writer http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(writer, http.StatusAccepted, map[string]string{"jobId": "central-job"})
	})
	mux.HandleFunc("GET /sample-size-jobs/central-job", func(writer http.ResponseWriter, request *http.Request) {
		if err := awaitDispatch(request.Context(), allowPoll); err != nil {
			return
		}
		if polls.Add(1) == 1 {
			platform.WriteJSON(writer, http.StatusOK, map[string]string{"state": "pending"})
			return
		}
		platform.WriteJSON(writer, http.StatusOK, map[string]any{"state": "done", "sampleSize": 410})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	defer releasePoll()

	deps := sampleSizeDependencies(pool, true)
	deps.Clock = platform.WallClock{}
	deps.Intervals = map[string]time.Duration{sampleSizeQueue + ".sweep": time.Hour, sampleSizeQueue + ".poll": time.Second}
	dispatchService(&deps, server.URL)
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			return factory.ServeFlow(runtime, service, sampleSizeFlow())
		}, mountPilotEdit)
	})
	id, location := submitSampleSize(test, service)
	edit := func(column string, want int) {
		test.Helper()
		ctx := test.Context()
		var version int64
		check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
			row, err := tables.PricePilots.Get(ctx, tx, "central")
			version = row.Version
			return err
		})
		answer := check.Request(ctx, service, http.MethodPut, "/price-pilots/central", "officer", `{"column":"`+column+`"}`,
			[2]string{"If-Match", strconv.FormatInt(version, 10)})
		if answer.Code != want {
			test.Fatalf("edit %s = %d %s, want HTTP %d", column, answer.Code, answer.Body, want)
		}
	}
	edit("starts_at", http.StatusConflict)
	edit("ends_at", http.StatusConflict)
	edit("status", http.StatusOK)
	releasePoll()
	awaitStatus(test, "the outcome of the outside job", func() bool {
		response := check.Request(test.Context(), service, http.MethodGet, location, "officer", "")
		status := check.Decode[platform.Status](test, response)
		return response.Code == http.StatusOK && status.State == "completed" && status.FinishedAt != nil && string(status.Result) == `{"sampleSize":410}`
	})
	if got := polls.Load(); got != 2 {
		test.Errorf("outside polls = %d, want 2", got)
	}
	assertSampleSizeGuardReleased(test, deps)
	edit("starts_at", http.StatusOK)
	edit("ends_at", http.StatusOK)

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

func mountPilotEdit(runtime *factory.Runtime, service *factory.Service) error {
	type input struct{ Column string }
	return factory.Serve(runtime, service, factory.Endpoint[input, tables.PricePilot, struct{}]{
		Name: "reschedule-price-pilot", Route: "PUT /price-pilots/{id}",
		Resource: &factory.Source{Param: "id", Row: "price_pilots"},
		Row: factory.RowResource(tables.PricePilots, func(row tables.PricePilot) (string, int64) {
			return row.ID, row.Version
		}),
		Validate:  func(input) error { return nil },
		Authorize: func(platform.Identity, tables.PricePilot, input) error { return nil },
		Apply: func(_ context.Context, _ factory.Env, row tables.PricePilot, edit input) (tables.PricePilot, struct{}, error) {
			switch edit.Column {
			case "starts_at":
				row.StartsAt.Time = row.StartsAt.Time.Add(time.Minute)
			case "ends_at":
				row.EndsAt.Time = row.EndsAt.Time.Add(time.Hour)
			case "status":
				row.Status = "active"
			}
			return row, struct{}{}, nil
		},
	})
}
