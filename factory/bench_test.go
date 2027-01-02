package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5/pgtype"
)

type benchItemRequest struct {
	Name  string `json:"name"`
	Value int    `json:"value"`
}

type benchItemResponse struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Value int    `json:"value"`
}

type benchNoDBStore struct {
	platform.Store
}

func (s *benchNoDBStore) Pending(context.Context) ([]string, error) { return nil, nil }

type mockTx struct{ platform.Tx }

func (m mockTx) Replay(feature, key string) (json.RawMessage, error) {
	return nil, platform.ErrNotFound
}
func (m mockTx) Get(table string, key string, value any) (version int64, err error) {
	return 0, platform.ErrNotFound
}

func (s *benchNoDBStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(mockTx{})
}

func startBenchService(b *testing.B, service Service) {
	b.Helper()
	if err := service.Start(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(b.Context())); err != nil {
			b.Error(err)
		}
	})
}

func reportLatencyMetrics(b *testing.B, durations []time.Duration) {
	if len(durations) == 0 {
		return
	}
	slices.Sort(durations)
	n := len(durations)
	p50Idx := n * 50 / 100
	p99Idx := n * 99 / 100
	if p99Idx >= n {
		p99Idx = n - 1
	}
	p50 := float64(durations[p50Idx].Nanoseconds()) / 1e6
	p99 := float64(durations[p99Idx].Nanoseconds()) / 1e6
	elapsed := b.Elapsed().Seconds()
	if elapsed > 0 {
		reqs := float64(n) / elapsed
		b.ReportMetric(reqs, "req/s")
	}
	b.ReportMetric(p50, "p50-ms")
	b.ReportMetric(p99, "p99-ms")
}

func BenchmarkRawNetHTTPJSON(b *testing.B) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req benchItemRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		res := benchItemResponse{
			ID:    "item-1",
			Name:  req.Name,
			Value: req.Value,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res)
	})

	reqBody, err := json.Marshal(benchItemRequest{Name: "tariff", Value: 100})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/bench", bytes.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status: %d", rec.Code)
		}
	}
}

func BenchmarkStepsDispatchNoDB(b *testing.B) {
	deps := platform.Dependencies{
		Store:  &benchNoDBStore{},
		Clock:  fake.NewClock(),
		Logger: &fake.Logger{},
		Tokens: fake.Tokens{
			"bench-token": {UserID: "bench-user", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		},
	}

	endpoint := Endpoint[benchItemRequest, struct{}, benchItemResponse]{
		Name:       "bench-dispatch",
		Route:      "POST /bench",
		Permission: "read",
		ReadOnly:   true,
		Validate: func(in benchItemRequest) error {
			if in.Name == "" {
				return errors.New("name is required")
			}
			return nil
		},
		Authorize: func(_ platform.Identity, _ struct{}, _ benchItemRequest) error {
			return nil
		},
		Steps: func(_ context.Context, _ Env, _ struct{}, in benchItemRequest) (benchItemResponse, error) {
			return benchItemResponse{
				ID:    "item-1",
				Name:  in.Name,
				Value: in.Value,
			}, nil
		},
	}

	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		b.Fatal(err)
	}
	startBenchService(b, service)

	reqBody, err := json.Marshal(benchItemRequest{Name: "tariff", Value: 100})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/bench", bytes.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer bench-token")
		rec := httptest.NewRecorder()
		service.HTTP.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status: %d", rec.Code)
		}
	}
}

func BenchmarkStepsCachedHit(b *testing.B) {
	deps := platform.Dependencies{
		Store:  &benchNoDBStore{},
		Clock:  fake.NewClock(),
		Logger: &fake.Logger{},
		Tokens: fake.Tokens{
			"bench-token": {UserID: "bench-user", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		},
	}

	endpoint := Endpoint[benchItemRequest, struct{}, benchItemResponse]{
		Name:       "bench-cached",
		Route:      "POST /bench",
		Permission: "read",
		ReadOnly:   true,
		Cache: &CacheSettings{
			TTL:     time.Hour,
			Entries: 1000,
		},
		Validate: func(in benchItemRequest) error {
			if in.Name == "" {
				return errors.New("name is required")
			}
			return nil
		},
		Authorize: func(_ platform.Identity, _ struct{}, _ benchItemRequest) error {
			return nil
		},
		Steps: func(_ context.Context, _ Env, _ struct{}, in benchItemRequest) (benchItemResponse, error) {
			return benchItemResponse{
				ID:    "item-1",
				Name:  in.Name,
				Value: in.Value,
			}, nil
		},
	}

	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		b.Fatal(err)
	}
	startBenchService(b, service)

	reqBody, err := json.Marshal(benchItemRequest{Name: "tariff", Value: 100})
	if err != nil {
		b.Fatal(err)
	}

	warmReq := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/bench", bytes.NewReader(reqBody))
	warmReq.Header.Set("Content-Type", "application/json")
	warmReq.Header.Set("Authorization", "Bearer bench-token")
	warmRec := httptest.NewRecorder()
	service.HTTP.ServeHTTP(warmRec, warmReq)
	if warmRec.Code != http.StatusOK {
		b.Fatalf("warmup status: %d", warmRec.Code)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/bench", bytes.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer bench-token")
		rec := httptest.NewRecorder()
		service.HTTP.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status: %d", rec.Code)
		}
	}
}

type benchTariffReadInput struct {
	ID string `json:"-"`
}

type benchTariffReadOutput struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
}

type benchTariffWriteInput struct {
	ID       string `json:"-"`
	Name     string `json:"name"`
	Status   string `json:"status"`
	DailyCap int64  `json:"dailyCap"`
}

type benchTariffWriteOutput struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type benchTariffEvent struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func BenchmarkPostgresTenantRead(b *testing.B) {
	if testing.Short() || os.Getenv("STORETEST_DATABASE_URL") == "" {
		b.Skip("skipping PostgreSQL benchmark: STORETEST_DATABASE_URL unset or -short flag set")
	}

	pool := storetest.New(b,
		`INSERT INTO public.tariffs (tenant, id, name, status, updated_at, event_surcharge)
		 VALUES ('lisbon', 'central', 'Central Tariff', 'active', now(), 500)`,
	)

	deps := platform.Dependencies{
		Store:      postgres.New(pool),
		Clock:      fake.NewClock(),
		Logger:     &fake.Logger{},
		Deployment: platform.Deployment{Region: "west"},
		Tokens: fake.Tokens{
			"bench-token": {UserID: "bench-user", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		},
	}

	endpoint := Endpoint[benchTariffReadInput, struct{}, benchTariffReadOutput]{
		Name:       "read-tariff",
		Route:      "GET /tariffs/{id}",
		Permission: "read",
		ReadOnly:   true,
		Bind: func(input *benchTariffReadInput, request *http.Request) error {
			input.ID = Text(request, "id", "")
			return nil
		},
		Validate: func(in benchTariffReadInput) error {
			if in.ID == "" {
				return errors.New("id is required")
			}
			return nil
		},
		Authorize: func(_ platform.Identity, _ struct{}, _ benchTariffReadInput) error {
			return nil
		},
		Steps: func(ctx context.Context, env Env, _ struct{}, in benchTariffReadInput) (benchTariffReadOutput, error) {
			tariff, err := tables.Tariffs.Get(ctx, env.Tx, in.ID)
			if err != nil {
				return benchTariffReadOutput{}, err
			}
			return benchTariffReadOutput{
				ID:     tariff.ID,
				Name:   tariff.Name,
				Status: tariff.Status,
			}, nil
		},
	}

	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		b.Fatal(err)
	}
	startBenchService(b, service)

	b.Run("serial", func(b *testing.B) {
		durations := make([]time.Duration, b.N)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			start := time.Now()
			req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/tariffs/central", nil)
			req.Header.Set("Authorization", "Bearer bench-token")
			rec := httptest.NewRecorder()
			service.HTTP.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("unexpected status: %d", rec.Code)
			}
			durations[i] = time.Since(start)
		}
		b.StopTimer()
		reportLatencyMetrics(b, durations)
	})

	b.Run("parallel", func(b *testing.B) {
		var (
			mu           sync.Mutex
			allDurations = make([]time.Duration, 0, b.N)
		)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			local := make([]time.Duration, 0, 1000)
			for pb.Next() {
				start := time.Now()
				req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/tariffs/central", nil)
				req.Header.Set("Authorization", "Bearer bench-token")
				rec := httptest.NewRecorder()
				service.HTTP.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("unexpected status: %d", rec.Code)
				}
				local = append(local, time.Since(start))
			}
			mu.Lock()
			allDurations = append(allDurations, local...)
			mu.Unlock()
		})
		b.StopTimer()
		reportLatencyMetrics(b, allDurations)
	})
}

func BenchmarkPostgresTenantWrite(b *testing.B) {
	if testing.Short() || os.Getenv("STORETEST_DATABASE_URL") == "" {
		b.Skip("skipping PostgreSQL benchmark: STORETEST_DATABASE_URL unset or -short flag set")
	}

	pool := storetest.New(b)

	deps := platform.Dependencies{
		Store:      postgres.New(pool),
		Clock:      fake.NewClock(),
		Logger:     &fake.Logger{},
		Deployment: platform.Deployment{Region: "west"},
		Tokens: fake.Tokens{
			"bench-token": {UserID: "bench-user", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}},
		},
	}

	endpoint := Endpoint[benchTariffWriteInput, struct{}, benchTariffWriteOutput]{
		Name:          "write-tariff",
		Route:         "POST /tariffs/{id}",
		Permission:    "write",
		AuditSettings: AuditSettings{Action: "tariff.written"},
		Audit: func(_ benchTariffWriteInput, out benchTariffWriteOutput) Change {
			return Change{Subject: out.ID}
		},
		Bind: func(input *benchTariffWriteInput, request *http.Request) error {
			input.ID = Text(request, "id", "")
			return nil
		},
		Validate: func(in benchTariffWriteInput) error {
			if in.Name == "" {
				return errors.New("name is required")
			}
			return nil
		},
		Authorize: func(_ platform.Identity, _ struct{}, _ benchTariffWriteInput) error {
			return nil
		},
		Steps: func(ctx context.Context, env Env, _ struct{}, in benchTariffWriteInput) (benchTariffWriteOutput, error) {
			tariff := tables.Tariff{
				ID:        in.ID,
				Name:      in.Name,
				Status:    in.Status,
				DailyCap:  pgtype.Int8{Int64: in.DailyCap, Valid: true},
				UpdatedAt: pgtype.Timestamptz{Time: env.Clock.Now(), Valid: true},
			}
			if _, err := tables.Tariffs.Put(ctx, env.Tx, tariff, platform.Any); err != nil {
				return benchTariffWriteOutput{}, err
			}
			if err := env.Publish("tariff.updated", benchTariffEvent{ID: in.ID, Status: in.Status}); err != nil {
				return benchTariffWriteOutput{}, err
			}
			return benchTariffWriteOutput{
				ID:     in.ID,
				Status: in.Status,
			}, nil
		},
	}

	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		service.FeatureEvents["write-tariff"] = []string{"tariff.updated"}
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		b.Fatal(err)
	}
	startBenchService(b, service)

	writeBody, err := json.Marshal(benchTariffWriteInput{
		Name:     "Tariff Rate",
		Status:   "active",
		DailyCap: 2500,
	})
	if err != nil {
		b.Fatal(err)
	}

	var counter atomic.Int64

	b.Run("serial", func(b *testing.B) {
		durations := make([]time.Duration, b.N)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := strconv.FormatInt(counter.Add(1), 10)
			start := time.Now()
			req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/tariffs/s-"+id, bytes.NewReader(writeBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer bench-token")
			rec := httptest.NewRecorder()
			service.HTTP.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("unexpected status: %d", rec.Code)
			}
			durations[i] = time.Since(start)
		}
		b.StopTimer()
		reportLatencyMetrics(b, durations)
	})

	b.Run("parallel", func(b *testing.B) {
		var (
			mu           sync.Mutex
			allDurations = make([]time.Duration, 0, b.N)
		)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			local := make([]time.Duration, 0, 1000)
			for pb.Next() {
				id := strconv.FormatInt(counter.Add(1), 10)
				start := time.Now()
				req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/tariffs/p-"+id, bytes.NewReader(writeBody))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer bench-token")
				rec := httptest.NewRecorder()
				service.HTTP.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("unexpected status: %d", rec.Code)
				}
				local = append(local, time.Since(start))
			}
			mu.Lock()
			allDurations = append(allDurations, local...)
			mu.Unlock()
		})
		b.StopTimer()
		reportLatencyMetrics(b, allDurations)
	})
}
