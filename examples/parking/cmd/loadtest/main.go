// Package main executes the parking service load test and trace capture harness.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"example.com/parking/app"
	"example.com/parking/service"
	"example.com/parking/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/blobfiles"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"
)

type loadtestFlagClient struct{ openfeature.IClient }

func (loadtestFlagClient) Revision(context.Context) (string, error) { return "loadtest", nil }

// Config holds configuration parameters for the load test.
type Config struct {
	Duration    time.Duration
	Concurrency int
	DB          string
	JSON        bool
	OTLPOut     string
}

// LatencyStats contains distribution percentiles in milliseconds.
type LatencyStats struct {
	Count  int     `json:"count"`
	P50Ms  float64 `json:"p50Ms"`
	P95Ms  float64 `json:"p95Ms"`
	P99Ms  float64 `json:"p99Ms"`
	P999Ms float64 `json:"p999Ms"`
}

// MemoryReport contains runtime memory and GC statistics.
type MemoryReport struct {
	HeapAllocBytes uint64  `json:"heapAllocBytes"`
	HeapInuseBytes uint64  `json:"heapInuseBytes"`
	NumGC          uint32  `json:"numGC"`
	AvgGCPauseUs   float64 `json:"avgGCPauseUs"`
}

// Report holds the summary metrics from a load test execution.
type Report struct {
	Duration        time.Duration           `json:"duration"`
	Concurrency     int                     `json:"concurrency"`
	TotalRequests   int                     `json:"totalRequests"`
	RPS             float64                 `json:"rps"`
	StatusCodes     map[int]int             `json:"statusCodes"`
	ServerErrors    int                     `json:"serverErrors"`
	OutboxStaged    int64                   `json:"outboxStaged"`
	OutboxDelivered int64                   `json:"outboxDelivered"`
	OverallLatency  LatencyStats            `json:"overallLatency"`
	BucketLatency   map[string]LatencyStats `json:"bucketLatency"`
	Memory          MemoryReport            `json:"memory"`
	GoroutineDelta  int                     `json:"goroutineDelta"`
}

type otlpResourceSpans struct {
	ResourceSpans []otlpResourceSpan `json:"resourceSpans"`
}

type otlpResourceSpan struct {
	Resource   otlpResource    `json:"resource"`
	ScopeSpans []otlpScopeSpan `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScopeSpan struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name string `json:"name"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Status            otlpStatus     `json:"status"`
}

type otlpStatus struct {
	Message string `json:"message,omitempty"`
	Code    int    `json:"code,omitempty"`
}

type otlpKeyValue struct {
	Key   string    `json:"key"`
	Value otlpValue `json:"value"`
}

type otlpValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

type relayHTTPSink struct {
	url    string
	client *http.Client
}

func (s relayHTTPSink) Send(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(event.Body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", event.DeliveryKey(delivery))
	if event.TraceID != "" {
		req.Header.Set(platform.TraceHeader, event.TraceID)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return nil
	}
	return fmt.Errorf("sink delivery returned %d", resp.StatusCode)
}

type multiSinks map[string]platform.Sink

func (m multiSinks) Lookup(name string) (platform.Sink, bool) {
	s, ok := m[name]
	return s, ok
}

type workerCollector struct {
	latencies    []time.Duration
	bucketLats   map[string][]time.Duration
	statusCodes  map[int]int
	staged       int64
	serverErrors int
}

func newWorkerCollector() workerCollector {
	return workerCollector{
		latencies:   make([]time.Duration, 0, 1024),
		bucketLats:  make(map[string][]time.Duration),
		statusCodes: make(map[int]int),
	}
}

// Run executes a reproducible real-socket HTTP/1.1 load test against a disposable PostgreSQL database.
func Run(ctx context.Context, cfg Config) (Report, []byte, error) {
	if cfg.Duration <= 0 {
		cfg.Duration = 5 * time.Second
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 16
	}
	if cfg.DB == "" {
		cfg.DB = os.Getenv("STORETEST_DATABASE_URL")
	}
	if cfg.DB == "" {
		return Report{}, nil, errors.New("STORETEST_DATABASE_URL is not set (provide -db or set STORETEST_DATABASE_URL)")
	}

	adminConfig, err := pgxpool.ParseConfig(cfg.DB)
	if err != nil {
		return Report{}, nil, fmt.Errorf("parse admin database url: %w", err)
	}
	adminConfig.MaxConns = 8
	adminPool, err := pgxpool.NewWithConfig(ctx, adminConfig)
	if err != nil {
		return Report{}, nil, fmt.Errorf("connect to admin database: %w", err)
	}
	defer adminPool.Close()

	dbName := "loadtest_db_" + randomHex(12)
	if _, err = adminPool.Exec(ctx, "CREATE DATABASE "+identifier(dbName)); err != nil {
		return Report{}, nil, fmt.Errorf("create temporary database: %w", err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = adminPool.Exec(cleanupCtx, "DROP DATABASE IF EXISTS "+identifier(dbName)+" WITH (FORCE)")
	}()

	ownerConfig := adminConfig.Copy()
	ownerConfig.ConnConfig.Database = dbName
	ownerPool, err := pgxpool.NewWithConfig(ctx, ownerConfig)
	if err != nil {
		return Report{}, nil, fmt.Errorf("connect owner pool: %w", err)
	}
	defer ownerPool.Close()

	if err = postgres.Migrate(ctx, ownerPool, migrations.Files); err != nil {
		return Report{}, nil, fmt.Errorf("apply database migrations: %w", err)
	}

	login := "loadtest_run_" + randomHex(12)
	password := randomHex(16)
	if _, err = adminPool.Exec(ctx, "CREATE ROLE "+identifier(login)+" LOGIN NOSUPERUSER NOBYPASSRLS IN ROLE service_contracts_app PASSWORD '"+password+"'"); err != nil {
		return Report{}, nil, fmt.Errorf("create application role: %w", err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = adminPool.Exec(cleanupCtx, "DROP ROLE IF EXISTS "+identifier(login))
	}()

	if _, err = adminPool.Exec(ctx, "GRANT CONNECT ON DATABASE "+identifier(dbName)+" TO service_contracts_app"); err != nil {
		return Report{}, nil, fmt.Errorf("grant database connect: %w", err)
	}
	if _, err = adminPool.Exec(ctx, "ALTER ROLE "+identifier(login)+" SET ROLE service_contracts_app"); err != nil {
		return Report{}, nil, fmt.Errorf("set application default role: %w", err)
	}

	if _, err = ownerPool.Exec(ctx, `
		INSERT INTO public.tenants (id, region, name) VALUES
		('lisbon', 'eu-central', 'Lisbon'),
		('porto', 'eu-central', 'Porto')
		ON CONFLICT (id) DO NOTHING;

		SELECT set_config('app.tenant', 'lisbon', false);
		INSERT INTO public.tariffs (tenant, id, version, name, status, daily_cap, updated_at)
		VALUES ('lisbon', 'central', 1, 'Central', 'active', 1000, now())
		ON CONFLICT (tenant, id) DO NOTHING;

		INSERT INTO public.documents (tenant, name, key, version, doc)
		VALUES ('lisbon', 'promotions', 'initial', 1, '{"id":"initial","status":"active","contribution":1000}'::jsonb)
		ON CONFLICT (tenant, name, key) DO NOTHING;

		INSERT INTO public.documents (tenant, name, key, version, doc)
		SELECT 'lisbon', 'tariff_approvals', 'proposal-' || i::text, 1, '{"officer":"ana","hourly":0}'::jsonb
		FROM generate_series(1, 25000) AS i
		ON CONFLICT (tenant, name, key) DO NOTHING;

		SELECT set_config('app.tenant', 'porto', false);
		INSERT INTO public.tariffs (tenant, id, version, name, status, daily_cap, updated_at)
		VALUES ('porto', 'central', 1, 'Central', 'active', 1000, now())
		ON CONFLICT (tenant, id) DO NOTHING;

		INSERT INTO public.documents (tenant, name, key, version, doc)
		VALUES ('porto', 'promotions', 'initial', 1, '{"id":"initial","status":"active","contribution":1000}'::jsonb)
		ON CONFLICT (tenant, name, key) DO NOTHING;

		INSERT INTO public.documents (tenant, name, key, version, doc)
		SELECT 'porto', 'tariff_approvals', 'proposal-' || i::text, 1, '{"officer":"carla","hourly":0}'::jsonb
		FROM generate_series(1, 25000) AS i
		ON CONFLICT (tenant, name, key) DO NOTHING;
	`); err != nil {
		return Report{}, nil, fmt.Errorf("seed initial data: %w", err)
	}

	appConfig := adminConfig.Copy()
	appConfig.ConnConfig.Database = dbName
	appConfig.ConnConfig.User = login
	appConfig.ConnConfig.Password = password
	appConfig.MaxConns = 128
	appConfig.AfterConnect = func(connectCtx context.Context, conn *pgx.Conn) error {
		_, roleErr := conn.Exec(connectCtx, "SET ROLE service_contracts_app")
		return roleErr
	}
	appPool, err := pgxpool.NewWithConfig(ctx, appConfig)
	if err != nil {
		return Report{}, nil, fmt.Errorf("connect application pool: %w", err)
	}
	defer appPool.Close()

	var outboxDelivered int64
	sinkServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Idempotency-Key") == "" {
			http.Error(writer, "missing idempotency key", http.StatusBadRequest)
			return
		}
		atomic.AddInt64(&outboxDelivered, 1)
		writer.WriteHeader(http.StatusOK)
	}))
	defer sinkServer.Close()

	sinkClient := sinkServer.Client()
	httpSink := relayHTTPSink{
		url:    sinkServer.URL,
		client: sinkClient,
	}
	sinks := multiSinks{
		"audit":          httpSink,
		"loyalty-rules":  httpSink,
		"tariff-changes": httpSink,
		"zone-rebalance": httpSink,
	}

	spanRecorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	defer func() {
		_ = tracerProvider.Shutdown(context.Background())
	}()
	tracer := tracerProvider.Tracer("mtc")

	resultsBucket := memblob.OpenBucket(nil)
	defer func() {
		_ = resultsBucket.Close()
	}()
	files := blobfiles.New(map[string]*blob.Bucket{"results": resultsBucket}, map[string]string{"results": "tenant"})
	defer func() {
		_ = files.Close()
	}()

	flagAPI := isolated.NewAPI()
	if err = flagAPI.SetProviderAndWait(ctx, memprovider.NewInMemoryProvider(nil)); err != nil {
		return Report{}, nil, fmt.Errorf("set flag provider: %w", err)
	}
	defer func() {
		_ = flagAPI.Shutdown(context.Background())
	}()

	store := postgres.New(appPool, postgres.WithMigrations(migrations.Files))
	deps := platform.Dependencies{
		Deployment: platform.Deployment{
			Region: "eu-central",
			Intervals: map[string]time.Duration{
				"retainSent":                  24 * time.Hour,
				"alertAfter":                  time.Hour,
				"alertEvery":                  time.Hour,
				"pilot-sample-size.sweep":     time.Hour,
				"pilot-sample-size.poll":      time.Hour,
				"optimize-zone-rates.sweep":   time.Hour,
				"rebalance-zone-prices.sweep": time.Hour,
			},
		},
		Clock:      platform.WallClock{},
		Logger:     &fake.Logger{},
		Store:      store,
		Deliveries: store,
		Jobs: postgres.NewWorkerJobs(appPool, river.Config{
			TestOnly:               true,
			LeaderElectionDisabled: true,
			JobTimeout:             10 * time.Second,
		}),
		Schedules:  postgres.NewScheduleStore(appPool),
		Tenants:    postgres.NewTenants(appPool, platform.Deployment{Region: "eu-central"}),
		Operations: postgres.Operations{},
		Flows:      postgres.Flows{},
		Tokens: fake.Tokens{
			"officer-lisbon": {UserID: "ana", Tenant: "lisbon", Roles: []string{"pricing-officer"}, Grants: map[string][]string{"lisbon": {"read", "write"}}},
			"officer-porto":  {UserID: "carla", Tenant: "porto", Roles: []string{"pricing-officer"}, Grants: map[string][]string{"porto": {"read", "write"}}},
		},
		Queue: &fake.Queue{Topics: map[string]bool{
			"pilot.promotion-history":  true,
			"promotion.events":         true,
			"zone-rebalance.completed": true,
		}},
		Flags:    loadtestFlagClient{flagAPI.NewClient()},
		Partners: fake.Partners{},
		Files:    files,
		Tracer:   tracer,
		Sinks:    sinks,
	}

	appServices, err := app.ConfiguredServices(deps)
	if err != nil {
		return Report{}, nil, fmt.Errorf("configure app services: %w", err)
	}

	svc, err := service.NewServiceWithServices(deps, appServices)
	if err != nil {
		return Report{}, nil, fmt.Errorf("build service: %w", err)
	}

	baselineGoroutines := runtime.NumGoroutine()

	if err = svc.Start(ctx); err != nil {
		return Report{}, nil, fmt.Errorf("start service: %w", err)
	}

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = svc.Stop(stopCtx)
		return Report{}, nil, fmt.Errorf("listen tcp: %w", err)
	}
	defer func() {
		_ = listener.Close()
	}()

	httpServer := &http.Server{
		Handler:           svc.HTTP,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = httpServer.Serve(listener)
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	baseURL := "http://" + listener.Addr().String()

	transport := &http.Transport{
		MaxIdleConns:        cfg.Concurrency * 4,
		MaxIdleConnsPerHost: cfg.Concurrency * 2,
		MaxConnsPerHost:     cfg.Concurrency * 2,
		IdleConnTimeout:     30 * time.Second,
		DisableKeepAlives:   false,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   10 * time.Second,
	}
	defer transport.CloseIdleConnections()

	for _, step := range []struct {
		method, url, token, body, ifMatch, idempKey string
	}{
		{http.MethodGet, baseURL + "/cities/lisbon/tariffs/central", "officer-lisbon", "", "", ""},
		{http.MethodGet, baseURL + "/cities/porto/tariffs/central", "officer-porto", "", "", ""},
		{http.MethodPatch, baseURL + "/tariffs/central/daily-cap", "officer-lisbon", `{"dailyCap":1050}`, `"1"`, ""},
		{http.MethodPost, baseURL + "/tariff-approvals/proposal-1", "officer-lisbon", `{"hourly":120}`, "", "idemp-1"},
		{http.MethodPost, baseURL + "/price-pilots/warmup/promotions", "officer-lisbon", `{"sequence":1,"spaces":2,"contributionPerSpace":1999,"garageConsented":true}`, "", "warmup-saga"},
	} {
		warmupReq, warmupErr := http.NewRequestWithContext(ctx, step.method, step.url, strings.NewReader(step.body))
		if warmupErr != nil {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
			_ = svc.Stop(stopCtx)
			return Report{}, nil, warmupErr
		}
		warmupReq.Header.Set("Authorization", "Bearer "+step.token)
		if step.body != "" {
			warmupReq.Header.Set("Content-Type", "application/json")
		}
		if step.ifMatch != "" {
			warmupReq.Header.Set("If-Match", step.ifMatch)
		}
		if step.idempKey != "" {
			warmupReq.Header.Set("Idempotency-Key", step.idempKey)
		}
		warmupResp, doErr := client.Do(warmupReq)
		if doErr != nil {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
			_ = svc.Stop(stopCtx)
			return Report{}, nil, fmt.Errorf("warmup request %s %s: %w", step.method, step.url, doErr)
		}
		_, _ = io.Copy(io.Discard, warmupResp.Body)
		_ = warmupResp.Body.Close()
		if warmupResp.StatusCode >= http.StatusInternalServerError {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
			_ = svc.Stop(stopCtx)
			return Report{}, nil, fmt.Errorf("warmup request %s %s returned server error: %d", step.method, step.url, warmupResp.StatusCode)
		}
	}

	warmupDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(warmupDeadline) {
		_, _, pending, _ := getDeliveryCounts(ctx, ownerPool)
		if pending == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	stagedBefore, deliveredBefore, _, _ := getDeliveryCounts(ctx, ownerPool)

	var currentVersion atomic.Int64
	currentVersion.Store(2)
	var globalReqCounter int64
	var approvalCounter int64 = 10
	var sagaCounter int64 = 10

	collectors := make([]workerCollector, cfg.Concurrency)
	for i := range collectors {
		collectors[i] = newWorkerCollector()
	}

	startTime := time.Now()
	deadline := startTime.Add(cfg.Duration)

	var waitGroup sync.WaitGroup
	for workerID := 0; workerID < cfg.Concurrency; workerID++ {
		waitGroup.Add(1)
		go func(id int) {
			defer waitGroup.Done()
			col := &collectors[id]

			for time.Now().Before(deadline) && ctx.Err() == nil {
				reqIdx := int(atomic.AddInt64(&globalReqCounter, 1))
				slot := reqIdx % 20

				var bucket string
				var req *http.Request

				switch {
				case slot < 14:
					bucket = "read"
					city := "lisbon"
					token := "officer-lisbon"
					if reqIdx%2 == 1 {
						city = "porto"
						token = "officer-porto"
					}
					var newErr error
					req, newErr = http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/cities/"+city+"/tariffs/central", nil)
					if newErr == nil {
						req.Header.Set("Authorization", "Bearer "+token)
					}
				case slot < 17:
					bucket = "if_match"
					capVal := 1000 + (reqIdx%20)*50
					body := fmt.Sprintf(`{"dailyCap":%d}`, capVal)
					var newErr error
					req, newErr = http.NewRequestWithContext(ctx, http.MethodPatch, baseURL+"/tariffs/central/daily-cap", strings.NewReader(body))
					if newErr == nil {
						req.Header.Set("Authorization", "Bearer officer-lisbon")
						req.Header.Set("Content-Type", "application/json")
						req.Header.Set("If-Match", fmt.Sprintf("\"%d\"", currentVersion.Load()))
					}
				case slot < 19:
					bucket = "approve"
					proposalSeq := atomic.AddInt64(&approvalCounter, 1)
					proposalID := fmt.Sprintf("proposal-%d", proposalSeq)
					idempKey := fmt.Sprintf("idemp-%d", proposalSeq)
					var newErr error
					req, newErr = http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/tariff-approvals/"+proposalID, strings.NewReader(`{"hourly":120}`))
					if newErr == nil {
						req.Header.Set("Authorization", "Bearer officer-lisbon")
						req.Header.Set("Content-Type", "application/json")
						req.Header.Set("Idempotency-Key", idempKey)
						req.Header.Set("traceparent", fmt.Sprintf("00-%s-%s-01", randomHex(16), randomHex(8)))
					}
				default:
					bucket = "saga"
					sagaID := atomic.AddInt64(&sagaCounter, 1)
					pilotID := fmt.Sprintf("pilot-%d", sagaID)
					idempKey := fmt.Sprintf("saga-key-%d", sagaID)
					var newErr error
					body := `{"sequence":1,"spaces":2,"contributionPerSpace":1999,"garageConsented":true}`
					req, newErr = http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/price-pilots/"+pilotID+"/promotions", strings.NewReader(body))
					if newErr == nil {
						req.Header.Set("Authorization", "Bearer officer-lisbon")
						req.Header.Set("Content-Type", "application/json")
						req.Header.Set("Idempotency-Key", idempKey)
						req.Header.Set("traceparent", fmt.Sprintf("00-%s-%s-01", randomHex(16), randomHex(8)))
					}
				}

				if req == nil {
					continue
				}

				t0 := time.Now()
				resp, doErr := client.Do(req)
				latency := time.Since(t0)

				if doErr != nil {
					col.serverErrors++
					continue
				}

				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				status := resp.StatusCode
				col.statusCodes[status]++
				col.latencies = append(col.latencies, latency)
				col.bucketLats[bucket] = append(col.bucketLats[bucket], latency)

				if status >= http.StatusInternalServerError {
					col.serverErrors++
				}

				if bucket == "if_match" && status == http.StatusOK {
					etag := resp.Header.Get("ETag")
					if etag != "" {
						if parsedVersion, parseErr := strconv.ParseInt(strings.Trim(etag, "\""), 10, 64); parseErr == nil {
							if parsedVersion > currentVersion.Load() {
								currentVersion.Store(parsedVersion)
							}
						}
					}
				}

				if bucket == "approve" && status == http.StatusCreated {
					col.staged++
				}
			}
		}(workerID)
	}

	waitGroup.Wait()
	actualDuration := time.Since(startTime)

	drainDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(drainDeadline) {
		_, _, pending, _ := getDeliveryCounts(ctx, ownerPool)
		if pending == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	stagedAfter, deliveredAfter, _, _ := getDeliveryCounts(ctx, ownerPool)
	outboxStagedCount := stagedAfter - stagedBefore
	outboxDeliveredCount := deliveredAfter - deliveredBefore

	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	var avgGCPauseUs float64
	if memStats.NumGC > 0 {
		var totalPause uint64
		count := min(memStats.NumGC, 256)
		for i := uint32(0); i < count; i++ {
			totalPause += memStats.PauseNs[(memStats.NumGC+255-i)%256]
		}
		avgGCPauseUs = float64(totalPause) / float64(count) / 1000.0
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	_ = httpServer.Shutdown(stopCtx)
	_ = svc.Stop(stopCtx)

	transport.CloseIdleConnections()
	sinkServer.Close()
	time.Sleep(150 * time.Millisecond)
	finalGoroutines := runtime.NumGoroutine()
	goroutineDelta := finalGoroutines - baselineGoroutines

	totalRequests := 0
	totalServerErrors := 0
	statusCounts := make(map[int]int)
	allLatencies := make([]time.Duration, 0, cfg.Concurrency*1024)
	bucketLatencies := make(map[string][]time.Duration)

	for _, col := range collectors {
		totalRequests += len(col.latencies)
		totalServerErrors += col.serverErrors
		for code, count := range col.statusCodes {
			statusCounts[code] += count
		}
		allLatencies = append(allLatencies, col.latencies...)
		for bucket, lats := range col.bucketLats {
			bucketLatencies[bucket] = append(bucketLatencies[bucket], lats...)
		}
	}

	rps := 0.0
	if actualDuration.Seconds() > 0 {
		rps = float64(totalRequests) / actualDuration.Seconds()
	}

	bucketReports := make(map[string]LatencyStats)
	for bucket, lats := range bucketLatencies {
		bucketReports[bucket] = calcPercentiles(lats)
	}

	report := Report{
		Duration:        actualDuration,
		Concurrency:     cfg.Concurrency,
		TotalRequests:   totalRequests,
		RPS:             rps,
		StatusCodes:     statusCounts,
		ServerErrors:    totalServerErrors,
		OutboxStaged:    outboxStagedCount,
		OutboxDelivered: outboxDeliveredCount,
		OverallLatency:  calcPercentiles(allLatencies),
		BucketLatency:   bucketReports,
		Memory: MemoryReport{
			HeapAllocBytes: memStats.HeapAlloc,
			HeapInuseBytes: memStats.HeapInuse,
			NumGC:          memStats.NumGC,
			AvgGCPauseUs:   avgGCPauseUs,
		},
		GoroutineDelta: goroutineDelta,
	}

	otlpJSON, err := exportOTLPJSON(spanRecorder.Ended())
	if err != nil {
		return report, nil, fmt.Errorf("marshal otlp json: %w", err)
	}

	return report, otlpJSON, nil
}

func calcPercentiles(durations []time.Duration) LatencyStats {
	if len(durations) == 0 {
		return LatencyStats{}
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)
	count := len(sorted)
	return LatencyStats{
		Count:  count,
		P50Ms:  percentileMs(sorted, 0.50),
		P95Ms:  percentileMs(sorted, 0.95),
		P99Ms:  percentileMs(sorted, 0.99),
		P999Ms: percentileMs(sorted, 0.999),
	}
}

func percentileMs(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return float64(sorted[0].Microseconds()) / 1000.0
	}
	if p >= 1.0 {
		return float64(sorted[len(sorted)-1].Microseconds()) / 1000.0
	}
	idx := int(float64(len(sorted)-1) * p)
	return float64(sorted[idx].Microseconds()) / 1000.0
}

func selectRepresentativeSpans(spans []sdktrace.ReadOnlySpan) []sdktrace.ReadOnlySpan {
	if len(spans) <= 40 {
		return spans
	}
	byTrace := make(map[string][]sdktrace.ReadOnlySpan)
	var traceOrder []string
	for _, sp := range spans {
		tid := sp.SpanContext().TraceID().String()
		if _, ok := byTrace[tid]; !ok {
			traceOrder = append(traceOrder, tid)
		}
		byTrace[tid] = append(byTrace[tid], sp)
	}
	wantPrefixes := []string{
		"mtc.saga.step",
		"mtc.http approve-tariff",
		"mtc.http change-daily-cap",
		"mtc.http show-tariff",
	}
	pickedTraces := make(map[string]bool)
	selected := make([]sdktrace.ReadOnlySpan, 0, 32)
	for _, want := range wantPrefixes {
		bestTID := ""
		bestLen := 0
		for _, tid := range traceOrder {
			if pickedTraces[tid] {
				continue
			}
			group := byTrace[tid]
			hasWant := false
			for _, sp := range group {
				if strings.HasPrefix(sp.Name(), want) {
					hasWant = true
					break
				}
			}
			if hasWant && len(group) > bestLen {
				bestTID = tid
				bestLen = len(group)
			}
		}
		if bestTID != "" {
			pickedTraces[bestTID] = true
			selected = append(selected, byTrace[bestTID]...)
		}
	}
	if len(selected) == 0 {
		return spans[:min(len(spans), 24)]
	}
	return selected
}

func exportOTLPJSON(spans []sdktrace.ReadOnlySpan) ([]byte, error) {
	spans = selectRepresentativeSpans(spans)
	otSpans := make([]otlpSpan, 0, len(spans))
	for _, sp := range spans {
		var parentSpanID string
		if sp.Parent().IsValid() {
			parentSpanID = sp.Parent().SpanID().String()
		}

		attrs := make([]otlpKeyValue, 0, len(sp.Attributes()))
		for _, kv := range sp.Attributes() {
			var val otlpValue
			switch kv.Value.Type() {
			case attribute.STRING:
				s := kv.Value.AsString()
				val.StringValue = &s
			case attribute.INT64:
				s := strconv.FormatInt(kv.Value.AsInt64(), 10)
				val.IntValue = &s
			case attribute.BOOL:
				b := kv.Value.AsBool()
				val.BoolValue = &b
			case attribute.FLOAT64:
				f := kv.Value.AsFloat64()
				val.DoubleValue = &f
			default:
				s := kv.Value.AsString()
				val.StringValue = &s
			}
			attrs = append(attrs, otlpKeyValue{Key: string(kv.Key), Value: val})
		}

		var statusCode int
		switch sp.Status().Code {
		case codes.Ok:
			statusCode = 1
		case codes.Error:
			statusCode = 2
		default:
			statusCode = 0
		}

		otSpans = append(otSpans, otlpSpan{
			TraceID:           sp.SpanContext().TraceID().String(),
			SpanID:            sp.SpanContext().SpanID().String(),
			ParentSpanID:      parentSpanID,
			Name:              sp.Name(),
			StartTimeUnixNano: strconv.FormatInt(sp.StartTime().UnixNano(), 10),
			EndTimeUnixNano:   strconv.FormatInt(sp.EndTime().UnixNano(), 10),
			Attributes:        attrs,
			Status: otlpStatus{
				Code:    statusCode,
				Message: sp.Status().Description,
			},
		})
	}

	doc := otlpResourceSpans{
		ResourceSpans: []otlpResourceSpan{
			{
				Resource: otlpResource{
					Attributes: []otlpKeyValue{
						{
							Key: "service.name",
							Value: otlpValue{
								StringValue: stringPtr("example.com/parking"),
							},
						},
					},
				},
				ScopeSpans: []otlpScopeSpan{
					{
						Scope: otlpScope{
							Name: "mtc",
						},
						Spans: otSpans,
					},
				},
			},
		},
	}

	return json.MarshalIndent(doc, "", "  ")
}

func stringPtr(s string) *string {
	return &s
}

func randomHex(byteCount int) string {
	buf := make([]byte, byteCount)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

func identifier(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

func getDeliveryCounts(ctx context.Context, pool *pgxpool.Pool) (total int64, sent int64, pending int64, err error) {
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, execErr := tx.Exec(ctx, "SELECT set_config('app.tenant', '*', true)"); execErr != nil {
			return execErr
		}
		return tx.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE state = 'sent'), count(*) FILTER (WHERE state = 'pending') FROM public.outbox_deliveries").Scan(&total, &sent, &pending)
	})
	return total, sent, pending, err
}

func printReportTable(report Report) {
	printReportTo(os.Stdout, report)
}

func printReportTo(w io.Writer, report Report) {
	var buf bytes.Buffer
	p := func(format string, args ...any) {
		_, _ = fmt.Fprintf(&buf, format, args...)
	}
	pln := func(args ...any) {
		_, _ = fmt.Fprintln(&buf, args...)
	}

	pln("============================================================")
	pln("              PARKING SERVICE LOAD TEST REPORT              ")
	pln("============================================================")
	p("Duration:         %.2fs\n", report.Duration.Seconds())
	p("Concurrency:      %d workers\n", report.Concurrency)
	p("Total Requests:   %d\n", report.TotalRequests)
	p("Throughput (RPS): %.2f\n", report.RPS)
	p("Server Errors:    %d\n\n", report.ServerErrors)

	pln("Status Codes:")
	statusKeys := make([]int, 0, len(report.StatusCodes))
	for code := range report.StatusCodes {
		statusKeys = append(statusKeys, code)
	}
	slices.Sort(statusKeys)
	for _, code := range statusKeys {
		p("  %d %s: %d\n", code, http.StatusText(code), report.StatusCodes[code])
	}

	pln("\nOutbox Deliveries:")
	deliveryPct := 0.0
	if report.OutboxStaged > 0 {
		deliveryPct = float64(report.OutboxDelivered) / float64(report.OutboxStaged) * 100.0
	}
	p("  Staged:    %d\n", report.OutboxStaged)
	p("  Delivered: %d (%.1f%%)\n\n", report.OutboxDelivered, deliveryPct)

	pln("Latency (ms):")
	pln("  Bucket        Count       p50       p95       p99     p99.9")
	pln("  -----------------------------------------------------------")
	p("  %-12s %6d %9.2f %9.2f %9.2f %9.2f\n",
		"overall",
		report.OverallLatency.Count,
		report.OverallLatency.P50Ms,
		report.OverallLatency.P95Ms,
		report.OverallLatency.P99Ms,
		report.OverallLatency.P999Ms,
	)
	bucketNames := make([]string, 0, len(report.BucketLatency))
	for name := range report.BucketLatency {
		bucketNames = append(bucketNames, name)
	}
	slices.Sort(bucketNames)
	for _, name := range bucketNames {
		bStats := report.BucketLatency[name]
		p("  %-12s %6d %9.2f %9.2f %9.2f %9.2f\n",
			name,
			bStats.Count,
			bStats.P50Ms,
			bStats.P95Ms,
			bStats.P99Ms,
			bStats.P999Ms,
		)
	}

	pln("\nRuntime / Memory:")
	p("  Heap Alloc:       %.2f MB\n", float64(report.Memory.HeapAllocBytes)/(1024*1024))
	p("  Heap Inuse:       %.2f MB\n", float64(report.Memory.HeapInuseBytes)/(1024*1024))
	p("  GC Cycles:        %d\n", report.Memory.NumGC)
	p("  Avg GC Pause:     %.2f µs\n", report.Memory.AvgGCPauseUs)
	p("  Goroutine Delta:  %+d\n", report.GoroutineDelta)
	pln("============================================================")

	_, _ = w.Write(buf.Bytes())
}

func main() {
	var cfg Config
	flag.DurationVar(&cfg.Duration, "duration", 5*time.Second, "load test duration")
	flag.IntVar(&cfg.Concurrency, "concurrency", 16, "number of concurrent workers")
	flag.StringVar(&cfg.DB, "db", os.Getenv("STORETEST_DATABASE_URL"), "PostgreSQL 17 admin database URL")
	flag.BoolVar(&cfg.JSON, "json", false, "output report as JSON")
	flag.StringVar(&cfg.OTLPOut, "otlp-out", "", "output file path for captured OTLP JSON trace")
	flag.Parse()

	ctx := context.Background()
	report, otlpJSON, err := Run(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load test failed: %v\n", err)
		os.Exit(1)
	}

	if cfg.OTLPOut != "" {
		if err := os.WriteFile(cfg.OTLPOut, otlpJSON, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "write otlp output: %v\n", err)
			os.Exit(1)
		}
	}

	if cfg.JSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		printReportTable(report)
	}
}
