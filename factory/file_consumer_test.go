package factory

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	occupancyCSV           = "facility,hour,occupied\ncentral,2026-06-10T08:00:00Z,14\n"
	importTopic            = "occupancy.files"
	importName             = "import-occupancy-file"
	importRegion           = "eu-central"
	importCity             = "lisbon"
	importTable            = "occupancy-test"
	fileBytes              = 1024
	fileRows               = 10
	importAttempts         = 5
	importTestTimeout      = 10 * time.Second
	importTestHeartbeat    = time.Second // each check of the lock must also end in this time
	importTestSessionLimit = 5 * time.Second
)

type occupancyEvent struct {
	City   string `json:"city"`
	Object string `json:"object"`
}

type importStorage struct {
	platform.Files
	open func(context.Context, string) io.ReadCloser
}

func (files importStorage) Open(ctx context.Context, bucket, name string) (io.ReadCloser, platform.FileInfo, error) {
	if tenant, _ := platform.TenantFromContext(ctx); tenant != importCity || bucket != "imports" {
		return nil, platform.FileInfo{}, fmt.Errorf("unexpected file scope: %s/%s", tenant, bucket)
	}
	return files.open(ctx, name), platform.FileInfo{}, nil
}

func occupancyService(database platform.Store, region string, files platform.Files, queue *fake.Queue, handled *atomic.Int32) (Service, error) {
	deps := platform.Dependencies{
		Deployment: platform.Deployment{Region: region}, Store: database, Files: files,
		Queue: queue, Clock: fake.NewClock(), Logger: &fake.Logger{}, Jobs: pushStubJobs{},
	}
	return Build(deps, func(runtime *Runtime, service *Service) error {
		return Subscribe(runtime, service, Subscriber[occupancyEvent]{
			Name: importName, Topic: importTopic, Attempts: importAttempts,
			Tenant:   func(event occupancyEvent) (string, error) { return event.City, nil },
			Identify: func(event occupancyEvent) string { return event.Object },
			File: &FileImport[occupancyEvent]{
				Bucket: "imports", Name: func(event occupancyEvent) string { return event.Object },
				MaxBytes: fileBytes, MaxRows: fileRows, Policies: map[string]FilePolicy{"imports": {Mode: "read", Limit: fileBytes}},
			},
			HandleFile: func(_ context.Context, env Env, event occupancyEvent, rows [][]string) error {
				handled.Add(1)
				_, err := env.Tx.Put(importTable, event.Object, rows, platform.Absent)
				return err
			},
		})
	})
}

func startOccupancy(test *testing.T, database platform.Store, files platform.Files, queue *fake.Queue, handled *atomic.Int32) platform.Handler {
	test.Helper()
	service, err := occupancyService(database, importRegion, files, queue, handled)
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	return service.Subscriptions[importTopic].Handler
}

func importMessage(name string) platform.Message {
	return platform.Message{
		ID: "delivery/" + name, Topic: importTopic, Tenant: "porto", Attempt: importAttempts,
		Body: fmt.Appendf(nil, `{"city":%q,"object":%q}`, importCity, name),
	}
}

func occupancyGzip(test *testing.T) []byte {
	test.Helper()
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := io.WriteString(writer, occupancyCSV); err != nil {
		test.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		test.Fatal(err)
	}
	return compressed.Bytes()
}

type pausedGzip struct {
	ctx                      context.Context
	prefix, rest             *bytes.Reader
	blocked, release, closed chan struct{}
	readError                error
}

func (reader *pausedGzip) Read(buffer []byte) (int, error) {
	if reader.prefix.Len() != 0 {
		return reader.prefix.Read(buffer)
	}
	select {
	case <-reader.blocked:
	default:
		close(reader.blocked)
	}
	select {
	case <-reader.ctx.Done():
		return 0, reader.ctx.Err()
	case <-reader.release:
		if reader.readError != nil {
			return 0, reader.readError
		}
		return reader.rest.Read(buffer)
	}
}

func (reader *pausedGzip) Close() error {
	close(reader.closed)
	return nil
}

func pauseOccupancy(body []byte, readError error) (*pausedGzip, importStorage) {
	prefix, rest := body[:len(body)/2], body[len(body)/2:]
	reader := &pausedGzip{
		prefix: bytes.NewReader(prefix), rest: bytes.NewReader(rest), readError: readError,
		blocked: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{}),
	}
	return reader, importStorage{open: func(ctx context.Context, _ string) io.ReadCloser {
		reader.ctx = ctx
		return reader
	}}
}

func awaitImport(test *testing.T, ctx context.Context, event <-chan struct{}) {
	test.Helper()
	select {
	case <-event:
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
}

func importResult(test *testing.T, ctx context.Context, result <-chan error) error {
	test.Helper()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		test.Fatal(ctx.Err())
		return ctx.Err()
	}
}

func assertFileImported(test *testing.T, database platform.Store, name string, want bool) {
	test.Helper()
	var rows [][]string
	imported := readDocument(test, database, importCity, importTable, name, &rows)
	var marked bool
	marked = readDocument(test, database, importCity, handledTable, importTopic+"/"+name, &marked) && marked
	if imported != want || marked != want {
		test.Fatalf("%s: imported = %t, marked = %t, want both %t", name, imported, marked, want)
	}
}

func TestFileConsumerClosesReaderAndRetriesAfterSessionLoss(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	database := postgres.New(pool, postgres.WithRegionalLockLimits(importTestSessionLimit, importTestSessionLimit, importTestHeartbeat))
	ctx, cancel := context.WithTimeout(test.Context(), importTestTimeout)
	defer cancel()
	queue := &fake.Queue{Topics: map[string]bool{importTopic: true}}
	body := []byte(occupancyCSV)
	reader, blockedFiles := pauseOccupancy(body, nil)
	var handled atomic.Int32
	first := startOccupancy(test, database, blockedFiles, queue, &handled)
	second := startOccupancy(test, postgres.New(pool), &testFiles{body: body}, queue, &handled)
	message := importMessage("central.csv.gz")
	outcome := make(chan error, 1)
	go func() { outcome <- first(ctx, message) }()
	awaitImport(test, ctx, reader.blocked)

	var pid int
	var inTransaction bool
	if err := admin.QueryRow(ctx, `SELECT pid, state LIKE 'idle in transaction%'
		FROM pg_locks JOIN pg_stat_activity USING (pid)
		WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			AND classid = hashtext($1)::oid
			AND objid = hashtext($2)::oid AND objsubid = 2 AND granted`, importRegion, importName).Scan(&pid, &inTransaction); err != nil {
		test.Fatal(err)
	}
	if inTransaction {
		test.Fatal("the import opened a transaction during decompression")
	}
	var terminated bool
	if err := admin.QueryRow(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated); err != nil || !terminated {
		test.Fatalf("terminate import session: %t, %v", terminated, err)
	}
	awaitImport(test, ctx, reader.closed)
	close(reader.release)
	if err := importResult(test, ctx, outcome); !errors.Is(err, platform.ErrRegionalLockLost) {
		test.Fatalf("delivery returned %v after session loss", err)
	}
	if handled.Load() != 0 || len(queue.DeadLetters()) != 0 {
		test.Fatalf("after session loss: %d Handle calls, %v dead letters", handled.Load(), queue.DeadLetters())
	}
	assertFileImported(test, database, "central.csv.gz", false)

	noWork := func(context.Context) error { return nil }
	acquired, err := database.WithRegionalLock(ctx, importRegion, importName, noWork, noWork)
	if err != nil || !acquired {
		test.Fatalf("regional lock after session loss: %t, %v", acquired, err)
	}
	if err := second(ctx, message); err != nil {
		test.Fatal(err)
	}
	assertFileImported(test, database, "central.csv.gz", true)
	if handled.Load() != 1 {
		test.Fatalf("redelivery ran Handle %d times", handled.Load())
	}
}

func TestFileConsumerReleasesLockOnReadError(test *testing.T) {
	database := newPostgresStore(test)
	ctx, cancel := context.WithTimeout(test.Context(), importTestTimeout)
	defer cancel()
	queue := &fake.Queue{Topics: map[string]bool{importTopic: true}}
	readError := errors.New("interrupted object read")
	reader, storage := pauseOccupancy([]byte(occupancyCSV), readError)
	close(reader.release)
	var handled atomic.Int32
	handler := startOccupancy(test, database, storage, queue, &handled)
	message := importMessage("broken.csv.gz")
	message.Attempt = 1
	if err := handler(ctx, message); !errors.Is(err, readError) {
		test.Fatalf("delivery returned %v after read error", err)
	}
	awaitImport(test, ctx, reader.closed)
	if handled.Load() != 0 || len(queue.DeadLetters()) != 0 {
		test.Fatalf("after read error: %d Handle calls, %v dead letters", handled.Load(), queue.DeadLetters())
	}
	assertFileImported(test, database, "broken.csv.gz", false)
	noWork := func(context.Context) error { return nil }
	acquired, err := database.WithRegionalLock(ctx, importRegion, importName, noWork, noWork)
	if err != nil || !acquired {
		test.Fatalf("regional lock after read error: %t, %v", acquired, err)
	}
}

func TestFileConsumerSerializesReplicas(test *testing.T) {
	pool := storetest.New(test)
	peer, err := pgxpool.NewWithConfig(test.Context(), pool.Config())
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(peer.Close)
	database := postgres.New(pool)
	ctx, cancel := context.WithTimeout(test.Context(), importTestTimeout)
	defer cancel()
	queue := &fake.Queue{Topics: map[string]bool{importTopic: true}}
	body := []byte(occupancyCSV)
	reader, blockedFiles := pauseOccupancy(body, nil)
	var handled, opens atomic.Int32
	first := startOccupancy(test, database, blockedFiles, queue, &handled)
	secondFiles := importStorage{open: func(_ context.Context, _ string) io.ReadCloser {
		opens.Add(1)
		return io.NopCloser(bytes.NewReader(body))
	}}
	second := startOccupancy(test, postgres.New(peer), secondFiles, queue, &handled)
	firstMessage, secondMessage := importMessage("central.csv.gz"), importMessage("riverside.csv.gz")
	outcome := make(chan error, 1)
	go func() { outcome <- first(ctx, firstMessage) }()
	awaitImport(test, ctx, reader.blocked)
	if err := second(ctx, secondMessage); !errors.Is(err, errRegionalBusy) || opens.Load() != 0 || len(queue.DeadLetters()) != 0 {
		test.Fatalf("competing delivery: %v, %d file opens, %v dead letters", err, opens.Load(), queue.DeadLetters())
	}
	close(reader.release)
	if err := importResult(test, ctx, outcome); err != nil {
		test.Fatal(err)
	}
	if err := second(ctx, secondMessage); err != nil {
		test.Fatal(err)
	}
	assertFileImported(test, database, "central.csv.gz", true)
	assertFileImported(test, database, "riverside.csv.gz", true)
	if handled.Load() != 2 || opens.Load() != 1 {
		test.Fatalf("both imports: %d Handle calls, %d replica B file opens", handled.Load(), opens.Load())
	}
}

func TestFileConsumerRequiresRegion(test *testing.T) {
	queue := &fake.Queue{Topics: map[string]bool{importTopic: true}}
	var handled atomic.Int32
	service, err := occupancyService(newPostgresStore(test), "", &testFiles{}, queue, &handled)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "a region is required") {
		test.Fatalf("Start without a region: %v", err)
	}
}
