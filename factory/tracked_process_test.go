package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/blobfiles"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

type processInput struct {
	Revision string     `json:"revision"`
	Rows     [][]string `json:"rows,omitempty"`
}

func trackedFixture[O any](test *testing.T, pool *pgxpool.Pool, files platform.Files, endpoint Endpoint[processInput, struct{}, O]) (Service, platform.Dependencies) {
	test.Helper()
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "west"}, Store: postgres.New(pool), Operations: postgres.Operations{}, Files: files,
		Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true}), Logger: &fake.Logger{}, Clock: fake.NewClock(),
		Tokens: fake.Tokens{"admin": {UserID: "ana", Roles: []string{"admin"}, Grants: map[string][]string{"lisbon": {"write"}, "porto": {"write"}}},
			"reader": {UserID: "rui", Grants: map[string][]string{"lisbon": {"read"}}}}}
	deps.Tenants = postgres.NewTenants(pool, deps.Deployment)
	endpoint.Name = "tracked-test"
	endpoint.Capacity = &Capacity{Waiting: 2, Workers: 1}
	endpoint.Tracked = &TrackedSettings{Route: "GET /cities/{city}/work/{operation}", Attempts: 2, Timeout: time.Minute, Retain: time.Hour}
	if endpoint.FanoutTenants {
		endpoint.Tracked.Route = "GET /revisions/{revision}/work/{operation}"
	} else {
		endpoint.Route = "POST /cities/{city}/work"
		endpoint.Tenant = TenantSource{From: "path", Param: "city"}
		endpoint.Permission = "write"
	}
	endpoint.Validate = func(processInput) error { return nil }
	endpoint.Authorize = func(platform.Identity, struct{}, processInput) error { return nil }
	service, err := Build(deps, func(runtime *Runtime, service *Service) error { return Serve(runtime, service, endpoint) })
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	return service, deps
}

func trackedRequest(test *testing.T, service Service, request *http.Request, token string, want int) *httptest.ResponseRecorder {
	test.Helper()
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != want {
		test.Fatalf("%s: got %d %s, want %d", request.URL.Path, response.Code, response.Body, want)
	}
	return response
}

func trackedSuccess(test *testing.T, service Service, location, token string) platform.Status {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 20*time.Second)
	defer cancel()
	for {
		response := trackedRequest(test, service, httptest.NewRequestWithContext(ctx, http.MethodGet, location, nil), token, http.StatusOK)
		var status platform.Status
		if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil {
			test.Fatal(err)
		}
		if status.State == "succeeded" {
			return status
		}
		if status.State == "failed" || status.Result != nil || ctx.Err() != nil {
			test.Fatalf("unexpected status %s", response.Body)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

const checkSerializable = `
        CREATE SEQUENCE work_attempt;
        GRANT USAGE ON SEQUENCE work_attempt TO service_contracts_app;
        CREATE FUNCTION check_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF current_setting('transaction_isolation') <> 'serializable' THEN
                RAISE EXCEPTION 'expected serializable';
            END IF;
            IF nextval('work_attempt') = 1 THEN
                RAISE serialization_failure;
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER check_attempt AFTER INSERT ON public.documents
        FOR EACH ROW WHEN (NEW.name = 'revisions') EXECUTE FUNCTION check_attempt();`

func TestUntrackedSerializableProcess(test *testing.T) {
	pool := storetest.New(test, checkSerializable)
	runtime := New(platform.Dependencies{Store: postgres.New(pool), Logger: &fake.Logger{}})
	calls := 0
	endpoint := Endpoint[processInput, struct{}, struct{}]{
		Name: "work", Isolation: platform.Serializable, Retries: 1,
		Process: func(_ context.Context, env Env, _ processInput) error {
			calls++
			_, err := env.Tx.Put("revisions", "r1", calls, platform.Absent)
			return err
		},
	}
	err := endpoint.process(runtime, job[processInput]{caller: platform.Identity{Tenant: "lisbon"}})
	if err != nil || calls != 2 {
		test.Fatalf("calls=%d, error=%v", calls, err)
	}
}

func TestTrackedSerializableResult(test *testing.T) {
	pool := storetest.New(test, checkSerializable)
	var prepares, calls atomic.Int32
	service, deps := trackedFixture(test, pool, nil, Endpoint[processInput, struct{}, []string]{
		Isolation: platform.Serializable, Retries: 1,
		PrepareResult: PrepareResult(struct{}{}, func(_ context.Context, _ struct{}, input processInput) (string, error) {
			prepares.Add(1)
			return input.Revision, nil
		}, func(_ context.Context, env Env, _ processInput, revision string) ([]string, error) {
			n := calls.Add(1)
			_, err := env.Tx.Put("revisions", revision, n, platform.Absent)
			return []string{revision, "saved"}, err
		}),
	})
	ctx := test.Context()
	response := trackedRequest(test, service, httptest.NewRequestWithContext(ctx, http.MethodPost, "/cities/lisbon/work", strings.NewReader(`{"revision":"r1"}`)), "admin", http.StatusAccepted)
	location := response.Header().Get("Location")
	status := trackedSuccess(test, service, location, "reader")
	var stored int
	if prepares.Load() != 1 || calls.Load() != 2 || !readDocument(test, deps.Store, "lisbon", "revisions", "r1", &stored) || stored != 2 || string(status.Result) != `["r1","saved"]` {
		test.Fatalf("prepares=%d calls=%d stored=%d result=%s", prepares.Load(), calls.Load(), stored, status.Result)
	}
	trackedRequest(test, service, httptest.NewRequestWithContext(ctx, http.MethodGet, strings.Replace(location, "lisbon", "porto", 1), nil), "admin", http.StatusNotFound)
}

func TestTrackedMultipartOffload(test *testing.T) {
	ctx := test.Context()
	files, err := blobfiles.Open(ctx, map[string]blobfiles.Config{"imports": {Scope: "tenant", URL: "mem://"}})
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if closeErr := files.Close(); closeErr != nil {
			test.Error(closeErr)
		}
	})
	service, deps := trackedFixture(test, storetest.New(test), files, Endpoint[processInput, struct{}, struct{}]{
		Request: Request{Format: "multipart", Bucket: "imports", MaxBytes: 2048, Accept: []string{"application/octet-stream"}},
		Bind: func(input *processInput, request *http.Request) error {
			input.Revision = FormText(request, "revision")
			return nil
		},
		Parse: func(file File, input *processInput) error {
			rows, parseErr := DecodeTable(bytes.NewReader(file.Data), 1024, 10)
			input.Rows = rows
			return parseErr
		},
		Process: func(_ context.Context, env Env, input processInput) error {
			_, putErr := env.Tx.Put("imports", input.Revision, input.Rows, platform.Absent)
			return putErr
		},
	})
	const content = "north,17\nsouth,23\n"
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	if err = writer.WriteField("revision", "r2"); err != nil {
		test.Fatal(err)
	}
	part, err := writer.CreateFormFile("file", "zones.csv")
	if err != nil {
		test.Fatal(err)
	}
	if _, err = io.WriteString(part, content); err != nil {
		test.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		test.Fatal(err)
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/cities/lisbon/work", &body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	response := trackedRequest(test, service, request, "admin", http.StatusAccepted)
	status := trackedSuccess(test, service, response.Header().Get("Location"), "reader")
	op, err := New(deps).lookupTracked(ctx, "lisbon", "tracked-test", status.ID, false)
	var stored trackedInput
	if err != nil || json.Unmarshal(op.Input, &stored) != nil || stored.Upload == nil || bytes.Contains(op.Input, []byte("north")) || len(op.Input) > 512 || status.Result != nil {
		test.Fatalf("stored upload %s, status %+v, error %v", op.Input, status, err)
	}
	reader, _, err := files.Open(platform.WithFileTenant(ctx, "lisbon"), "imports", stored.Upload.Name)
	if err != nil {
		test.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if closeErr := reader.Close(); err != nil || closeErr != nil || string(data) != content {
		test.Fatalf("upload: %q, %v, %v", data, err, closeErr)
	}
	if _, err := files.Info(platform.WithFileTenant(ctx, "porto"), "imports", stored.Upload.Name); !errors.Is(err, platform.ErrNotFound) {
		test.Fatalf("other tenant read upload: %v", err)
	}
	var rows [][]string
	if !readDocument(test, deps.Store, "lisbon", "imports", "r2", &rows) || len(rows) != 2 || rows[1][0] != "south" {
		test.Fatalf("parsed rows: %v", rows)
	}
}

func TestTrackedRegionalFanout(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.tenants (id,region,name,disabled) VALUES
        ('lisbon','west','Lisbon',false),('porto','west','Porto',false),
        ('braga','west','Braga',true),('madrid','east','Madrid',false)`)
	var retry atomic.Bool
	service, deps := trackedFixture(test, pool, nil, Endpoint[processInput, struct{}, string]{
		Route: "POST /revisions/{revision}/work", Tenant: TenantSource{From: "none"}, Roles: []string{"admin"}, FanoutTenants: true,
		Bind: func(input *processInput, request *http.Request) error {
			input.Revision = Text(request, "revision", "")
			return nil
		},
		ProcessResult: func(_ context.Context, env Env, input processInput) (string, error) {
			city := env.Caller.Tenant
			if _, err := env.Tx.Put("revisions", input.Revision, city, platform.Absent); err != nil {
				return "", err
			}
			if city == "porto" && !retry.Swap(true) {
				return "", platform.ErrUnavailable
			}
			return city, nil
		},
	})
	ctx := test.Context()
	const submit = "/revisions/r3/work"
	trackedRequest(test, service, httptest.NewRequestWithContext(ctx, http.MethodPost, submit, nil), "reader", http.StatusForbidden)
	response := trackedRequest(test, service, httptest.NewRequestWithContext(ctx, http.MethodPost, submit, nil), "admin", http.StatusAccepted)
	location := response.Header().Get("Location")
	trackedRequest(test, service, httptest.NewRequestWithContext(ctx, http.MethodGet, location, nil), "reader", http.StatusForbidden)
	status := trackedSuccess(test, service, location, "admin")
	var result map[string]string
	if !retry.Load() {
		test.Fatal("second city did not take the retry path")
	}
	if location != submit+"/"+status.ID || json.Unmarshal(status.Result, &result) != nil || len(result) != 2 || result["lisbon"] != "lisbon" || result["porto"] != "porto" {
		test.Fatalf("location=%s result=%s", location, status.Result)
	}
	for _, city := range []string{"lisbon", "porto", "braga", "madrid"} {
		var value string
		found := readDocument(test, deps.Store, city, "revisions", "r3", &value)
		if found != (city == "lisbon" || city == "porto") || found && value != city {
			test.Fatalf("city %s: found=%t value=%s", city, found, value)
		}
	}
	if err := deps.Operations.PruneExpired(ctx, deps.Store, deps.Region, "tracked-test", *status.FinishedAt); err != nil {
		test.Fatal(err)
	}
	for _, city := range []string{"lisbon", "porto"} {
		if documentCount(test, deps.Store, city, documents.Fanout) != 0 {
			test.Fatalf("%s retained fan-out checkpoints", city)
		}
	}
}
