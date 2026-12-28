package factory

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
)

func TestFileResponseRouteHeadersBoundsAndFormatFailure(test *testing.T) {
	dependencies := platform.Dependencies{Store: newPostgresStore(test), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"reader": {Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}}}}
	mount := func(runtime *Runtime, service *Service) error {
		return errors.Join(
			Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
				Name: "file-ok", Route: "GET /cities/{city}/file", Tenant: TenantSource{From: "path", Param: "city"},
				Permission: "read", Response: Response{Format: "file", MaxBytes: 16},
				Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
				Steps: func(context.Context, Env, struct{}, struct{}) (struct{}, error) { return struct{}{}, nil },
				Format: func(struct{}) (Download, error) {
					return Download{Filename: `../../private\parking.csv`, ContentType: "text/csv; charset=utf-8", Data: []byte("abc")}, nil
				},
			}),
			Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
				Name: "file-large", Route: "GET /cities/{city}/large", Tenant: TenantSource{From: "path", Param: "city"},
				Permission: "read", Response: Response{Format: "file", MaxBytes: 1},
				Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
				Steps: func(context.Context, Env, struct{}, struct{}) (struct{}, error) { return struct{}{}, nil },
				Format: func(struct{}) (Download, error) {
					return Download{Filename: "large.csv", ContentType: "text/csv", Data: []byte("too large")}, nil
				},
			}),
			Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
				Name: "file-format-error", Route: "GET /cities/{city}/format-error", Tenant: TenantSource{From: "path", Param: "city"},
				Permission: "read", Response: Response{Format: "file", MaxBytes: 16},
				Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
				Steps: func(context.Context, Env, struct{}, struct{}) (struct{}, error) { return struct{}{}, nil },
				Format: func(struct{}) (Download, error) {
					return Download{}, platform.FieldError{Field: "internal", Message: "secret"}
				},
			}),
		)
	}
	service, err := Build(dependencies, mount)
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	request := func(path string) *httptest.ResponseRecorder {
		test.Helper()
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, path, nil)
		request.Header.Set("Authorization", "Bearer reader")
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		return response
	}
	response := request("/cities/lisbon/file")
	if response.Code != http.StatusOK || response.Body.String() != "abc" || response.Header().Get("Content-Type") != "text/csv; charset=utf-8" ||
		response.Header().Get("Content-Disposition") != `attachment; filename=parking.csv` || response.Header().Get("Content-Length") != "3" ||
		response.Header().Get("X-Content-Type-Options") != "nosniff" {
		test.Fatalf("file response = %d, headers=%v, body=%q", response.Code, response.Header(), response.Body)
	}
	response = request("/cities/lisbon/large")
	if response.Code != http.StatusRequestEntityTooLarge || strings.Contains(response.Body.String(), "too large") {
		test.Fatalf("oversized response = %d, body=%q", response.Code, response.Body)
	}
	response = request("/cities/lisbon/format-error")
	var answer map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil || response.Code != http.StatusInternalServerError || answer["error"] != "internal error" || strings.Contains(response.Body.String(), "secret") {
		test.Fatalf("format failure = %d, body=%q, decode error=%v", response.Code, response.Body, err)
	}
}

func TestMultipartRouteSanitizesAndReplaysIdempotently(test *testing.T) {
	dependencies := platform.Dependencies{Store: newPostgresStore(test), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"writer": {UserID: "officer-1", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}}}}
	var calls int
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{ Name string }, struct{}, struct{ Name string }]{
			Name: "upload", Route: "POST /cities/{city}/upload", Tenant: TenantSource{From: "path", Param: "city"}, Permission: "write", Idempotent: true,
			Request:  Request{Format: "multipart", FileField: "file", MaxBytes: 1024, Accept: []string{"application/octet-stream"}},
			Validate: func(struct{ Name string }) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{ Name string }) error { return nil },
			Parse: func(file File, input *struct{ Name string }) error { input.Name = file.Name; return nil },
			Steps: func(_ context.Context, _ Env, _ struct{}, input struct{ Name string }) (struct{ Name string }, error) {
				calls++
				return input, nil
			},
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	makeRequest := func(filename string) *httptest.ResponseRecorder {
		test.Helper()
		var body strings.Builder
		writer := multipart.NewWriter(&body)
		part, err := writer.CreateFormFile("file", filename)
		if err != nil {
			test.Fatal(err)
		}
		if _, err := part.Write([]byte("{}")); err != nil {
			test.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			test.Fatal(err)
		}
		request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/cities/lisbon/upload", strings.NewReader(body.String()))
		request.Header.Set("Authorization", "Bearer writer")
		request.Header.Set("Idempotency-Key", "same-upload")
		request.Header.Set("Content-Type", writer.FormDataContentType())
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		return response
	}
	first := makeRequest(`../../zones.json`)
	second := makeRequest(`../../zones.json`)
	if first.Code != http.StatusOK || second.Code != first.Code || second.Body.String() != first.Body.String() || calls != 1 || !strings.Contains(first.Body.String(), `"Name":"zones.json"`) {
		test.Fatalf("multipart replay = %d %q; %d %q; steps=%d", first.Code, first.Body, second.Code, second.Body, calls)
	}
	var missing strings.Builder
	writer := multipart.NewWriter(&missing)
	if _, err := writer.CreateFormField("description"); err != nil {
		test.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		test.Fatal(err)
	}
	request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/cities/lisbon/upload", strings.NewReader(missing.String()))
	request.Header.Set("Authorization", "Bearer writer")
	request.Header.Set("Idempotency-Key", "missing-file")
	request.Header.Set("Content-Type", writer.FormDataContentType())
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		test.Fatalf("missing file field status=%d, body=%s", response.Code, response.Body)
	}
}

func TestReadFilesAfterReadOnlySteps(test *testing.T) {
	ctx := test.Context()
	pool := storetest.New(test)
	database := postgres.New(pool)
	storage := fake.NewFiles("reports", "other")
	test.Cleanup(func() { _ = storage.Close() })
	const name = "central.txt"
	if _, err := storage.Save(platform.WithFileTenant(ctx, "lisbon"), "reports", name, strings.NewReader("daily report"), platform.FileInfo{}, platform.SaveOptions{}); err != nil {
		test.Fatal(err)
	}
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		row := tables.Tariff{ID: "central", Name: name, Status: "draft"}
		row.UpdatedAt.Time, row.UpdatedAt.Valid = time.Now(), true
		_, err := tables.Tariffs.Put(ctx, tx, row, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}

	type answer struct {
		Name string `json:"-"`
		Text string `json:"text,omitempty"`
		URL  string `json:"url,omitempty"`
	}
	deps := platform.Dependencies{Store: database, Files: storage, Logger: &fake.Logger{}, Clock: fake.NewClock(),
		Tokens: fake.Tokens{"reader": {Grants: map[string][]string{"lisbon": {"read"}, "porto": {"read"}}}}}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		endpoint := Endpoint[struct{}, struct{}, answer]{
			Name: "report", Route: "GET /{city}/report", Tenant: TenantSource{From: "path", Param: "city"}, Permission: "read",
			ReadOnly: true, Files: []string{"reports"},
			Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(context.Context, Env, struct{}, struct{}) (answer, error) { return answer{}, nil },
			ReadFiles: func(ctx context.Context, files platform.ReadFiles, _ struct{}, out *answer) error {
				if _, writable := files.(platform.Files); writable || pool.Stat().AcquiredConns() != 0 {
					test.Error("file hook has write access or an open connection")
				}
				if _, err := files.Info(ctx, "other", name); !errors.Is(err, platform.ErrRejected) {
					test.Errorf("undeclared bucket: %v", err)
				}
				reader, _, err := files.Open(platform.WithFileTenant(ctx, "porto"), "reports", name)
				if err != nil {
					return err
				}
				body, readErr := io.ReadAll(reader)
				out.Text = string(body)
				return errors.Join(readErr, reader.Close())
			},
		}
		if err := Serve(runtime, service, endpoint); err != nil {
			return err
		}
		endpoint.Name, endpoint.Route = "link", "GET /{city}/link"
		endpoint.Steps = func(ctx context.Context, env Env, _, _ struct{}) (answer, error) {
			row, err := tables.Tariffs.Get(ctx, env.Tx, "central")
			return answer{Name: row.Name}, err
		}
		endpoint.ReadFiles = func(ctx context.Context, files platform.ReadFiles, _ struct{}, out *answer) error {
			if pool.Stat().AcquiredConns() != 0 {
				test.Error("database connection held during signing")
			}
			if _, err := files.SignedURL(ctx, "other", out.Name, time.Minute); !errors.Is(err, platform.ErrRejected) {
				test.Errorf("signed undeclared bucket: %v", err)
			}
			link, err := files.SignedURL(platform.WithFileTenant(ctx, "porto"), "reports", out.Name, time.Minute)
			out.URL = link
			return err
		}
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	get := func(path string, status int) answer {
		test.Helper()
		request := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		request.Header.Set("Authorization", "Bearer reader")
		reply := httptest.NewRecorder()
		service.HTTP.ServeHTTP(reply, request)
		var result answer
		if reply.Code != status || json.Unmarshal(reply.Body.Bytes(), &result) != nil {
			test.Fatalf("%s: %d %s", path, reply.Code, reply.Body.String())
		}
		return result
	}
	if got := get("/lisbon/report", http.StatusOK); got.Text != "daily report" {
		test.Fatalf("report: %+v", got)
	}
	link, err := url.Parse(get("/lisbon/link", http.StatusOK).URL)
	if err != nil || link.Query().Get("obj") != "lisbon/"+name || link.Query().Get("signature") == "" {
		test.Fatalf("missing scoped download link: %v", err)
	}
	get("/porto/report", http.StatusNotFound)
	get("/porto/link", http.StatusNotFound)
}
