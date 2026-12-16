package factory

import (
	"context"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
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
