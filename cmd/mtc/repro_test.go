package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform/repro"
)

func TestReproCommands(t *testing.T) {
	bundle := repro.Bundle{Version: 1, Method: "GET", Path: "/items", Response: repro.HTTPResponse{Status: http.StatusOK, Body: json.RawMessage(`{"ok":true}`)}}
	path := filepath.Join(t.TempDir(), "bundle.json")
	if err := repro.SaveBundle(path, bundle); err != nil {
		t.Fatal(err)
	}
	if err := runReproTS([]string{path}, &bytes.Buffer{}); err == nil {
		t.Fatal("accepted unsanitized bundle")
	}
	if err := runReproServe([]string{path}, "127.0.0.1:0", &bytes.Buffer{}); err == nil {
		t.Fatal("served unsanitized bundle")
	}
	bundle.Sanitized = true
	if err := repro.SaveBundle(path, bundle); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runReproTS([]string{path}, &out); err != nil || !strings.Contains(out.String(), "createReproFetch") {
		t.Fatalf("fixture: %v", err)
	}
	bundles, err := loadReproBundles([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := repro.NewMockHandler(bundles...)
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/items", nil))
	if response.Code != http.StatusOK || !json.Valid(response.Body.Bytes()) || !strings.Contains(response.Body.String(), `"ok": true`) {
		t.Fatalf("response: %d %s", response.Code, response.Body)
	}
	if err := runReproTS(nil, &out); err == nil {
		t.Fatal("accepted no bundles")
	}
}

func TestReproSQL(t *testing.T) {
	bundle := repro.Bundle{Version: 1, Method: "GET", Path: "/", Sanitized: true, Tables: map[string][]map[string]any{"child": {{"id": 2}}, "parent": {{"id": 1}}}}
	path := filepath.Join(t.TempDir(), "bundle.json")
	if err := repro.SaveBundle(path, bundle); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runReproSQL([]string{path}, "parent, child", true, &out); err != nil {
		t.Fatal(err)
	}
	want := "BEGIN;\nINSERT INTO \"parent\" (\"id\") VALUES (1) ON CONFLICT DO NOTHING;\nINSERT INTO \"child\" (\"id\") VALUES (2) ON CONFLICT DO NOTHING;\nCOMMIT;\n"
	if out.String() != want {
		t.Fatalf("unexpected SQL: %s", out.String())
	}
	if err := runReproSQL(nil, "", true, &out); err == nil {
		t.Fatal("accepted no bundles")
	}
}
