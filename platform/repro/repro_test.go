package repro

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func sample() Bundle {
	return Bundle{Version: 1, TraceID: "trace", Method: "POST", Path: "/items", Feature: "sample", Request: HTTPMessage{Headers: map[string]string{"authorization": "secret-header", "Cookie": "secret-cookie", "X-Api-Key": "secret-key"}, Body: json.RawMessage(`{"user_id":"same-value","email":"a@b.test","status":"active","version":2,"event_code":"go","private_note":"hidden-text"}`)}, Response: HTTPResponse{Status: 201, Headers: map[string]string{"Content-Type": "application/json", "Set-Cookie": "secret-cookie"}, Body: json.RawMessage(`{"userId":"same-value"}`)}, ServiceCalls: []ServiceCall{{Request: json.RawMessage(`{"user_id":"same-value"}`), Response: json.RawMessage(`{"user_id":"same-value"}`)}}, FlowState: json.RawMessage(`{"user_id":"same-value"}`), Tables: map[string][]map[string]any{"items": {{"user_id": "same-value", "private_note": "hidden-text"}}}}
}
func testPolicy() Policy {
	return Policy{PseudonymizeClasses: []string{"pii"}, RedactClasses: []string{"restricted"}, FieldClasses: map[string]string{"user_id": "pii", "email": "pii", "private_note": "restricted"}}
}
func obj(t *testing.T, data json.RawMessage) map[string]any {
	t.Helper()
	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	return result
}
func clean(t *testing.T) Bundle {
	t.Helper()
	b, err := Sanitize(sample(), testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSanitize(t *testing.T) {
	original := sample()
	b, err := Sanitize(original, testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	req := obj(t, b.Request.Body)
	pseudo := req["user_id"]
	if !strings.HasPrefix(pseudo.(string), "pseudo_") || obj(t, b.Response.Body)["userId"] != pseudo || obj(t, b.ServiceCalls[0].Request)["user_id"] != pseudo || obj(t, b.ServiceCalls[0].Response)["user_id"] != pseudo || obj(t, b.FlowState)["user_id"] != pseudo || b.Tables["items"][0]["user_id"] != pseudo {
		t.Fatal("pseudonym mismatch", b)
	}
	if !strings.HasSuffix(req["email"].(string), "@example.invalid") || req["status"] != "active" || req["version"] != float64(2) || req["event_code"] != "go" || req["private_note"] != "<redacted:len=11>" {
		t.Fatal(req)
	}
	if original.Tables["items"][0]["user_id"] != "same-value" {
		t.Fatal("source mutated")
	}
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"same-value", "a@b.test", "hidden-text", "secret-header", "secret-cookie", "secret-key"} {
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("leaked %q", secret)
		}
	}
	b2 := clean(t)
	if obj(t, b2.Request.Body)["user_id"] == pseudo {
		t.Fatal("salt reused")
	}
	if !b.Sanitized || b.SanitizerVersion != "v1" {
		t.Fatal("missing sanitization marker")
	}
}

func TestMockHandler(t *testing.T) {
	if _, err := NewMockHandler(sample()); err == nil {
		t.Fatal("accepted unsanitized bundle")
	}
	first := clean(t)
	second := first
	second.TraceID = "next"
	second.Response.Status = 202
	second.Response.Body = json.RawMessage(`{"step":2}`)
	h, err := NewMockHandler(first, second)
	if err != nil {
		t.Fatal(err)
	}
	call := func(method, path string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, nil))
		return w
	}
	pre := call("OPTIONS", "/items")
	if pre.Code != 204 || pre.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal(pre)
	}
	inventory := call("GET", "/__mtc_repro")
	var entries []map[string]string
	if err := json.Unmarshal(inventory.Body.Bytes(), &entries); err != nil || len(entries) != 2 {
		t.Fatal(inventory.Body, err)
	}
	w := call("POST", "/items")
	if w.Code != 201 || w.Header().Get("X-Trace-Id") != first.TraceID || w.Header().Get("X-MTC-Repro") != "1" || w.Body.String() != string(first.Response.Body) {
		t.Fatal(w)
	}
	w = call("POST", "/items")
	if w.Code != 202 || w.Header().Get("X-Trace-Id") != "next" || w.Body.String() != string(second.Response.Body) {
		t.Fatal(w)
	}
	if w = call("POST", "/items"); w.Code != http.StatusNotFound || !json.Valid(w.Body.Bytes()) {
		t.Fatal(w)
	}
}

func TestFixture(t *testing.T) {
	var out bytes.Buffer
	if err := WriteTSFixture(&out, sample()); err == nil {
		t.Fatal("accepted unsanitized bundle")
	}
	b := clean(t)
	if err := WriteTSFixture(&out, b, b); err != nil {
		t.Fatal(err)
	}
	var out2 bytes.Buffer
	if err := WriteTSFixture(&out2, b, b); err != nil || out.String() != out2.String() {
		t.Fatal("fixture not deterministic", err)
	}
	if !strings.Contains(out.String(), "export function createReproFetch") || !strings.Contains(out.String(), "export const reproBundle") {
		t.Fatal("missing exports")
	}
	_, err := exec.LookPath("node")
	if err != nil {
		t.Log("node unavailable")
		return
	}
	version, err := exec.CommandContext(t.Context(), "node", "--version").Output()
	if err != nil {
		t.Fatal(err)
	}
	var major int
	if _, err = fmt.Sscanf(string(version), "v%d", &major); err != nil || major < 22 {
		t.Log("node 22 or later unavailable")
		return
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "fixture.ts")
	if writeErr := os.WriteFile(file, out.Bytes(), 0600); writeErr != nil {
		t.Fatal(writeErr)
	}
	script := `import { createReproFetch } from './fixture.ts'; const f = createReproFetch(); const a = await f('http://localhost/items', {method:'POST'}); if (a.status !== 201 || a.headers.get('x-mtc-repro') !== '1' || !(await a.json()).userId) throw Error('replay failed'); const b = await f('http://localhost/items', {method:'POST'}); if (b.status !== 201) throw Error('sequence failed'); if ((await f('http://localhost/items', {method:'POST'})).status !== 404) throw Error('exhaustion failed');`
	runner := filepath.Join(dir, "run.mjs")
	if writeErr := os.WriteFile(runner, []byte(script), 0600); writeErr != nil {
		t.Fatal(writeErr)
	}
	nodeCmd := exec.CommandContext(t.Context(), "node", "run.mjs")
	nodeCmd.Dir = dir
	output, err := nodeCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v: %s", err, output)
	}
	if _, lookErr := exec.LookPath("tsc"); lookErr == nil {
		tscCmd := exec.CommandContext(t.Context(), "tsc", "--strict", "--noEmit", "--target", "es2022", "--lib", "es2022,dom", "fixture.ts")
		tscCmd.Dir = dir
		output, err := tscCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("tsc: %v: %s", err, output)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	b := clean(t)
	path := filepath.Join(t.TempDir(), "bundle.json")
	if err := SaveBundle(path, b); err != nil {
		t.Fatal(err)
	}
	got, err := LoadBundle(path)
	if err != nil {
		t.Fatal(err)
	}
	a, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	z, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, z) {
		t.Fatal("round trip changed bundle")
	}
}

func TestInvalidJSON(t *testing.T) {
	b := sample()
	b.Request.Body = json.RawMessage(`{`)
	if _, err := Sanitize(b, testPolicy()); err == nil {
		t.Fatal("invalid JSON accepted")
	}
	if err := WriteTSFixture(io.Discard, Bundle{Version: 1, Method: "GET", Path: "/", Sanitized: true, Response: HTTPResponse{Body: json.RawMessage(`{`)}}); err == nil {
		t.Fatal("invalid fixture JSON accepted")
	}
}
