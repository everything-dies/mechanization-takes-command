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
	"regexp"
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

func TestSanitizeUUIDReferences(t *testing.T) {
	tenant := "AAAAAAAA-1111-2222-3333-444444444444"
	id := "bbbbbbbb-1111-2222-3333-444444444444"
	b := Bundle{Version: 1, Method: "GET", Path: "/v1/cases/" + id + "/escalate",
		Request:      HTTPMessage{Body: json.RawMessage(fmt.Sprintf(`{"tenant_id":%q,"case_id":%q}`, tenant, id))},
		Response:     HTTPResponse{Body: json.RawMessage(fmt.Sprintf(`{"case_id":%q}`, id))},
		ServiceCalls: []ServiceCall{{Request: json.RawMessage(fmt.Sprintf(`{"tenant_id":%q}`, tenant))}},
		FlowState:    json.RawMessage(fmt.Sprintf(`{"case_id":%q}`, id)),
		Query:        map[string]string{"case_id": id},
		Tables: map[string][]map[string]any{
			"tenants": {{"tenant_id": tenant}}, "cases": {{"tenant_id": tenant, "case_id": id}},
			"filings": {{"tenant_id": tenant, "case_id": id}},
		}}
	p := Policy{PseudonymizeClasses: []string{"id"}, FieldClasses: map[string]string{"tenant_id": "id", "case_id": "id"}}
	got, err := Sanitize(b, p)
	if err != nil {
		t.Fatal(err)
	}
	newTenant := obj(t, got.Request.Body)["tenant_id"].(string)
	newID := obj(t, got.Request.Body)["case_id"].(string)
	valid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if !valid.MatchString(newTenant) || !valid.MatchString(newID) || newTenant == newID {
		t.Fatalf("invalid pseudonyms %q %q", newTenant, newID)
	}
	for _, table := range []string{"tenants", "cases", "filings"} {
		if got.Tables[table][0]["tenant_id"] != newTenant {
			t.Fatal(table, got.Tables[table])
		}
		if table != "tenants" && got.Tables[table][0]["case_id"] != newID {
			t.Fatal(table, got.Tables[table])
		}
	}
	if obj(t, got.FlowState)["case_id"] != newID || obj(t, got.Response.Body)["case_id"] != newID ||
		obj(t, got.ServiceCalls[0].Request)["tenant_id"] != newTenant || got.Query["case_id"] != newID ||
		got.Path != "/v1/cases/"+newID+"/escalate" {
		t.Fatal(got)
	}
	second, err := Sanitize(b, p)
	if err != nil || obj(t, second.Request.Body)["case_id"] == newID {
		t.Fatal("salt reused", err)
	}
}

func TestWriteSQL(t *testing.T) {
	b := Bundle{Version: 1, Method: "GET", Path: "/", Sanitized: true, Tables: map[string][]map[string]any{
		"child":  {{"id": json.Number("12.5"), "parent": "O'Brien", "data": map[string]any{"key": "value"}, "empty": nil, "active": true}},
		"parent": {{"id": 1}},
	}}
	opts := SQLOptions{TableOrder: []string{"parent"}, OnConflictDoNothing: true, TenantSetting: "app.tenant_id", TenantValue: "a'b"}
	var first, second bytes.Buffer
	if err := WriteSQL(&first, b, opts); err != nil {
		t.Fatal(err)
	}
	if err := WriteSQL(&second, b, opts); err != nil || first.String() != second.String() {
		t.Fatal("not deterministic", err)
	}
	want := "BEGIN;\nSELECT set_config('app.tenant_id', 'a''b', true);\n" +
		"INSERT INTO \"parent\" (\"id\") VALUES (1) ON CONFLICT DO NOTHING;\n" +
		"INSERT INTO \"child\" (\"active\", \"data\", \"empty\", \"id\", \"parent\") VALUES (TRUE, '{\"key\":\"value\"}'::jsonb, NULL, 12.5, 'O''Brien') ON CONFLICT DO NOTHING;\nCOMMIT;\n"
	if first.String() != want {
		t.Fatalf("got %s", first.String())
	}
	for _, invalid := range []Bundle{
		{Version: 1, Method: "GET", Path: "/", Tables: b.Tables},
		{Version: 1, Method: "GET", Path: "/", Sanitized: true, Tables: map[string][]map[string]any{"x;DROP": {{"id": 1}}}},
		{Version: 1, Method: "GET", Path: "/", Sanitized: true, Tables: map[string][]map[string]any{"x": {{"id;DROP": 1}}}},
		{Version: 1, Method: "GET", Path: "/", Sanitized: true, Tables: map[string][]map[string]any{"x": {{"id": json.Number("1;DROP")}}}},
	} {
		var out bytes.Buffer
		if err := WriteSQL(&out, invalid, SQLOptions{}); err == nil || out.Len() != 0 {
			t.Fatal("accepted invalid bundle", invalid)
		}
	}
	if err := WriteSQL(io.Discard, b, SQLOptions{TenantSetting: "x');DROP"}); err == nil {
		t.Fatal("accepted invalid setting")
	}
}
