package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestPromptCachePrefixDeterminism(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"go.mod":                          "module example.test/cache\n\ngo 1.26\n",
		"features/route/contracts.go":     "package route\ntype Input struct { ID string }\ntype Output struct { Name string }\n",
		"store/migrations/001.sql":        "-- +goose Up\nCREATE TABLE example (id text);\n-- +goose Down\nDROP TABLE example;\n",
		"features/route/feature.json":     `{"route":"GET /items","permission":"read"}`,
		"features/consume/feature.json":   `{"kind":"consumer","topic":"events"}`,
		"features/view/feature.json":      `{"kind":"projection","topic":"events","view":"items"}`,
		"journeys/example/1/journey.json": `{"id":"example","version":"1","initial":"start","bindings":{"route":{"kind":"http"}},"steps":[{"id":"start","exits":[{"via":"missing","outcome":"done","to":"end"}]}],"terminals":{"end":"done"}}`,
	}
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	binary := filepath.Join(t.TempDir(), "mtc")
	// The binary path is created inside the test directory.
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, ".") // #nosec G204
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, output)
	}
	timestamp := regexp.MustCompile(`\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}:\d{2}`)
	check := func(t *testing.T, name string, first, next []byte) {
		t.Helper()
		if len(next) == 0 {
			t.Fatalf("%s: empty output", name)
		}
		if bytes.Contains(next, []byte(root)) {
			t.Fatalf("%s: output contains the fixture root", name)
		}
		if timestamp.Match(next[:min(len(next), 256)]) {
			t.Fatalf("%s: timestamp at start of output", name)
		}
		if first != nil && !bytes.Equal(first, next) {
			t.Fatalf("%s: output changed between runs\nFirst:\n%s\nNext:\n%s", name, first, next)
		}
	}
	for _, flag := range []string{"-slots", "-audit", "-audit-json", "-openapi", "-anatomy-json", "-journeys-json", "-journey-audit", "-ts-client", "-init-agent"} {
		t.Run(flag, func(t *testing.T) {
			var first []byte
			generated := map[string][]byte{}
			for range 5 {
				args := []string{flag}
				if flag == "-init-agent" {
					args = append(args, "-force")
				}
				cmd := exec.CommandContext(t.Context(), binary, args...) // #nosec G204 -- fixed test flags and binary
				cmd.Dir = root
				output, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("%s: %v: %s", flag, err, output)
				}
				check(t, flag, first, output)
				first = output
				if flag == "-init-agent" {
					for _, name := range []string{"AGENTS.md", ".mcp.json"} {
						data, err := os.ReadFile(filepath.Join(root, name)) // #nosec G304 -- fixed fixture names
						if err != nil {
							t.Fatal(err)
						}
						check(t, name, generated[name], data)
						generated[name] = data
					}
				}
			}
		})
	}
	requests := []string{
		`{"method":"tools/list"}`,
		`{"method":"resources/list"}`,
		`{"method":"resources/read","params":{"uri":"mtc://journeys"}}`,
		`{"method":"resources/read","params":{"uri":"mtc://audit"}}`,
		`{"method":"resources/read","params":{"uri":"mtc://forensics"}}`,
		`{"method":"tools/call","params":{"name":"mtc_slots"}}`,
		`{"method":"tools/call","params":{"name":"mtc_audit"}}`,
		`{"method":"tools/call","params":{"name":"mtc_journeys"}}`,
		`{"method":"tools/call","params":{"name":"mtc_journey_audit"}}`,
		`{"method":"tools/call","params":{"name":"mtc_lint_migrations"}}`,
		`{"method":"tools/call","params":{"name":"mtc_forensics"}}`,
		`{"method":"tools/call","params":{"name":"mtc_blast_radius","arguments":{"target":"route","hops":2}}}`,
	}
	var input strings.Builder
	for range 5 {
		for i, raw := range requests {
			var request map[string]any
			if err := json.Unmarshal([]byte(raw), &request); err != nil {
				t.Fatal(err)
			}
			request["jsonrpc"], request["id"] = "2.0", i+1
			data, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			input.Write(data)
			input.WriteByte('\n')
		}
	}
	// Use one server process so map iteration is exercised across requests.
	cmd := exec.CommandContext(t.Context(), binary, "-mcp") // #nosec G204 -- test binary
	cmd.Dir, cmd.Stdin = root, strings.NewReader(input.String())
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(output), []byte("\n"))
	if len(lines) != 5*len(requests) {
		t.Fatalf("got %d MCP responses", len(lines))
	}
	for i, line := range lines {
		var response struct {
			Error  any `json:"error"`
			Result struct {
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		if err := json.Unmarshal(line, &response); err != nil || response.Error != nil || response.Result.IsError {
			t.Fatalf("MCP response: %s (%v)", line, err)
		}
		check(t, "MCP "+requests[i%len(requests)], lines[i%len(requests)], line)
	}
}

func TestPromptCacheFindingOrder(t *testing.T) {
	var first []byte
	for range 100 {
		tables := map[string]*AnatomyTable{
			"parent": {ID: "t:parent"},
			"alpha":  {ID: "t:alpha", Name: "alpha", Guarded: []string{"guard"}, FKs: []AnatomyFK{{To: "parent", OnDelete: "CASCADE"}}},
			"beta":   {ID: "t:beta", Name: "beta", Guarded: []string{"guard"}, FKs: []AnatomyFK{{To: "parent", OnDelete: "CASCADE"}}},
		}
		features := map[string]*AnatomyFeature{"f:delete": {Name: "delete"}}
		edges := []AnatomyEdge{{Kind: "table", From: "f:delete", To: "t:parent", Ops: []string{"delete"}}}
		locks := map[string][]string{"f:a": {"a", "b"}, "f:b": {"a", "b"}, "f:c": {"b", "a"}, "f:d": {"b", "a"}}
		data, err := json.Marshal(computeContentionAndFindings(tables, features, edges, nil, locks, nil))
		if err != nil {
			t.Fatal(err)
		}
		if first != nil && !bytes.Equal(first, data) {
			t.Fatalf("findings changed: %s\n%s", first, data)
		}
		first = data
	}
	if !bytes.Contains(first, []byte("CASCADE_INTO_GUARDED")) || !bytes.Contains(first, []byte("DEADLOCK_40P01_CYCLE")) {
		t.Fatalf("fixture missed findings: %s", first)
	}
}

func TestPromptCacheErrorOrder(t *testing.T) {
	for range 100 {
		_, err := mcpCall(".", ".", "mtc_slots", json.RawMessage(`{"z":1,"a":1}`))
		if err == nil || err.Error() != `unknown argument "a"` {
			t.Fatalf("unexpected argument error: %v", err)
		}
		f := Feature{Calls: map[string]Policy{"z": {Attempts: -1}, "a": {Attempts: -1}}}
		problems := strings.Join(f.check(nil, nil), "\n")
		if !strings.Contains(problems, "calls.a:") || strings.Index(problems, "calls.a:") > strings.Index(problems, "calls.z:") {
			t.Fatalf("unstable validation errors: %s", problems)
		}
	}
}

func TestTrustedBasePromptCachePaths(t *testing.T) {
	var previous []byte
	for range 2 {
		root := t.TempDir()
		dir := filepath.Join(root, "features", "route")
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		for name, content := range map[string]string{
			filepath.Join(root, "go.mod"):      "module example.test/cache\n\ngo 1.26\n",
			filepath.Join(dir, "feature.json"): `{"auth":{"kind":"none"}}`,
			filepath.Join(dir, "contracts.go"): "package route\nimport \"time\"\nfunc Apply() { time.Sleep(1) }\n",
		} {
			if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		report, _, err := buildAuditReport(root, filepath.Join(root, "features"))
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(report.TrustedBase)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(root)) || len(report.TrustedBase) == 0 {
			t.Fatalf("invalid ledger paths: %s", data)
		}
		if previous != nil && !bytes.Equal(previous, data) {
			t.Fatalf("ledger differs: %s != %s", previous, data)
		}
		previous = data
	}
}
