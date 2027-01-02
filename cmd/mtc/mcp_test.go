package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMCP(t *testing.T) {
	root := "../../examples/parking"
	features := filepath.Join(root, "features")
	dir := t.TempDir()
	base := filepath.Join(dir, "base.json")
	head := filepath.Join(dir, "head.json")
	for _, path := range []string{base, head} {
		if err := os.WriteFile(path, []byte(`{"v":1,"service":"parking"}`), 0600); err != nil {
			t.Fatal(err)
		}
	}
	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mtc_audit"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"mtc_lint_migrations"}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"mtc_blast_radius","arguments":{"target":"tariffs","hops":2}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"mtc_blast_radius","arguments":{"target":"approve-tariff"}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"mtc_blast_radius","arguments":{"target":"missing"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"mtc_forensics","arguments":{"severity":"HIGH","limit":2}}}`,
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"mtc_slots"}}`,
		fmt.Sprintf(`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"mtc_anatomy_diff","arguments":{"base":%q,"head":%q,"failOn":"HIGH"}}}`, base, head),
		`{"jsonrpc":"2.0","id":12,"method":"resources/list"}`,
		`{"jsonrpc":"2.0","id":13,"method":"resources/read","params":{"uri":"mtc://audit"}}`,
		`{"jsonrpc":"2.0","id":14,"method":"resources/read","params":{"uri":"mtc://forensics"}}`,
		`{`, `{"jsonrpc":"2.0","id":15,"method":"unknown"}`,
	}
	var out bytes.Buffer
	if err := serveMCP(root, features, strings.NewReader(strings.Join(requests, "\n")+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 16 {
		t.Fatalf("got %d responses", len(lines))
	}
	responses := map[int]map[string]any{}
	for _, line := range lines {
		var response map[string]any
		if err := json.Unmarshal([]byte(line), &response); err != nil {
			t.Fatal(err)
		}
		if id, ok := response["id"].(float64); ok {
			responses[int(id)] = response
		} else if response["error"].(map[string]any)["code"] != float64(-32700) {
			t.Fatalf("bad parse error: %v", response)
		}
	}
	if responses[1]["result"].(map[string]any)["protocolVersion"] != "2024-11-05" {
		t.Fatal(responses[1])
	}
	if responses[15]["error"].(map[string]any)["code"] != float64(-32601) {
		t.Fatal(responses[15])
	}
	tools := responses[3]["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 10 {
		t.Fatal(tools)
	}
	names := map[string]bool{}
	for _, item := range tools {
		tool := item.(map[string]any)
		names[tool["name"].(string)] = true
		if tool["inputSchema"].(map[string]any)["type"] != "object" {
			t.Fatal(tool)
		}
	}
	for _, name := range []string{"mtc_journeys", "mtc_journey_audit", "mtc_journey_diff", "mtc_audit", "mtc_lint_migrations", "mtc_blast_radius", "mtc_forensics", "mtc_slots", "mtc_anatomy_diff"} {
		if !names[name] {
			t.Fatal(name)
		}
	}
	for id := 4; id <= 11; id++ {
		result := responses[id]["result"].(map[string]any)
		if result["isError"] != (id == 8) {
			t.Fatalf("tool %d: %v", id, result)
		}
		if id != 8 {
			var v any
			text := result["content"].([]any)[0].(map[string]any)["text"].(string)
			if err := json.Unmarshal([]byte(text), &v); err != nil {
				t.Fatalf("tool %d: %v", id, err)
			}
			if id == 11 && v.(map[string]any)["markdown"] == "" {
				t.Fatal(v)
			}
		}
	}
	if len(responses[12]["result"].(map[string]any)["resources"].([]any)) != 4 {
		t.Fatal(responses[12])
	}
	for _, id := range []int{13, 14} {
		content := responses[id]["result"].(map[string]any)["contents"].([]any)[0].(map[string]any)
		if !json.Valid([]byte(content["text"].(string))) {
			t.Fatal(content)
		}
	}
}

func TestMCPValidation(t *testing.T) {
	for _, tc := range []struct{ name, args string }{
		{"mtc_blast_radius", `{"target":"x","hops":3}`}, {"mtc_forensics", `{"severity":"LOW"}`}, {"mtc_forensics", `{"limit":-1}`}, {"mtc_slots", `{"paths":null}`}, {"mtc_anatomy_diff", `{}`}, {"missing", `{}`},
	} {
		if _, err := mcpCall(".", ".", tc.name, json.RawMessage(tc.args)); err == nil {
			t.Errorf("%s %s accepted", tc.name, tc.args)
		}
	}
}

func TestMCPBlastGraph(t *testing.T) {
	model := AnatomyModel{
		Tables:   []AnatomyTable{{ID: "t:a", Name: "a", File: "migration.sql", Line: 3, Heat: 5, RLS: true}, {ID: "t:b", Name: "b"}},
		Features: []AnatomyFeature{{ID: "f:x", Name: "x"}},
		Edges:    []AnatomyEdge{{From: "f:x", To: "t:a"}, {From: "f:x", To: "t:b"}},
		Findings: []AnatomyFinding{{Severity: "HIGH", Targets: []string{"t:b"}}},
	}
	result, err := mcpBlast(model, "a", 2)
	if err != nil {
		t.Fatal(err)
	}
	graph := result.(map[string]any)
	if graph["node"].(AnatomyTable).File != "migration.sql" || len(graph["neighbors"].([]any)) != 2 || len(graph["edges"].([]AnatomyEdge)) != 2 || len(graph["findings"].([]AnatomyFinding)) != 1 {
		t.Fatal(graph)
	}
	result, err = mcpBlast(model, "t:a", 1)
	if err != nil {
		t.Fatal(err)
	}
	graph = result.(map[string]any)
	if len(graph["neighbors"].([]any)) != 1 || len(graph["findings"].([]AnatomyFinding)) != 0 {
		t.Fatal(graph)
	}
}

func TestMCPJourneys(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"mtc_journeys", "mtc_journey_audit"} {
		result, err := mcpCall(root, "features", name, nil)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(result)
		if err != nil || !json.Valid(data) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	result, rpcErr := mcpDispatch(root, "features", "resources/read", json.RawMessage(`{"uri":"mtc://journeys"}`))
	if rpcErr != nil || result == nil {
		t.Fatalf("resource: %v", rpcErr)
	}
}

func TestMCPJourneyBlastAndDiff(t *testing.T) {
	root := t.TempDir()
	source := `{"id":"example","version":"1","initial":"start","bindings":{"route":{"kind":"http"}},"steps":[{"id":"start","exits":[{"via":"route","outcome":"recover","to":"end"}]}],"terminals":{"end":"done"}}`
	files := map[string]string{"go.mod": "module example.test/journey\n\ngo 1.26\n", "features/route/feature.json": `{"route":"GET /items","permission":"read"}`, "journeys/example/1/journey.json": source}
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	features := filepath.Join(root, "features")
	result, err := mcpCall(root, features, "mtc_blast_radius", json.RawMessage(`{"target":"route"}`))
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(result.(map[string]any)["journeys"])
	if err != nil {
		t.Fatal(err)
	}
	expected := `[{"bindings":["route"],"id":"example","sourcePath":"journeys/example/1/journey.json","steps":["start"],"version":"1"}]`
	if string(data) != expected {
		t.Fatalf("journeys: %s", data)
	}
	report, js, err := buildJourneyReport(root, features)
	if err != nil {
		t.Fatal(err)
	}
	var snapshot bytes.Buffer
	if err = writeJourneysJSON(&snapshot, js, report); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(root, "base.json")
	if err = os.WriteFile(base, snapshot.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	source = strings.Replace(source, `{"via":"route","outcome":"recover","to":"end"}`, "", 1)
	if err = os.WriteFile(filepath.Join(root, "journeys/example/1/journey.json"), []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	args, err := json.Marshal(map[string]string{"base": base, "head": root, "failOn": "ERROR"})
	if err != nil {
		t.Fatal(err)
	}
	result, err = mcpCall(root, features, "mtc_journey_diff", args)
	if err != nil {
		t.Fatal(err)
	}
	data, err = json.Marshal(result)
	if err != nil || !bytes.Contains(data, []byte(`"code":"J006"`)) || !bytes.Contains(data, []byte(`"exceeded":true`)) {
		t.Fatalf("diff: %s %v", data, err)
	}
}

func TestMCPWorkspaceSnapshotToolAndResource(t *testing.T) {
	root := "../../examples/parking"
	features := filepath.Join(root, "features")
	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"resources/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mtc_workspace_snapshot"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"mtc_workspace_snapshot"}}`,
		`{"jsonrpc":"2.0","id":6,"method":"resources/read","params":{"uri":"mtc://workspace/snapshot"}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"mtc_workspace_snapshot","arguments":{"maxFindings":1}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"mtc_workspace_snapshot","arguments":{"maxFindings":-1}}}`,
	}
	var out bytes.Buffer
	fmt.Println("start serveMCP")
	if err := serveMCP(root, features, strings.NewReader(strings.Join(requests, "\n")+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	fmt.Println("end serveMCP")
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != len(requests) {
		t.Fatalf("got %d responses, want %d", len(lines), len(requests))
	}
	responses := map[int]map[string]any{}
	for _, line := range lines {
		var res map[string]any
		if err := json.Unmarshal([]byte(line), &res); err != nil {
			t.Fatal(err)
		}
		id := int(res["id"].(float64))
		responses[id] = res
	}
	res1 := responses[1]["result"].(map[string]any)
	serverInfo := res1["serverInfo"].(map[string]any)
	if serverInfo["version"] != strings.TrimPrefix(cliVersion, "v") {
		t.Errorf("got version %v, want %s", serverInfo["version"], strings.TrimPrefix(cliVersion, "v"))
	}

	res2 := responses[2]["result"].(map[string]any)
	tools := res2["tools"].([]any)
	foundTool := false
	for _, v := range tools {
		tool := v.(map[string]any)
		if tool["name"] == "mtc_workspace_snapshot" {
			foundTool = true
		}
	}
	if !foundTool {
		t.Error("mtc_workspace_snapshot tool not found")
	}

	res3 := responses[3]["result"].(map[string]any)
	resources := res3["resources"].([]any)
	foundRes := false
	for _, v := range resources {
		res := v.(map[string]any)
		if res["uri"] == "mtc://workspace/snapshot" {
			foundRes = true
		}
	}
	if !foundRes {
		t.Error("mtc://workspace/snapshot resource not found")
	}

	res4 := responses[4]["result"].(map[string]any)
	res5 := responses[5]["result"].(map[string]any)

	text4 := res4["content"].([]any)[0].(map[string]any)["text"].(string)
	text5 := res5["content"].([]any)[0].(map[string]any)["text"].(string)
	if text4 != text5 {
		t.Error("consecutive tool calls returned different JSON")
	}

	res6 := responses[6]["result"].(map[string]any)
	text6 := res6["contents"].([]any)[0].(map[string]any)["text"].(string)
	if text4 != text6 {
		t.Error("resource read returned different JSON than tool call")
	}

	var snap workspaceSnapshot
	if err := json.Unmarshal([]byte(text4), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Module == "" {
		t.Error("expected module to be populated")
	}

	res7 := responses[7]["result"].(map[string]any)
	text7 := res7["content"].([]any)[0].(map[string]any)["text"].(string)
	var snap7 workspaceSnapshot
	if err := json.Unmarshal([]byte(text7), &snap7); err != nil {
		t.Fatal(err)
	}
	if len(snap7.OpenFindings) > 1 {
		t.Errorf("expected maxFindings=1 to cap openFindings, got %d", len(snap7.OpenFindings))
	}

	res8 := responses[8]
	if res8["error"] == nil {
		res8Result := res8["result"].(map[string]any)
		if res8Result["isError"] != true {
			t.Error("expected error for maxFindings < 0")
		}
	}
}
