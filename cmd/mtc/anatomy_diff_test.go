package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestDiffSnapshotsAndTraces(t *testing.T) {
	dir := t.TempDir()
	model := AnatomyModel{Service: "demo", Fingerprint: "abc"}
	for _, html := range []bool{false, true} {
		var b bytes.Buffer
		var err error
		if html {
			err = writeAnatomyHTML(&b, model)
		} else {
			err = writeAnatomyJSON(&b, model)
		}
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "snapshot")
		if err = os.WriteFile(path, b.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := loadAnatomySnapshot(path)
		if err != nil || !reflect.DeepEqual(got, model) {
			t.Fatalf("snapshot: %+v %v", got, err)
		}
	}
	path := filepath.Join(dir, "trace.json")
	if err := os.WriteFile(path, []byte(`{"resourceSpans":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	traces, err := loadAnatomyTraces("Live=" + path)
	if err != nil {
		t.Fatal(err)
	}
	model.SampleTraces = traces
	var b bytes.Buffer
	if err = writeAnatomyHTML(&b, model); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), `"sampleTraces":[{"label":"Live","otlp":{"resourceSpans":[]}}]`) {
		t.Fatal("trace not embedded")
	}
	if err = os.WriteFile(path, b.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := loadAnatomySnapshot(path)
	if err != nil || !reflect.DeepEqual(got, model) {
		t.Fatalf("trace round trip: %+v %v", got, err)
	}
}
func TestDiffAnatomy(t *testing.T) {
	base := AnatomyModel{Tables: []AnatomyTable{{ID: "t", Domain: "a", Heat: 1}, {ID: "removed"}}, Features: []AnatomyFeature{{ID: "f", Domain: "b", Kind: "http", Endpoints: []AnatomyEndpoint{{Method: "GET", Path: "/old"}}}, {ID: "gone"}}, Findings: []AnatomyFinding{{Severity: "INFO", Code: "old"}}}
	head := AnatomyModel{Tables: []AnatomyTable{{ID: "z"}, {ID: "t", Domain: "a", Heat: 4}, {ID: "a"}}, Features: []AnatomyFeature{{ID: "f", Domain: "b", Kind: "flow", Endpoints: []AnatomyEndpoint{{Method: "POST", Path: "/new"}}}, {ID: "new"}}, Edges: []AnatomyEdge{{From: "f", To: "t", Kind: "table", Ops: []string{"write"}}}, Findings: []AnatomyFinding{{Severity: "HIGH", Code: "new"}}}
	d := diffAnatomy(base, head)
	if len(d.Tables.Added) != 2 || d.Tables.Added[0].ID != "a" || len(d.Tables.Removed) != 1 || len(d.Tables.Changed) != 1 || d.Tables.Changed[0].HeadHeat != 4 || len(d.Features.Added) != 1 || len(d.Features.Removed) != 1 || len(d.Features.Changed) != 1 || !reflect.DeepEqual(d.Endpoints.Added, []string{"POST /new"}) || len(d.Endpoints.Removed) != 1 || len(d.Edges.Added) != 1 || !d.Edges.Added[0].CrossDomain || len(d.Findings.Added) != 1 || len(d.Findings.Resolved) != 1 {
		t.Fatalf("unexpected diff: %+v", d)
	}
	for _, tc := range []struct {
		s     string
		count int
	}{{"CRITICAL", 0}, {"HIGH", 1}, {"MEDIUM", 1}, {"INFO", 1}, {"", 0}} {
		got, err := exceedsFailThreshold(d, tc.s)
		if err != nil || len(got) != tc.count {
			t.Fatalf("%s: %v %v", tc.s, got, err)
		}
	}
	if _, err := exceedsFailThreshold(d, "bad"); err == nil {
		t.Fatal("invalid severity accepted")
	}
	var md, js bytes.Buffer
	if err := writeAnatomyDiffMarkdown(&md, d); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(md.String(), "POST /new") || !strings.Contains(md.String(), "[HIGH]") || !strings.Contains(md.String(), "1 → 4") {
		t.Fatal(md.String())
	}
	if err := writeAnatomyDiffJSON(&js, d); err != nil {
		t.Fatal(err)
	}
	if !json.Valid(js.Bytes()) || !strings.Contains(js.String(), "\n  \"summary\"") {
		t.Fatal(js.String())
	}
}

func TestDiffCommand(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "base.json")
	head := filepath.Join(dir, "head.json")
	if err := os.WriteFile(base, []byte(`{"findings":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(head, []byte(`{"findings":[{"severity":"HIGH","code":"new"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	code, err := runAnatomyDiff([]string{base, head}, "json", "HIGH", &out)
	if err != nil || code != 2 || !json.Valid(out.Bytes()) {
		t.Fatalf("code %d: %v: %s", code, err, out.String())
	}
	if _, err := runAnatomyDiff([]string{base, head}, "bad", "", &out); err == nil {
		t.Fatal("invalid format accepted")
	}
	if _, err := runAnatomyDiff([]string{base}, "md", "", &out); err == nil {
		t.Fatal("missing snapshot accepted")
	}
}
