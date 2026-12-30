package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJourneyReportAndDiff(t *testing.T) {
	root := t.TempDir()
	report, js, err := buildJourneyReport(root, "features")
	if err != nil || len(js) != 0 || len(report.Diagnostics) != 0 {
		t.Fatalf("empty: %v %v", report, err)
	}
	path := filepath.Join(root, "journeys", "example", "1", "journey.json")
	if mkErr := os.MkdirAll(filepath.Dir(path), 0o750); mkErr != nil {
		t.Fatal(mkErr)
	}
	if mkErr := os.MkdirAll(filepath.Join(root, "features"), 0o750); mkErr != nil {
		t.Fatal(mkErr)
	}
	source := `{"id":"example","version":"1","initial":"start","bindings":{},"steps":[{"id":"start","exits":[{"via":"missing","outcome":"done","to":"end"}]}],"terminals":{"end":"done"}}`
	if writeErr := os.WriteFile(path, []byte(source), 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	report, js, err = buildJourneyReport(root, "features")
	if err != nil || len(report.Diagnostics) == 0 {
		t.Fatalf("audit: %v %v", report, err)
	}
	var snapshot bytes.Buffer
	if err = writeJourneysJSON(&snapshot, js, report); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "journeys.json")
	if err = os.WriteFile(file, snapshot.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte(strings.Replace(source, `"end":"done"`, `"other":"done"`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	code, err := runJourneyDiff([]string{file, root}, "json", "ERROR", &out)
	if err != nil || code != 2 || !strings.Contains(out.String(), "J006") {
		t.Fatalf("diff: %d %v %s", code, err, out.String())
	}
}

func TestJourneyDeliveryUsesConfiguredSink(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"journeys/sample/1/journey.json": `{"id":"sample","version":"1","initial":"a","bindings":{"source":{"kind":"saga"},"target":{"kind":"projection"}},"steps":[{"id":"a","exits":[{"via":"source","outcome":"next","to":"b"}]},{"id":"b","exits":[{"via":"target","outcome":"done","to":"end"}]}],"terminals":{"end":"done"},"deliveryClaims":[{"from":"source","to":"target","topic":"changed","required":true}]}`,
		"features/source/feature.json":   `{"kind":"saga","publish":{"changed":["events"]}}`,
		"features/target/feature.json":   `{"kind":"projection","topic":"changed"}`,
		"outbox/sinks.json":              `{"events":{"type":"broker","handle":"Events","attempts":1,"workers":1,"timeout":"1s","failures":1,"cooldown":"1s"}}`,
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
	report, _, err := buildJourneyReport(root, "features")
	if err != nil || len(report.Diagnostics) != 0 {
		t.Fatalf("configured: %+v %v", report.Diagnostics, err)
	}
	path := filepath.Join(root, "outbox/sinks.json")
	catalog := `{"wrong":{"type":"broker","handle":"Wrong","attempts":1,"workers":1,"timeout":"1s","failures":1,"cooldown":"1s","topics":["other"]},"events":{"type":"broker","handle":"Events","attempts":1,"workers":1,"timeout":"1s","failures":1,"cooldown":"1s","topics":["changed"]}}`
	if err = os.WriteFile(path, []byte(catalog), 0o600); err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(root, "features/source/feature.json")
	if err = os.WriteFile(path, []byte(`{"kind":"saga","publish":{"changed":["wrong","events"]}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	report, _, err = buildJourneyReport(root, "features")
	if err != nil || len(report.Diagnostics) != 0 {
		t.Fatalf("multiple routes: %+v %v", report.Diagnostics, err)
	}
	if err = os.WriteFile(path, []byte(`{"kind":"saga","publish":{"changed":["wrong"]}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	report, _, err = buildJourneyReport(root, "features")
	if err != nil || len(report.Diagnostics) != 1 || report.Diagnostics[0].Code != "J004" {
		t.Fatalf("wrong route: %+v %v", report.Diagnostics, err)
	}
	if writeErr := os.WriteFile(path, []byte(`{"kind":"saga","publish":{"changed":null}}`), 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	report, _, err = buildJourneyReport(root, "features")
	if err != nil || len(report.Diagnostics) != 1 || report.Diagnostics[0].Code != "J004" {
		t.Fatalf("null: %+v %v", report.Diagnostics, err)
	}
}
