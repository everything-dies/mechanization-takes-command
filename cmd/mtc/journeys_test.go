package main

import (
	"bytes"
	"encoding/json"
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

func TestAnatomyJourneysAndDiff(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"go.mod":                      "module example.test/journey\n\ngo 1.26\n",
		"features/route/feature.json": `{"route":"GET /items","permission":"read"}`,
	}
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
	absent, err := buildAnatomy(root, features)
	if err != nil {
		t.Fatal(err)
	}
	var before bytes.Buffer
	if err = writeAnatomyJSON(&before, absent); err != nil {
		t.Fatal(err)
	}
	legacy, err := os.ReadFile("testdata/anatomy-no-journeys.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before.Bytes(), legacy) {
		t.Fatalf("anatomy differs from pre-journey output:\n%s", before.String())
	}
	if err = os.MkdirAll(filepath.Join(root, "journeys"), 0750); err != nil {
		t.Fatal(err)
	}
	empty, err := buildAnatomy(root, features)
	if err != nil {
		t.Fatal(err)
	}
	var after bytes.Buffer
	if err = writeAnatomyJSON(&after, empty); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before.Bytes(), after.Bytes()) || absent.Journeys != nil || absent.JourneyReport != nil || absent.Features[0].Journeys != nil || bytes.Contains(before.Bytes(), []byte(`"journeys"`)) {
		t.Fatalf("non-adopter output changed:\n%s\n%s", before.String(), after.String())
	}
	source := `{"id":"example","version":"1","initial":"start","bindings":{"route":{"kind":"saga"}},"steps":[{"id":"start","exits":[{"via":"route","outcome":"recover","to":"end"},{"via":"missing","outcome":"done","to":"end"}]}],"terminals":{"end":"done"}}`
	path := filepath.Join(root, "journeys/example/1/journey.json")
	if err = os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	base, err := buildAnatomy(root, features)
	if err != nil {
		t.Fatal(err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relativeRoot, err := filepath.Rel(wd, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = buildAnatomy(relativeRoot, filepath.Join(relativeRoot, "features")); err != nil {
		t.Fatalf("relative root: %v", err)
	}
	if len(base.Journeys) != 1 || base.JourneyReport == nil || len(base.Features[0].Journeys) != 1 || base.Features[0].Journeys[0] != "example@1" {
		t.Fatalf("model: %+v", base)
	}
	found, targeted := false, false
	for _, f := range base.Findings {
		if f.Category == "journey" && f.Code == "J001" && f.Severity == "HIGH" && len(f.Targets) == 0 {
			found = true
		}
		if f.Category == "journey" && f.Feature == "route" && len(f.Targets) == 1 && f.Targets[0] == "f:route" {
			targeted = true
		}
	}
	if !found || !targeted {
		t.Fatalf("journey finding missing: %+v", base.Findings)
	}
	source = strings.Replace(source, `{"via":"route","outcome":"recover","to":"end"},`, "", 1)
	if err = os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	head, err := buildAnatomy(root, features)
	if err != nil {
		t.Fatal(err)
	}
	// Exercise the serialized snapshots used by the CLI.
	var snapshots [2]AnatomyModel
	for i, model := range []AnatomyModel{base, head} {
		var b bytes.Buffer
		if err = writeAnatomyJSON(&b, model); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(b.Bytes(), &snapshots[i]); err != nil {
			t.Fatal(err)
		}
	}
	diff := diffAnatomy(snapshots[0], snapshots[1])
	if diff.Journeys == nil || diff.Summary.NewBySeverity["HIGH"] == 0 {
		t.Fatalf("diff: %+v", diff)
	}
	failures, err := exceedsFailThreshold(diff, "HIGH")
	if err != nil || len(failures) == 0 || failures[0].Code != "J006" {
		t.Fatalf("threshold: %+v %v", failures, err)
	}
	var markdown bytes.Buffer
	if err = writeAnatomyDiffMarkdown(&markdown, diff); err != nil || !strings.Contains(markdown.String(), "## Journeys") || !strings.Contains(markdown.String(), "J006") {
		t.Fatalf("markdown: %s %v", markdown.String(), err)
	}
}
