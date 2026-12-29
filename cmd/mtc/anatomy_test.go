package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAnatomyWriters(t *testing.T) {
	model := AnatomyModel{Version: 1, Service: "example</script>"}
	var html bytes.Buffer
	if err := writeAnatomyHTML(&html, model); err != nil {
		t.Fatal(err)
	}
	const start = `<script type="application/json" id="mtc-anatomy-data">`
	_, data, ok := strings.Cut(html.String(), start)
	if !ok {
		t.Fatal("anatomy data script missing")
	}
	data, _, ok = strings.Cut(data, "</script>")
	if !ok || !json.Valid([]byte(strings.TrimSpace(data))) {
		t.Fatal("invalid embedded JSON")
	}
	if strings.Contains(html.String(), "__MTC_ANATOMY_JSON__") {
		t.Fatal("placeholder not replaced")
	}
	var output bytes.Buffer
	if err := writeAnatomyJSON(&output, model); err != nil {
		t.Fatal(err)
	}
	var decoded AnatomyModel
	if err := json.Unmarshal(output.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Service != model.Service {
		t.Fatalf("service = %q", decoded.Service)
	}
}

func TestAnatomySchemaWithoutMigrations(t *testing.T) {
	tables, _, err := anatomySchema(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 0 {
		t.Fatalf("got %d tables", len(tables))
	}
}

func TestBuildAnatomyOnParking(t *testing.T) {
	parkingRoot := filepath.Join("..", "..", "examples", "parking")
	featuresDir := filepath.Join(parkingRoot, "features")

	first, err := buildAnatomy(parkingRoot, featuresDir)
	if err != nil {
		t.Fatalf("buildAnatomy: %v", err)
	}
	if first.Version != 1 || first.Fingerprint == "" {
		t.Fatalf("unexpected header: v=%d fp=%q", first.Version, first.Fingerprint)
	}
	if len(first.Tables) < 5 || len(first.Features) < 20 || len(first.Edges) < 20 || len(first.Schemas) < 10 {
		t.Fatalf("expected rich parking anatomy, got tables=%d features=%d edges=%d schemas=%d",
			len(first.Tables), len(first.Features), len(first.Edges), len(first.Schemas))
	}

	var html1, html2 bytes.Buffer
	if writeErr := writeAnatomyHTML(&html1, first); writeErr != nil {
		t.Fatalf("writeAnatomyHTML 1: %v", writeErr)
	}
	second, err := buildAnatomy(parkingRoot, featuresDir)
	if err != nil {
		t.Fatalf("buildAnatomy 2: %v", err)
	}
	if writeErr := writeAnatomyHTML(&html2, second); writeErr != nil {
		t.Fatalf("writeAnatomyHTML 2: %v", writeErr)
	}
	if !bytes.Equal(html1.Bytes(), html2.Bytes()) {
		t.Fatal("anatomy HTML output is not byte-identical across repeated runs")
	}
	if strings.Contains(html1.String(), "__MTC_ANATOMY_JSON__") {
		t.Fatal("placeholder was not replaced in anatomy HTML")
	}
}

func TestBuildAnatomyWithoutMigrations(t *testing.T) {
	dir := t.TempDir()
	featDir := filepath.Join(dir, "features", "ping")
	if err := os.MkdirAll(featDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(featDir, "feature.json"), []byte(`{"route":"GET /ping","readonly":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	model, err := buildAnatomy(dir, filepath.Join(dir, "features"))
	if err != nil {
		t.Fatalf("buildAnatomy without migrations: %v", err)
	}
	if len(model.Features) != 1 || model.Features[0].Name != "ping" {
		t.Fatalf("unexpected features: %+v", model.Features)
	}
}
