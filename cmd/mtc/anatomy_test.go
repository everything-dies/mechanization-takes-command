package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestAnatomyWriters(t *testing.T) {
	model := AnatomyModel{Version: 1, Service: "example</script>", RepoURL: "https://example.com/repo/blob/main"}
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
	var embedded AnatomyModel
	if err := json.Unmarshal([]byte(data), &embedded); err != nil || embedded.RepoURL != model.RepoURL {
		t.Fatalf("embedded repo URL = %q, error = %v", embedded.RepoURL, err)
	}
	var output bytes.Buffer
	if err := writeAnatomyJSON(&output, model); err != nil {
		t.Fatal(err)
	}
	var decoded AnatomyModel
	if err := json.Unmarshal(output.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.RepoURL != model.RepoURL {
		t.Fatalf("repo URL = %q", decoded.RepoURL)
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

	sources := anatomyTableSources(parkingRoot)
	for _, table := range first.Tables {
		if source, ok := sources[table.Name]; ok && (table.File != source.File || table.Line != source.Line) {
			t.Fatalf("source for %s = %s:%d, want %+v", table.Name, table.File, table.Line, source)
		}
	}
	withRepo := first
	withRepo.RepoURL = "https://example.com/repo/blob/main"
	if withRepo.Fingerprint != first.Fingerprint || withRepo.Tables[0].Fingerprint != first.Tables[0].Fingerprint || withRepo.Features[0].Fingerprint != first.Features[0].Fingerprint {
		t.Fatal("repository URL changed structural fingerprints")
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

func TestAnatomyTableSources(t *testing.T) {
	sources := anatomyTableSources(filepath.Join("..", "..", "examples", "parking"))
	for name, want := range map[string]tableSourceLoc{
		"tariffs":      {File: "store/migrations/00012_parking.sql", Line: 5},
		"rate_bands":   {File: "store/migrations/00012_parking.sql", Line: 18},
		"zone_counts":  {File: "store/migrations/00018_spatial_limit.sql", Line: 33},
		"price_pilots": {File: "store/migrations/00021_time_and_sync.sql", Line: 4},
	} {
		if got := sources[name]; got != want {
			t.Errorf("%s: got %+v, want %+v", name, got, want)
		}
	}
}

func TestAnatomyTableSourcesStatements(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "store", "migrations")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	sql := "-- heading\n-- +goose Up\n-- CREATE TABLE decoy (id int);\nCREATE TABLE IF NOT EXISTS public.first (id int);\n\n/* CREATE TABLE decoy2 (id int); */\nCREATE TABLE second (id int);\n-- +goose Down\nCREATE TABLE ignored (id int);\n"
	if err := os.WriteFile(filepath.Join(dir, "001.sql"), []byte(sql), 0o600); err != nil {
		t.Fatal(err)
	}
	sources := anatomyTableSources(root)
	if sources["first"].Line != 4 || sources["second"].Line != 7 || len(sources) != 2 {
		t.Fatalf("unexpected sources: %+v", sources)
	}
}

func TestAnatomyAuthFreshness(t *testing.T) {
	root := t.TempDir()
	writeFeature(t, root, "secured", `{"route":"GET /secured","requireMFA":true,"maxAuthAge":"5m"}`, "")
	writeFeature(t, root, "plain", `{"route":"GET /plain"}`, "")
	model, err := buildAnatomy(root, filepath.Join(root, "features"))
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range model.Features {
		data, err := json.Marshal(feature)
		if err != nil {
			t.Fatal(err)
		}
		if feature.Name == "secured" {
			if !strings.Contains(string(data), `"requireMFA":true`) || !strings.Contains(string(data), `"maxAuthAge":"5m"`) || !slices.Contains(feature.Invariants, "mfa") {
				t.Fatalf("secured feature = %s", data)
			}
		} else if strings.Contains(string(data), `"requireMFA"`) || strings.Contains(string(data), `"maxAuthAge"`) {
			t.Fatalf("unset controls present: %s", data)
		}
	}
	if len(model.Features) != 2 {
		t.Fatalf("got %d features", len(model.Features))
	}
}
