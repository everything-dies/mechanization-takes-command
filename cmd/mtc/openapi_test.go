package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateOpenAPIOnParking(t *testing.T) {
	parkingRoot := filepath.Join("..", "..", "examples", "parking")
	featuresDir := filepath.Join(parkingRoot, "features")

	doc, err := generateOpenAPI(parkingRoot, featuresDir)
	if err != nil {
		t.Fatalf("generateOpenAPI: %v", err)
	}
	if doc.OpenAPI != "3.1.0" {
		t.Fatalf("want OpenAPI 3.1.0, got %q", doc.OpenAPI)
	}
	if len(doc.Paths) < 20 {
		t.Fatalf("expected >= 20 paths for parking service, got %d", len(doc.Paths))
	}
	if len(doc.Components.Schemas) < 10 {
		t.Fatalf("expected resolved Go struct schemas >= 10, got %d", len(doc.Components.Schemas))
	}

	// Verify deterministic byte-identical JSON output across repeated runs.
	var first, second bytes.Buffer
	if writeErr := writeOpenAPI(&first, doc); writeErr != nil {
		t.Fatalf("writeOpenAPI first: %v", writeErr)
	}
	doc2, err := generateOpenAPI(parkingRoot, featuresDir)
	if err != nil {
		t.Fatalf("generateOpenAPI second: %v", err)
	}
	if writeErr := writeOpenAPI(&second, doc2); writeErr != nil {
		t.Fatalf("writeOpenAPI second: %v", writeErr)
	}
	if !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Fatal("OpenAPI generation is not deterministic across repeated runs")
	}

	var parsed map[string]any
	if unmarshalErr := json.Unmarshal(first.Bytes(), &parsed); unmarshalErr != nil {
		t.Fatalf("generated OpenAPI is not valid JSON: %v", unmarshalErr)
	}
}

func TestGenerateOpenAPIHMAC(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "features", "partner")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "feature.json"), []byte(`{"route":"GET /partner","auth":{"kind":"hmac"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	doc, err := generateOpenAPIWithPackages(root, filepath.Join(root, "features"), nil)
	if err != nil {
		t.Fatal(err)
	}
	operation, ok := doc.Paths["/partner"]["get"].(map[string]any)
	if !ok {
		t.Fatal("missing operation")
	}
	security, ok := operation["security"].([]map[string][]string)
	if !ok || len(security) != 1 || security[0]["partnerHmac"] == nil {
		t.Fatalf("unexpected security: %v", operation["security"])
	}
}

func TestOpenAPIProblemFields(t *testing.T) {
	schemas := newSchemaBuilder().schemas
	schema := schemas["Problem"].(map[string]any)
	if schemas["ErrorResponse"] == nil {
		t.Fatal("missing ErrorResponse")
	}
	properties := schema["properties"].(map[string]any)
	for _, field := range []string{"error", "code", "field", "currentVersion", "nextAction"} {
		if properties[field] == nil {
			t.Fatalf("missing %s", field)
		}
	}
	version := properties["currentVersion"].(map[string]any)
	if version["type"] != "integer" || version["format"] != "int64" {
		t.Fatalf("invalid version schema: %v", version)
	}
}
