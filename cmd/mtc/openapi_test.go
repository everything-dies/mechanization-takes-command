package main

import (
	"bytes"
	"encoding/json"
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
