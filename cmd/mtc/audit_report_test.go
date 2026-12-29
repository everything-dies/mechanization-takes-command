package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditReportAndTopologyGraphOnParking(t *testing.T) {
	parkingRoot := filepath.Join("..", "..", "examples", "parking")
	featuresDir := filepath.Join(parkingRoot, "features")

	report, items, err := buildAuditReport(parkingRoot, featuresDir)
	if err != nil {
		t.Fatalf("buildAuditReport: %v", err)
	}
	if report.Features == 0 {
		t.Fatal("expected parking features > 0")
	}
	if report.ASTGuardrails != "PASS" {
		t.Fatalf("expected PASS guardrails, got %q", report.ASTGuardrails)
	}
	if report.ByKind["http"] == 0 || report.ByKind["saga"] == 0 || report.ByKind["flow"] == 0 {
		t.Fatalf("expected http, saga, and flow counts in parking report: %+v", report.ByKind)
	}
	if len(report.OutboxSinks) == 0 || len(report.PublishedTopics) == 0 {
		t.Fatalf("expected outbox sinks and topics in parking report: sinks=%v topics=%v", report.OutboxSinks, report.PublishedTopics)
	}

	var textOut bytes.Buffer
	if err := writeAuditText(&textOut, report); err != nil {
		t.Fatalf("writeAuditText: %v", err)
	}
	text := textOut.String()
	for _, want := range []string{"mtc architecture & invariant audit", "ast guardrails : PASS", "total features :"} {
		if !strings.Contains(text, want) {
			t.Fatalf("audit text missing %q:\n%s", want, text)
		}
	}

	var graphOut bytes.Buffer
	if err := writeTopologyMermaid(&graphOut, items); err != nil {
		t.Fatalf("writeTopologyMermaid: %v", err)
	}
	graph := graphOut.String()
	if !strings.HasPrefix(graph, "flowchart LR\n") || !strings.Contains(graph, "sink:") {
		t.Fatalf("unexpected mermaid graph:\n%s", graph)
	}
}

func TestAuditReportHandlesArrayFilesGrant(t *testing.T) {
	dir := t.TempDir()
	featDir := filepath.Join(dir, "features", "read-export")
	if err := os.MkdirAll(featDir, 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := `{"route":"GET /exports/{id}","readonly":true,"files":["exports"],"cache":{"ttl":"60s","entries":64}}`
	if err := os.WriteFile(filepath.Join(featDir, "feature.json"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	report, _, err := buildAuditReport(dir, filepath.Join(dir, "features"))
	if err != nil {
		t.Fatalf("buildAuditReport: %v", err)
	}
	if report.Features != 1 || report.Cached != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
}

func TestAuditReportHMACAndFlowCompletion(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "features", "flow")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := `{"kind":"flow","auth":{"kind":"hmac"},"completion":{"topic":"completed"}}`
	if err := os.WriteFile(filepath.Join(dir, "feature.json"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	report, items, err := buildAuditReport(root, filepath.Join(root, "features"))
	if err != nil {
		t.Fatal(err)
	}
	if report.PartnerHMAC != 1 {
		t.Fatalf("HMAC count: %d", report.PartnerHMAC)
	}
	var graph bytes.Buffer
	if err := writeTopologyMermaid(&graph, items); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(graph.String(), `topic_completed(("topic: completed")) --> feat_flow`) {
		t.Fatalf("missing completion edge: %s", graph.String())
	}
}
