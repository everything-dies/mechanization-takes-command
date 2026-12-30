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

func TestInitAgentFresh(t *testing.T) {
	dir := t.TempDir()

	res, err := initAgentHarness(dir, false)
	if err != nil {
		t.Fatalf("initAgentHarness failed: %v", err)
	}

	expectedCreated := []string{"AGENTS.md", ".mcp.json"}
	if !slices.Equal(res.Created, expectedCreated) {
		t.Errorf("Created = %v, want %v", res.Created, expectedCreated)
	}
	if len(res.Skipped) != 0 {
		t.Errorf("Skipped = %v, want empty", res.Skipped)
	}

	dirRoot, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("os.OpenRoot failed: %v", err)
	}
	defer func() { _ = dirRoot.Close() }()

	agentsBytes, err := dirRoot.ReadFile("AGENTS.md")
	if err != nil {
		t.Fatalf("failed reading AGENTS.md: %v", err)
	}
	agentsText := string(agentsBytes)

	requiredSnippets := []string{
		"The 3-File Feature Contract",
		"feature.json",
		"contracts.go",
		"zz_generated.go",
		"Progressive-Disclosure Routing into REFERENCE.md",
		"Compile-Time AST Wall",
		"Repair and Verification Loop",
		"Built-in MCP Oracle",
		"mtc_blast_radius",
		"mtc_forensics",
		"mtc_audit",
		"mtc_lint_migrations",
		"mtc_slots",
		"mtc_anatomy_diff",
	}
	for _, snippet := range requiredSnippets {
		if !strings.Contains(agentsText, snippet) {
			t.Errorf("AGENTS.md missing expected snippet: %q", snippet)
		}
	}

	mcpBytes, err := dirRoot.ReadFile(".mcp.json")
	if err != nil {
		t.Fatalf("failed reading .mcp.json: %v", err)
	}

	var mcpCfg struct {
		MCPServers map[string]struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(mcpBytes, &mcpCfg); err != nil {
		t.Fatalf("failed parsing .mcp.json: %v", err)
	}

	server, ok := mcpCfg.MCPServers["mtc"]
	if !ok {
		t.Fatalf(".mcp.json missing mtc server config")
	}
	if server.Command != "go" {
		t.Errorf("server.Command = %q, want %q", server.Command, "go")
	}
	wantArgs := []string{"tool", "mtc", "-mcp"}
	if !slices.Equal(server.Args, wantArgs) {
		t.Errorf("server.Args = %v, want %v", server.Args, wantArgs)
	}
}

func TestInitAgentIdempotentSkip(t *testing.T) {
	dir := t.TempDir()

	res1, err := initAgentHarness(dir, false)
	if err != nil {
		t.Fatalf("first initAgentHarness failed: %v", err)
	}
	if len(res1.Created) != 2 || len(res1.Skipped) != 0 {
		t.Fatalf("first run created %v, skipped %v", res1.Created, res1.Skipped)
	}

	res2, err := initAgentHarness(dir, false)
	if err != nil {
		t.Fatalf("second initAgentHarness failed: %v", err)
	}
	if len(res2.Created) != 0 {
		t.Errorf("second run created %v, want empty", res2.Created)
	}
	expectedSkipped := []string{"AGENTS.md", ".mcp.json"}
	if !slices.Equal(res2.Skipped, expectedSkipped) {
		t.Errorf("second run skipped %v, want %v", res2.Skipped, expectedSkipped)
	}
}

func TestInitAgentForceOverwrite(t *testing.T) {
	dir := t.TempDir()

	if _, err := initAgentHarness(dir, false); err != nil {
		t.Fatalf("first initAgentHarness failed: %v", err)
	}

	dirRoot, openErr := os.OpenRoot(dir)
	if openErr != nil {
		t.Fatalf("os.OpenRoot failed: %v", openErr)
	}
	defer func() { _ = dirRoot.Close() }()

	if writeErr := dirRoot.WriteFile("AGENTS.md", []byte("corrupted content"), 0o600); writeErr != nil {
		t.Fatalf("failed modifying AGENTS.md: %v", writeErr)
	}

	res, err := initAgentHarness(dir, true)
	if err != nil {
		t.Fatalf("force initAgentHarness failed: %v", err)
	}
	expectedCreated := []string{"AGENTS.md", ".mcp.json"}
	if !slices.Equal(res.Created, expectedCreated) {
		t.Errorf("Created = %v, want %v", res.Created, expectedCreated)
	}
	if len(res.Skipped) != 0 {
		t.Errorf("Skipped = %v, want empty", res.Skipped)
	}

	restoredBytes, err := dirRoot.ReadFile("AGENTS.md")
	if err != nil {
		t.Fatalf("failed reading restored AGENTS.md: %v", err)
	}
	if string(restoredBytes) == "corrupted content" {
		t.Errorf("AGENTS.md was not overwritten when force was true")
	}
	if !strings.Contains(string(restoredBytes), "The 3-File Feature Contract") {
		t.Errorf("AGENTS.md does not contain expected canonical content")
	}
}

func TestInitAgentWriteText(t *testing.T) {
	res := InitAgentResult{
		Created: []string{"AGENTS.md"},
		Skipped: []string{".mcp.json"},
	}

	var buf bytes.Buffer
	if err := writeInitAgentText(&buf, res); err != nil {
		t.Fatalf("writeInitAgentText failed: %v", err)
	}

	output := buf.String()
	wantCreated := "created AGENTS.md\n"
	wantSkipped := "skipped .mcp.json (already exists)\n"

	if !strings.Contains(output, wantCreated) {
		t.Errorf("output %q does not contain %q", output, wantCreated)
	}
	if !strings.Contains(output, wantSkipped) {
		t.Errorf("output %q does not contain %q", output, wantSkipped)
	}
}

func TestInitAgentInvalidRoot(t *testing.T) {
	nonexistent := filepath.Join(t.TempDir(), "does-not-exist")
	_, err := initAgentHarness(nonexistent, false)
	if err == nil {
		t.Errorf("expected error for nonexistent root, got nil")
	}
}
