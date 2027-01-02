package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitAgentDetectInstallMergeAndUninstall(t *testing.T) {
	homeDir := t.TempDir()
	rootDir := t.TempDir()

	// 1. Create fake home dirs for detection
	_ = os.Mkdir(filepath.Join(homeDir, ".cursor"), 0750)
	_ = os.MkdirAll(filepath.Join(homeDir, ".config", "opencode"), 0750)

	// 2. Test Detect
	detected := DetectLocalAgents(homeDir)
	if !detected["cursor"] || !detected["opencode"] || detected["claude"] {
		t.Fatalf("DetectLocalAgents failed: %v", detected)
	}

	// 3. Test Install with merge
	// Create an existing .mcp.json in root
	existingMcp := `{
  "mcpServers": {
    "other": {
      "command": "foo"
    }
  }
}`
	_ = os.WriteFile(filepath.Join(rootDir, ".mcp.json"), []byte(existingMcp), 0600)

	opts := InitAgentOptions{
		Root:    rootDir,
		HomeDir: homeDir,
		Agents:  "repo,cursor",
		Force:   false,
	}
	res, err := ManageAgentHarness(opts)
	if err != nil {
		t.Fatalf("ManageAgentHarness failed: %v", err)
	}

	// Verify .mcp.json merged
	b, _ := os.ReadFile(filepath.Clean(filepath.Join(rootDir, ".mcp.json")))
	var mcp map[string]any
	_ = json.Unmarshal(b, &mcp)
	servers := mcp["mcpServers"].(map[string]any)
	if _, ok := servers["other"]; !ok {
		t.Errorf("Existing server 'other' was wiped!")
	}
	if _, ok := servers["mtc"]; !ok {
		t.Errorf("New server 'mtc' was not added!")
	}
	if !contains(res.Updated, ".mcp.json") {
		t.Errorf(".mcp.json should be in Updated, got %v", res.Updated)
	}

	// Verify .cursor/mcp.json created
	cb, cerr := os.ReadFile(filepath.Clean(filepath.Join(rootDir, ".cursor", "mcp.json")))
	if cerr != nil {
		t.Errorf(".cursor/mcp.json not created")
	}
	var cmcp map[string]any
	_ = json.Unmarshal(cb, &cmcp)
	cservers := cmcp["mcpServers"].(map[string]any)
	if _, ok := cservers["mtc"]; !ok {
		t.Errorf("New server 'mtc' was not added to cursor config")
	}
	if !contains(res.Created, ".cursor/mcp.json") {
		t.Errorf(".cursor/mcp.json should be in Created")
	}

	// 4. Test Idempotent run
	opts2 := InitAgentOptions{
		Root:    rootDir,
		HomeDir: homeDir,
		Agents:  "repo,cursor",
		Force:   false,
	}
	res2, _ := ManageAgentHarness(opts2)
	if len(res2.Updated) > 0 || len(res2.Created) > 0 {
		t.Errorf("Expected idempotent run to not update/create files, got: %v", res2)
	}
	if !contains(res2.Skipped, ".mcp.json") {
		t.Errorf("Expected .mcp.json to be skipped")
	}

	// 5. Test Dry-Run uninstall
	optsUninstallDry := InitAgentOptions{
		Root:      rootDir,
		HomeDir:   homeDir,
		Agents:    "repo,cursor",
		Uninstall: true,
		DryRun:    true,
	}
	resUD, _ := ManageAgentHarness(optsUninstallDry)
	if !contains(resUD.Removed, ".mcp.json") {
		t.Errorf("Expected .mcp.json in Removed for dry-run")
	}
	b3, _ := os.ReadFile(filepath.Clean(filepath.Join(rootDir, ".mcp.json")))
	if !strings.Contains(string(b3), "mtc") {
		t.Errorf("Dry run removed 'mtc' from file!")
	}

	// 6. Test Uninstall
	optsUninstall := InitAgentOptions{
		Root:      rootDir,
		HomeDir:   homeDir,
		Agents:    "repo,cursor",
		Uninstall: true,
	}
	resU, _ := ManageAgentHarness(optsUninstall)
	if !contains(resU.Removed, ".mcp.json") || !contains(resU.Removed, ".cursor/mcp.json") {
		t.Errorf("Expected files in Removed, got %v", resU.Removed)
	}

	// Verify mtc is removed, but 'other' remains
	b4, _ := os.ReadFile(filepath.Clean(filepath.Join(rootDir, ".mcp.json")))
	var mcp4 map[string]any
	_ = json.Unmarshal(b4, &mcp4)
	servers4 := mcp4["mcpServers"].(map[string]any)
	if _, ok := servers4["mtc"]; ok {
		t.Errorf("mtc was not removed!")
	}
	if _, ok := servers4["other"]; !ok {
		t.Errorf("other was removed!")
	}
}

func contains(slice []string, val string) bool {
	for _, v := range slice {
		if filepath.ToSlash(v) == val {
			return true
		}
	}
	return false
}
