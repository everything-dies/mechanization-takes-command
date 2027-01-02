package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDevFingerprint(t *testing.T) {
	dir := t.TempDir()

	if err := os.MkdirAll(filepath.Join(dir, "store", "migrations"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "store", "queries"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o750); err != nil {
		t.Fatal(err)
	}

	validMig := filepath.Join(dir, "store", "migrations", "00001_init.sql")
	if err := os.WriteFile(validMig, []byte("SELECT 1;"), 0o600); err != nil {
		t.Fatal(err)
	}
	validFeature := filepath.Join(dir, "feature.json")
	if err := os.WriteFile(validFeature, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	ignoredGen := filepath.Join(dir, "zz_generated.go")
	if err := os.WriteFile(ignoredGen, []byte("package test"), 0o600); err != nil {
		t.Fatal(err)
	}
	ignoredGit := filepath.Join(dir, ".git", "feature.json")
	if err := os.WriteFile(ignoredGit, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}

	d := &devLoop{dir: dir}
	finger, changed := d.fingerprint()
	if !changed {
		t.Fatal("expected changed on first run")
	}
	if !strings.Contains(finger, "feature.json") {
		t.Fatal("missing feature.json in fingerprint")
	}
	if !strings.Contains(finger, "00001_init.sql") {
		t.Fatal("missing migration sql in fingerprint")
	}
	if strings.Contains(finger, "zz_generated.go") {
		t.Fatal("fingerprint must ignore zz_generated.go")
	}
	if strings.Contains(finger, ".git/") {
		t.Fatal("fingerprint must ignore .git directory")
	}

	d.lastFinger = finger
	_, changed2 := d.fingerprint()
	if changed2 {
		t.Fatal("expected unchanged on second run")
	}

	// Changing zz_generated.go must not trigger a cycle (prevents infinite loops).
	if err := os.WriteFile(ignoredGen, []byte("package test\n// changed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, changedGen := d.fingerprint(); changedGen {
		t.Fatal("modifying zz_generated.go must not mark workspace changed")
	}

	// Modifying feature.json (size changes deterministically without sleeping).
	if err := os.WriteFile(validFeature, []byte(`{"name":"ping"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, changed3 := d.fingerprint(); !changed3 {
		t.Fatal("expected changed on feature.json modification")
	}
}

func TestDevRunDryRunAndCLIFlags(t *testing.T) {
	dir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := runDevCommand([]string{"--dir", dir, "--interval", "250ms", "--once", "--dry-run"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "[dev] Running go generate ./...") {
		t.Fatalf("missing go generate step: %s", out)
	}
	if !strings.Contains(out, "[dev] Running mtc check --fail-on ERROR") {
		t.Fatalf("missing mtc check step: %s", out)
	}
}
