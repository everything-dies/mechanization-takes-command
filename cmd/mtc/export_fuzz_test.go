package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestExportFuzz(t *testing.T) {
	root := t.TempDir()

	err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(`module github.com/example/consumer

go 1.27.5
`), 0600)
	if err != nil {
		t.Fatal(err)
	}

	featuresDir := filepath.Join(root, "features")

	protDir := filepath.Join(featuresDir, "protected-action")
	_ = os.MkdirAll(protDir, 0750)
	_ = os.WriteFile(filepath.Join(protDir, "feature.json"), []byte(`{"auth":{"kind":"hmac"}}`), 0600)
	_ = os.WriteFile(filepath.Join(protDir, "contracts.go"), []byte(`package protectedaction

import (
	"errors"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct {
	ID int
	Name string
}

func Validate(in Input) error { return nil }
func Same(a, b Input) bool { return a.ID == b.ID && a.Name == b.Name }
func Authorize(id platform.Identity, in Input) error { 
	if id.UserID == "" { return errors.New("unauthorized") }
	return nil 
}
`), 0600)

	pubDir := filepath.Join(featuresDir, "public-action")
	_ = os.MkdirAll(pubDir, 0750)
	_ = os.WriteFile(filepath.Join(pubDir, "feature.json"), []byte(`{"auth":{"kind":"none"}}`), 0600)
	_ = os.WriteFile(filepath.Join(pubDir, "contracts.go"), []byte(`package publicaction

import "github.com/everything-dies/mechanization-takes-command/platform"

type Input struct {
	Amount float64
}

func Validate(in Input) error { return nil }
func Same(a, b Input) bool { return a.Amount == b.Amount }
func Authorize(id platform.Identity, in Input) error { return nil }
`), 0600)

	out1, err := generateFuzzFile(featuresDir)
	if err != nil {
		t.Fatal(err)
	}
	out2, err := generateFuzzFile(featuresDir)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out1, out2) {
		t.Fatalf("fuzz generation not deterministic")
	}

	if !strings.Contains(string(out1), "FuzzProtectedActionValidate") ||
		!strings.Contains(string(out1), "FuzzProtectedActionSame") ||
		!strings.Contains(string(out1), "FuzzProtectedActionAuthorizeFailClosed") {
		t.Fatalf("missing protected feature tests: %s", out1)
	}
	if !strings.Contains(string(out1), "FuzzPublicActionValidate") ||
		!strings.Contains(string(out1), "FuzzPublicActionSame") {
		t.Fatalf("missing public feature tests: %s", out1)
	}
	if strings.Contains(string(out1), "FuzzPublicActionAuthorizeFailClosed") {
		t.Fatalf("public feature should not have fail-closed check: %s", out1)
	}

	fuzzPath := filepath.Join(root, "fuzz_test.go")
	_ = os.WriteFile(fuzzPath, out1, 0600)

	wd, _ := os.Getwd()
	mtcRoot := filepath.Join(wd, "..", "..")

	modContent := `module github.com/example/consumer

go 1.27.5

require github.com/everything-dies/mechanization-takes-command v0.0.0
replace github.com/everything-dies/mechanization-takes-command => ` + mtcRoot + `
`
	_ = os.WriteFile(filepath.Join(root, "go.mod"), []byte(modContent), 0600)

	cmd1 := exec.CommandContext(context.Background(), "go", "mod", "tidy")
	cmd1.Dir = root
	if out, cmdErr := cmd1.CombinedOutput(); cmdErr != nil {
		t.Fatalf("go mod tidy failed: %v\n%s", cmdErr, string(out))
	}

	cmd := exec.CommandContext(context.Background(), "go", "test", "-v", "./...")
	cmd.Dir = root
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("generated test failed to compile/run: %v\nOutput:\n%s", err, string(output))
	}
}
