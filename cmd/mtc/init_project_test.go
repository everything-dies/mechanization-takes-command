package main

import (
	"bytes"
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"
)

func TestInitProjectInvalid(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "project")
	if _, err := initProject(InitProjectOptions{Module: "bad path", Dir: dir}); err == nil || !strings.Contains(err.Error(), "module path") {
		t.Fatalf("expected invalid module path error, got %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("invalid input created directory: %v", err)
	}
}

func TestInitProject(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "project")
	opts := InitProjectOptions{Module: "example.com/notes", MTCVersion: "v0.7.0", Dir: dir}
	res, err := initProject(opts)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"go.mod", "generate.go", ".gitignore", "store/migrations/migrations.go", "store/migrations/00001_notes.sql", "store/queries/note.sql", "store/sqlc.yaml", "store/shared.json", "features/create-note/feature.json", "features/create-note/contracts.go", "cmd/host/main.go", "cmd/migrate/main.go", "Dockerfile", "deploy/init-db.sql", "docker-compose.yml", "AGENTS.md", ".mcp.json", ".github/workflows/mtc-pr-gate.yml", "app/doc.go", "service/doc.go", "store/tables/doc.go"}
	if len(res.Created) != len(want) || len(res.Skipped) != 0 {
		t.Fatalf("created %v, skipped %v", res.Created, res.Skipped)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	read := func(name string) []byte {
		t.Helper()
		data, readErr := root.ReadFile(name)
		if readErr != nil {
			t.Fatal(readErr)
		}
		return data
	}
	for _, name := range want {
		if !slices.Contains(res.Created, name) {
			t.Errorf("missing created file %s", name)
		}
		read(name)
	}
	mod, err := modfile.Parse("go.mod", read("go.mod"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if mod.Module.Mod.Path != opts.Module || len(mod.Tool) != 2 || mod.Tool[0].Path != "github.com/everything-dies/mechanization-takes-command/cmd/mtc" || mod.Tool[1].Path != "github.com/sqlc-dev/sqlc/cmd/sqlc" {
		t.Fatalf("unexpected module or tools: %+v %+v", mod.Module, mod.Tool)
	}
	if mod.Require[0].Mod.Version != opts.MTCVersion {
		t.Fatalf("unexpected mtc version: %s", mod.Require[0].Mod.Version)
	}
	for _, name := range []string{"features/create-note/feature.json", ".mcp.json"} {
		if !json.Valid(read(name)) {
			t.Errorf("invalid JSON: %s", name)
		}
	}
	for _, name := range []string{"cmd/host/main.go", "cmd/migrate/main.go", "features/create-note/contracts.go", "store/migrations/migrations.go", "generate.go"} {
		data := read(name)
		if _, parseErr := parser.ParseFile(token.NewFileSet(), name, data, parser.AllErrors); parseErr != nil {
			t.Errorf("%s: %v", name, parseErr)
		}
		if strings.Contains(string(data), "example.com/minimal-app") {
			t.Errorf("%s retains fixture module", name)
		}
	}
	path := filepath.Join(dir, "AGENTS.md")
	if writeErr := os.WriteFile(path, []byte("custom"), 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	res, err = initProject(opts)
	if err != nil || len(res.Created) != 0 || len(res.Skipped) != len(want) || string(read("AGENTS.md")) != "custom" {
		t.Fatalf("skip: %+v, %v", res, err)
	}
	opts.Force = true
	res, err = initProject(opts)
	if err != nil || len(res.Created) != len(want) || len(res.Skipped) != 0 || string(read("AGENTS.md")) != agentsMarkdown {
		t.Fatalf("force: %+v, %v", res, err)
	}
	var output bytes.Buffer
	if textErr := writeInitProjectText(&output, res); textErr != nil || !strings.Contains(output.String(), "go mod tidy && go generate ./... && go build ./...") {
		t.Fatalf("output: %s, %v", output.String(), textErr)
	}
}

func TestInitProjectDefaultVersion(t *testing.T) {
	dir := t.TempDir()
	if _, err := initProject(InitProjectOptions{Module: "example.com/notes", Dir: dir}); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	data, err := root.ReadFile("go.mod")
	if err != nil || !strings.Contains(string(data), "v0.10.0") {
		t.Fatalf("default version: %s, %v", data, err)
	}
}
