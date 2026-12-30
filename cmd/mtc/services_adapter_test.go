package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdapterGeneration(t *testing.T) {
	root := t.TempDir()
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	repoRoot, err := os.OpenRoot(repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := repoRoot.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	tempRoot, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := tempRoot.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	mod, err := repoRoot.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	mod = []byte(strings.Replace(string(mod), "module "+coreModule, "module example.test/adapter\n\nrequire "+coreModule+" v0.0.0\nreplace "+coreModule+" => "+repo, 1))
	if writeErr := tempRoot.WriteFile("go.mod", mod, 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	sum, err := repoRoot.ReadFile("go.sum")
	if err != nil {
		t.Fatal(err)
	}
	if writeErr := tempRoot.WriteFile("go.sum", sum, 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	if mkdirErr := tempRoot.MkdirAll("services/inventory", 0o750); mkdirErr != nil {
		t.Fatal(mkdirErr)
	}
	files := map[string]string{
		"service.json": `{"protocol":"adapter","interface":"Gateway","calls":{"attempts":1,"base":"1s","max":"1s","timeout":"1s","failures":1,"cooldown":"1s"}}`,
		"client.go":    "package inventory\nimport \"context\"\ntype Gateway interface { Lookup(context.Context, string, ...int) (string, error); Save(context.Context, string) error }\n",
	}
	for name, content := range files {
		if writeErr := tempRoot.WriteFile(filepath.Join("services", "inventory", name), []byte(content), 0o600); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	if generateErr := generateServices(root, "example.test/adapter"); generateErr != nil {
		t.Fatal(generateErr)
	}
	generated, err := tempRoot.ReadFile("app/zz_services.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"func NewInventory(impl inventory.Gateway) *Inventory", "factory.ServiceHandle", "factory.CallService", "handle.client.Lookup", "handle.client.Save", "argument2..."} {
		if !strings.Contains(string(generated), fragment) {
			t.Fatalf("missing %q", fragment)
		}
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-mod=mod", "./app")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local")
	if output, commandErr := cmd.CombinedOutput(); commandErr != nil {
		t.Fatalf("compile adapter: %v\n%s", commandErr, output)
	}
}
