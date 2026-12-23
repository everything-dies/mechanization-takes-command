package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestGeneratedConsumerUsesDeclaredTransient(test *testing.T) {
	const name = "sync-driver-groups"
	const declaration = `{"kind":"consumer","topic":"driver-schema.groups","attempts":3,"audit":false}`
	root := test.TempDir()
	contract, err := os.ReadFile("testdata/consumer-transient/contracts.go")
	if err != nil {
		test.Fatal(err)
	}
	feature(test, root, name, declaration, string(contract))
	if generateError := run(test, root); generateError != nil {
		test.Fatal(generateError)
	}

	outputRoot, err := os.OpenRoot(root)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = outputRoot.Close() }()
	moduleRoot, err := filepath.Abs("../..")
	if err != nil {
		test.Fatal(err)
	}
	moduleFile := fmt.Sprintf("module example.com/checkout\n\ngo 1.27.5\n\nrequire %s v0.0.0\nreplace %s => %q\n",
		serviceContractsModule, serviceContractsModule, moduleRoot)
	if writeError := outputRoot.WriteFile("go.mod", []byte(moduleFile), 0o600); writeError != nil {
		test.Fatal(writeError)
	}
	runtimeTest, err := os.ReadFile("testdata/consumer-transient/contracts_test.go")
	if err != nil {
		test.Fatal(err)
	}
	if err := outputRoot.WriteFile(filepath.Join("features", name, "contracts_test.go"), runtimeTest, 0o600); err != nil {
		test.Fatal(err)
	}
	runConsumer := exec.CommandContext(test.Context(), "go", "test", "-race", "-mod=mod", "./features/sync-driver-groups")
	runConsumer.Dir = root
	if output, err := runConsumer.CombinedOutput(); err != nil {
		test.Fatalf("run generated consumer: %v\n%s", err, output)
	}
}
