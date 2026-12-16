package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestGeneratedImportsUseServiceContractsModule(test *testing.T) {
	const serviceContracts = "github.com/fernandocamargo/contracts-experiment/service-contracts"
	const checkout = "github.com/fernandocamargo/contracts-experiment/checkout"

	root := test.TempDir()
	moduleRoot, err := filepath.Abs("../..")
	if err != nil {
		test.Fatal(err)
	}
	moduleFile := fmt.Sprintf("module example.com/generated\n\ngo 1.27.5\n\nrequire %s v0.0.0\nreplace %s => %q\n",
		serviceContracts, serviceContracts, moduleRoot)
	if err := os.WriteFile(filepath.Clean(filepath.Join(root, "go.mod")), []byte(moduleFile), 0o600); err != nil {
		test.Fatal(err)
	}
	feature(test, root, "show-payment", spec, "")

	const generatorPackage = serviceContracts + "/cmd/generate"
	generator := exec.CommandContext(test.Context(), "go", "run", generatorPackage)
	generator.Dir = root
	if output, err := generator.CombinedOutput(); err != nil {
		test.Fatalf("generate: %v\n%s", err, output)
	}

	for _, path := range []string{
		filepath.Join(root, "features", "show-payment", "contracts.go"),
		filepath.Join(root, "features", "show-payment", "zz_generated.go"),
		filepath.Join(root, "service", "zz_generated.go"),
	} {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			test.Fatal(err)
		}
		for _, imported := range file.Imports {
			importPath, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				test.Fatal(err)
			}
			if importPath == checkout || strings.HasPrefix(importPath, checkout+"/") {
				test.Errorf("%s imports %s", path, importPath)
			}
		}
	}

	build := exec.CommandContext(test.Context(), "go", "build", "./features/...", "./service")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		test.Fatalf("build generated feature and service: %v\n%s", err, output)
	}
}
