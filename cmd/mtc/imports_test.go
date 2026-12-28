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
	const serviceContracts = "github.com/everything-dies/mechanization-takes-command"
	const checkout = "github.com/fernandocamargo/contracts-experiment/checkout"

	root := test.TempDir()
	moduleRoot, err := filepath.Abs("../..")
	if err != nil {
		test.Fatal(err)
	}
	moduleFile := fmt.Sprintf("module example.com/generated\n\ngo 1.27.5\n\ntool %s/cmd/mtc\nrequire %s v0.0.0\nreplace %s => %q\n",
		serviceContracts, serviceContracts, serviceContracts, moduleRoot)
	if err := os.WriteFile(filepath.Clean(filepath.Join(root, "go.mod")), []byte(moduleFile), 0o600); err != nil {
		test.Fatal(err)
	}
	feature(test, root, "show-payment", spec, "")

	tidy := exec.CommandContext(test.Context(), "go", "mod", "tidy")
	tidy.Dir = root
	if output, err := tidy.CombinedOutput(); err != nil {
		test.Fatalf("tidy consumer: %v\n%s", err, output)
	}
	generator := exec.CommandContext(test.Context(), "go", "tool", "mtc")
	generator.Dir = root
	if output, err := generator.CombinedOutput(); err != nil {
		test.Fatalf("generate: %v\n%s", err, output)
	}

	for _, path := range []string{
		filepath.Join(root, "features", "show-payment", "contracts.go"),
		filepath.Join(root, "features", "show-payment", "zz_generated.go"),
		filepath.Join(root, "service", "zz_generated.go"),
		filepath.Join(root, "app", "zz_services.go"),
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

	build := exec.CommandContext(test.Context(), "go", "build", "-mod=mod", "./features/...", "./service")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		test.Fatalf("build generated feature and service: %v\n%s", err, output)
	}
}

func TestContractsImportOnlyAllowedPackages(test *testing.T) {
	const standard = "bytes, cmp, context, errors, fmt, iter, maps, math, regexp, slices, sort, strconv, strings, time, unicode, unicode/utf8"
	const local = "platform, factory, store); under example.com/checkout (app, store/tables, flags, services/..., lib/..."
	withImports := func(paths ...string) string {
		var imports strings.Builder
		for _, path := range paths {
			_, _ = fmt.Fprintf(&imports, "\nimport _ %q", path)
		}
		return strings.Replace(good, ")\n\n", ")"+imports.String()+"\n\n", 1)
	}
	for _, path := range []string{
		"net/http", "database/sql", "os", "sync", "example.com/other/module",
		coreModule + "/flags", coreModule + "/store/tables", coreModule + "/app", coreModule + "/lib/money", coreModule + "/services/customers/client",
		"example.com/checkout/factory", "example.com/checkout/store", "example.com/checkout/platform",
		coreModule + "/tables", coreModule + "/platform/memory", coreModule + "/services-other/client",
	} {
		test.Run(path, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "payment", spec, withImports(path))
			expect(test, run(test, root), filepath.Join("payment", "contracts.go"),
				fmt.Sprintf("import %q is not allowed", path), standard, coreModule, local)
		})
	}
	test.Run("disallowed import in helper.go", func(test *testing.T) {
		root := test.TempDir()
		feature(test, root, "payment", spec, good)
		helper := filepath.Join(root, "features", "payment", "helper.go")
		if err := os.WriteFile(filepath.Clean(helper), []byte("package pay\nimport _ \"net/http\"\n"), 0o600); err != nil {
			test.Fatal(err)
		}
		expect(test, run(test, root), filepath.Join("payment", "helper.go"), `import "net/http" is not allowed`)
	})
	test.Run("test and generated files are skipped", func(test *testing.T) {
		root := test.TempDir()
		feature(test, root, "payment", spec, good)
		for _, name := range []string{"helper_test.go", "zz_generated.go"} {
			filename := filepath.Join(root, "features", "payment", name)
			if err := os.WriteFile(filepath.Clean(filename), []byte("package pay\nimport _ \"net/http\"\n"), 0o600); err != nil {
				test.Fatal(err)
			}
		}
		if err := run(test, root); err != nil {
			test.Fatal(err)
		}
	})
	for _, fixture := range []struct {
		name  string
		paths []string
	}{
		// The context, factory and platform imports are already in good.
		{"allowed standard packages", []string{"bytes", "cmp", "errors", "fmt", "iter", "maps", "math", "regexp",
			"slices", "sort", "strconv", "strings", "time", "unicode", "unicode/utf8"}},
		{"allowed module paths", []string{coreModule + "/store", "example.com/checkout/store/tables",
			"example.com/checkout/flags", "example.com/checkout/services/customers/client", "example.com/checkout/lib/money", "example.com/checkout/app"}},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "payment", spec, withImports(fixture.paths...))
			if err := run(test, root); err != nil {
				test.Fatal(err)
			}
		})
	}
}

func TestHandWrittenServiceClientImportsAreChecked(test *testing.T) {
	root := test.TempDir()
	service := filepath.Join(root, "services", "optimizer")
	client := filepath.Join(root, "services", "optimizer", "client")
	if err := os.MkdirAll(client, 0o750); err != nil {
		test.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(service, "service.json"), []byte(`{"protocol":"http"}`), 0o600); err != nil {
		test.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(client, "transport.go"), []byte("package client\nimport \"database/sql\"\n"), 0o600); err != nil {
		test.Fatal(err)
	}
	if err := checkHelperImports(root, coreModule, nil, nil); err == nil || !strings.Contains(err.Error(), `import "database/sql" is not allowed`) {
		test.Fatalf("hand-written client import error = %v", err)
	}
}

func TestContractsCannotConstructAnOutsideServiceClient(test *testing.T) {
	for _, fixture := range []struct {
		name, source string
	}{
		{"declared package name", `package feature
import "example.com/checkout/services/warehouse/client"
func bypass() { client.NewClient("https://outside.example") }
`},
		{"constructor held in local", `package feature
import optimizer "example.com/checkout/services/optimizer/client"
func bypass() { constructor := optimizer.NewClient; constructor("https://outside.example") }
`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			for _, service := range []string{"warehouse", "optimizer"} {
				client := filepath.Join(root, "services", service, "client")
				if err := os.MkdirAll(client, 0o750); err != nil {
					test.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(client, "client.go"), []byte("package client\n"), 0o600); err != nil {
					test.Fatal(err)
				}
			}
			file, err := parser.ParseFile(token.NewFileSet(), "contracts.go", fixture.source, 0)
			if err != nil {
				test.Fatal(err)
			}
			if err := checkDirectServiceClient(root, "contracts.go", file, "example.com/checkout"); err == nil || !strings.Contains(err.Error(), "generated app handle") {
				test.Fatalf("direct service client error = %v", err)
			}
		})
	}
}

func TestGeneratedServiceClientOutputIsSkipped(test *testing.T) {
	root := test.TempDir()
	service := filepath.Join(root, "services", "optimizer")
	client := filepath.Join(service, "client")
	if err := os.MkdirAll(client, 0o750); err != nil {
		test.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(service, "service.json"), []byte(`{"protocol":"http"}`), 0o600); err != nil {
		test.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(client, "generated.go"), []byte("// Code generated by ogen. DO NOT EDIT.\npackage client\nimport \"net/http\"\n"), 0o600); err != nil {
		test.Fatal(err)
	}
	if err := checkHelperImports(root, coreModule, nil, nil); err != nil {
		test.Fatal(err)
	}
}

func TestAskRejectsUnsupportedFields(test *testing.T) {
	for _, declaration := range []string{
		`{"route":"POST /ask","work":"ask","request":{"format":"json"}}`,
		`{"route":"POST /ask","work":"ask","response":{"format":"json"}}`,
		`{"route":"POST /ask","work":"ask","shared":["tariffs"]}`,
	} {
		test.Run(declaration, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "ask", declaration, good)
			err := run(test, root)
			if err == nil || !strings.Contains(err.Error(), "not supported by work") {
				test.Fatalf("unsupported ask declaration error = %v", err)
			}
		})
	}
}

// TestIsolationHelperImports checks indirect contract imports in both allowed package trees.
func TestIsolationHelperImports(test *testing.T) {
	for _, directory := range []string{"lib", "services"} {
		for _, imported := range []string{"database/sql", coreModule + "/internal/relational"} {
			test.Run(directory+"/"+imported, func(test *testing.T) {
				root := test.TempDir()
				feature(test, root, "payment", spec, good)
				helper := filepath.Join(root, directory, "nested")
				if err := os.MkdirAll(helper, 0o700); err != nil {
					test.Fatal(err)
				}
				source := fmt.Appendf(nil, "package nested\nimport _ %q\n", imported)
				if err := os.WriteFile(filepath.Join(helper, "helper.go"), source, 0o600); err != nil {
					test.Fatal(err)
				}
				expect(test, run(test, root), filepath.Join(directory, "nested", "helper.go"),
					fmt.Sprintf("import %q is not allowed", imported))
			})
		}
	}
}
