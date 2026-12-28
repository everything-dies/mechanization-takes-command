package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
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

	outputRoot, err := os.OpenRoot(root)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = outputRoot.Close() }()
	moduleRoot, err := filepath.Abs("../..")
	if err != nil {
		test.Fatal(err)
	}
	const consumer = "example.com/checkout"
	moduleFile := strings.Replace(string(readFixture(test, "../../go.mod")), coreModule, consumer, 1)
	moduleFile += fmt.Sprintf("\nrequire %s v0.0.0\nreplace %s => %q\n", coreModule, coreModule, moduleRoot)
	for name, data := range map[string][]byte{
		"go.mod":                              []byte(moduleFile),
		"go.sum":                              readFixture(test, "../../go.sum"),
		"store/shared.json":                   readFixture(test, fixtureRoot+"/store/shared.json"),
		"services/driver-schema/service.json": readFixture(test, "testdata/consumer-transient/service.json"),
		"services/driver-schema/openapi.yaml": readFixture(test, "testdata/consumer-transient/openapi.yaml"),
	} {
		if err = outputRoot.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			test.Fatal(err)
		}
		if err = outputRoot.WriteFile(name, data, 0o600); err != nil {
			test.Fatal(err)
		}
	}
	// Exercise all tool stages from outside the core's internal import boundary.
	for _, file := range []string{"generate.go", "features/read/feature.json", "flags/flags.json", "store/sqlc.yaml", "store/migrations", "store/queries"} {
		copyFixture(test, filepath.Join(fixtureRoot, file), filepath.Join(root, file))
	}
	generateConsumer := exec.CommandContext(test.Context(), "go", "generate", ".")
	generateConsumer.Dir = root
	if output, generateErr := generateConsumer.CombinedOutput(); generateErr != nil {
		test.Fatalf("generate consumer: %v\n%s", generateErr, output)
	}
	for file, suffix := range map[string]string{
		"store/tables/zz_tables.go":     "/store/internal/sqlc",
		"features/read/contracts.go":    "/store/tables",
		"features/read/zz_generated.go": "/flags",
		"app/zz_services.go":            "/services/driver-schema/client",
	} {
		if !strings.Contains(string(readFixture(test, filepath.Join(root, file))), strconv.Quote(consumer+suffix)) {
			test.Errorf("%s must import %s", file, consumer+suffix)
		}
	}
	if _, err = outputRoot.Stat("factory/zz_services.go"); !os.IsNotExist(err) {
		test.Fatalf("unexpected core handles: %v", err)
	}
	runtimeTest, err := os.ReadFile("testdata/consumer-transient/contracts_test.go")
	if err != nil {
		test.Fatal(err)
	}
	if err := outputRoot.WriteFile(filepath.Join("features", name, "contracts_test.go"), runtimeTest, 0o600); err != nil {
		test.Fatal(err)
	}
	runConsumer := exec.CommandContext(test.Context(), "go", "test", "-race", "-mod=readonly", "./...")
	runConsumer.Dir = root
	if output, err := runConsumer.CombinedOutput(); err != nil {
		test.Fatalf("run generated consumer: %v\n%s", err, output)
	}
}
