package servicecontracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"slices"
	"testing"
)

// TestIsolationRelationalImports limits direct imports of the relational backend.
func TestIsolationRelationalImports(test *testing.T) {
	const module = "github.com/fernandocamargo/contracts-experiment/service-contracts/"
	allowed := []string{module + "store", module + "store/tables", module + "platform/postgres"}
	command := exec.CommandContext(test.Context(), "go", "list", "-deps", "-json", "./...")
	output, err := command.Output()
	if err != nil {
		var failure *exec.ExitError
		if errors.As(err, &failure) {
			test.Fatalf("list dependencies: %v\n%s", err, failure.Stderr)
		}
		test.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var dependency struct {
			ImportPath string
			Imports    []string
		}
		err := decoder.Decode(&dependency)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			test.Fatal(err)
		}
		if slices.Contains(dependency.Imports, module+"internal/relational") && !slices.Contains(allowed, dependency.ImportPath) {
			test.Errorf("%s imports internal/relational", dependency.ImportPath)
		}
	}
}
