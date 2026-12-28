package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestHandwrittenGenruntimeImportStopsGeneration(test *testing.T) {
	root := test.TempDir()
	for _, file := range []string{"manual.go", "manual_test.go", "zz_generated.go"} {
		for name, source := range map[string]string{
			"go.mod": "module example.org/service\n",
			file:     "package service\nimport _ `" + serviceContractsModule + "/genruntime`\n",
		} {
			if err := os.WriteFile(filepath.Join(root, name), []byte(source), 0600); err != nil {
				test.Fatal(err)
			}
		}
		expect(test, checkGeneratedImports(test.Context(), root), file+":2:", "only generated code may import genruntime")
		if err := os.Remove(filepath.Join(root, file)); err != nil {
			test.Fatal(err)
		}
	}
}
