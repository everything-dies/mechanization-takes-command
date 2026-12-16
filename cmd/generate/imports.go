package main

import (
	"fmt"
	"go/ast"
	"path"
	"slices"
	"strconv"
	"strings"
)

const serviceContractsModule = "github.com/fernandocamargo/contracts-experiment/service-contracts"

var allowedStandardImports = []string{
	"bytes", "cmp", "context", "errors", "fmt", "iter", "maps", "math",
	"regexp", "slices", "sort", "strconv", "strings", "time", "unicode", "unicode/utf8",
}

var allowedModuleImports = []string{"platform", "factory", "store", "store/tables", "flags", "services/...", "lib/..."}

func checkContractImports(filename string, imports []*ast.ImportSpec) error {
	for _, imported := range imports {
		importPath, err := strconv.Unquote(imported.Path.Value)
		if err != nil {
			return fmt.Errorf("%s: invalid import %s: %w", filename, imported.Path.Value, err)
		}
		if !allowsContractImport(importPath) {
			return fmt.Errorf("%s: import %q is not allowed. Allowed imports: standard library (%s); under %s (%s)",
				filename, importPath, strings.Join(allowedStandardImports, ", "), serviceContractsModule,
				strings.Join(allowedModuleImports, ", "))
		}
	}
	return nil
}

func allowsContractImport(importPath string) bool {
	if slices.Contains(allowedStandardImports, importPath) {
		return true
	}
	local, ok := strings.CutPrefix(importPath, serviceContractsModule+"/")
	if !ok || path.Clean(local) != local {
		return false
	}
	for _, pattern := range allowedModuleImports {
		if root, subtree := strings.CutSuffix(pattern, "/..."); subtree {
			if local == root || strings.HasPrefix(local, root+"/") {
				return true
			}
		} else if local == pattern {
			return true
		}
	}
	return false
}
