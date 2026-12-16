package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const serviceContractsModule = "github.com/fernandocamargo/contracts-experiment/service-contracts"

var allowedStandardImports = []string{
	"bytes", "cmp", "context", "errors", "fmt", "iter", "maps", "math",
	"regexp", "slices", "sort", "strconv", "strings", "time", "unicode", "unicode/utf8",
}

var allowedTaskImports = []string{"crypto/sha256", "encoding/binary", "encoding/csv", "encoding/json"}

var allowedModuleImports = []string{"platform", "factory", "store", "store/tables", "flags", "services/...", "lib/..."}

func checkHelperImports(root string, sharedTables []string, registry flagRegistry) error {
	for _, name := range []string{"lib", "services"} {
		directory := filepath.Join(root, name)
		err := filepath.WalkDir(directory, func(filename string, entry fs.DirEntry, err error) error {
			if filename == directory && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			if name == "services" && entry.IsDir() && filename != directory {
				relative, relError := filepath.Rel(directory, filename)
				if relError != nil {
					return relError
				}
				parts := strings.Split(filepath.ToSlash(relative), "/")
				if len(parts) == 2 && parts[1] == "client" {
					return filepath.SkipDir
				}
			}
			if entry.Type()&fs.ModeSymlink != 0 {
				return fmt.Errorf("%s: symbolic links are not allowed in contract packages", filename)
			}
			if entry.IsDir() || !strings.HasSuffix(filename, ".go") || strings.HasSuffix(filename, "_test.go") {
				return nil
			}
			positions := token.NewFileSet()
			file, err := parser.ParseFile(positions, filename, nil, 0)
			if err != nil {
				return err
			}
			if err := checkContractImports(filename, file.Imports); err != nil {
				return err
			}
			if err := checkRuntimeClock(positions, file); err != nil {
				return err
			}
			if err := registry.checkReads(positions, file, nil); err != nil {
				return err
			}
			return checkSharedWrites(positions, file, sharedTables, nil)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func checkContractImports(filename string, imports []*ast.ImportSpec) error {
	for _, imported := range imports {
		importPath, err := strconv.Unquote(imported.Path.Value)
		if err != nil {
			return fmt.Errorf("%s: invalid import %s: %w", filename, imported.Path.Value, err)
		}
		if !allowsContractImport(importPath) {
			return fmt.Errorf("%s: import %q is not allowed. Allowed imports: standard library (%s); under %s (%s)",
				filename, importPath, strings.Join(allowedStandardImports, ", ")+"; additionally "+strings.Join(allowedTaskImports, ", "), serviceContractsModule,
				strings.Join(allowedModuleImports, ", "))
		}
	}
	return nil
}

func allowsContractImport(importPath string) bool {
	if slices.Contains(allowedStandardImports, importPath) {
		return true
	}
	if slices.Contains(allowedTaskImports, importPath) {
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

// checkRuntimeClock keeps wall-clock reads and waits under the feature's runtime clock.
func checkRuntimeClock(positions *token.FileSet, file *ast.File) error {
	qualifier := ""
	for _, imported := range file.Imports {
		if importPath, _ := strconv.Unquote(imported.Path.Value); importPath == "time" {
			qualifier = "time"
			if imported.Name != nil {
				qualifier = imported.Name.Name
			}
			break
		}
	}
	if qualifier == "" || qualifier == "_" {
		return nil
	}
	var problem error
	ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
		if problem != nil {
			return false
		}
		var name string
		switch reference := node.(type) {
		case *ast.SelectorExpr:
			packageName, ok := reference.X.(*ast.Ident)
			if ok && packageName.Obj == nil && packageName.Name == qualifier {
				name = reference.Sel.Name
			}
		case *ast.Ident:
			if qualifier == "." && reference.Obj == nil && (len(stack) == 0 || !selectorName(stack[len(stack)-1], reference)) {
				name = reference.Name
			}
		}
		if name == "Now" || name == "Sleep" {
			problem = fmt.Errorf("%s: use the runtime clock (env.Clock or services.Clock) instead of time.%s", positions.Position(node.Pos()), name)
		}
		return problem == nil
	})
	return problem
}
