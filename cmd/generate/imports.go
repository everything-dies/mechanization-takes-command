package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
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

var allowedModuleImports = []string{"platform", "factory", "app", "store", "store/tables", "flags", "services/...", "lib/..."}

func checkHelperImports(root, modulePath string, sharedTables []string, registry flagRegistry) error {
	for _, name := range []string{"lib", "services"} {
		directory := filepath.Join(root, name)
		err := filepath.WalkDir(directory, func(filename string, entry fs.DirEntry, err error) error {
			if filename == directory && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			if entry.Type()&fs.ModeSymlink != 0 {
				return fmt.Errorf("%s: symbolic links are not allowed in contract packages", filename)
			}
			if entry.IsDir() || !strings.HasSuffix(filename, ".go") || strings.HasSuffix(filename, "_test.go") {
				return nil
			}
			if name == "services" && generatedServiceClientFile(directory, filename) {
				return nil
			}
			positions := token.NewFileSet()
			file, err := parser.ParseFile(positions, filename, nil, 0)
			if err != nil {
				return err
			}
			if err := checkContractImports(filename, file.Imports, modulePath); err != nil {
				return err
			}
			if err := checkDirectServiceClient(root, filename, file, modulePath); err != nil {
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

func checkDirectServiceClient(root, filename string, file *ast.File, modulePath string) error {
	clients := map[string]bool{}
	for _, imported := range file.Imports {
		importPath, err := strconv.Unquote(imported.Path.Value)
		if err != nil {
			return err
		}
		local, ok := strings.CutPrefix(importPath, serviceContractsModule+"/")
		if !ok {
			local, ok = strings.CutPrefix(importPath, modulePath+"/")
		}
		if !ok || !strings.HasPrefix(local, "services/") || path.Base(local) != "client" {
			continue
		}
		if imported.Name != nil && imported.Name.Name == "." {
			return fmt.Errorf("%s: dot imports of outside service clients are not allowed", filename)
		}
		alias := ""
		if imported.Name != nil {
			alias = imported.Name.Name
		} else {
			clientDir := filepath.Join(root, filepath.FromSlash(local))
			entries, readError := os.ReadDir(clientDir)
			if readError != nil {
				return fmt.Errorf("%s: read service client package: %w", filename, readError)
			}
			for _, entry := range entries {
				if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
					continue
				}
				parsed, parseError := parser.ParseFile(token.NewFileSet(), filepath.Join(clientDir, entry.Name()), nil, parser.PackageClauseOnly)
				if parseError != nil {
					return parseError
				}
				alias = parsed.Name.Name
				break
			}
			if alias == "" {
				return fmt.Errorf("%s: service client package %q has no Go files", filename, local)
			}
		}
		clients[alias] = true
	}
	var direct ast.Node
	for node := range ast.Preorder(file) {
		selector, ok := node.(*ast.SelectorExpr)
		if ok && selector.Sel.Name == "NewClient" {
			if packageName, ok := selector.X.(*ast.Ident); ok && clients[packageName.Name] {
				direct = selector
				break
			}
		}
	}
	if direct != nil {
		return fmt.Errorf("%s: constructing an outside service client directly is not allowed; use its generated app handle", filename)
	}
	return nil
}

func generatedServiceClientFile(directory, filename string) bool {
	relative, err := filepath.Rel(directory, filename)
	if err != nil {
		return false
	}
	parts := strings.Split(filepath.ToSlash(relative), "/")
	if len(parts) != 3 || parts[1] != "client" || !strings.HasSuffix(parts[2], ".go") {
		return false
	}
	serviceRoot, err := os.OpenRoot(filepath.Join(directory, parts[0]))
	if err != nil {
		return false
	}
	data, readError := serviceRoot.ReadFile("service.json")
	closeError := serviceRoot.Close()
	if readError != nil || closeError != nil {
		return false
	}
	var config struct {
		Protocol string `json:"protocol"`
	}
	if json.Unmarshal(data, &config) != nil || (config.Protocol != "http" && config.Protocol != "grpc") {
		return false
	}
	clientRoot, err := os.OpenRoot(filepath.Join(directory, parts[0], "client"))
	if err != nil {
		return false
	}
	generated, readError := clientRoot.ReadFile(parts[2])
	closeError = clientRoot.Close()
	return readError == nil && closeError == nil && bytes.HasPrefix(generated, []byte("// Code generated "))
}

func checkContractImports(filename string, imports []*ast.ImportSpec, modulePath string) error {
	for _, imported := range imports {
		importPath, err := strconv.Unquote(imported.Path.Value)
		if err != nil {
			return fmt.Errorf("%s: invalid import %s: %w", filename, imported.Path.Value, err)
		}
		if !allowsContractImport(importPath, modulePath) {
			return fmt.Errorf("%s: import %q is not allowed. Allowed imports: standard library (%s); under %s (%s)",
				filename, importPath, strings.Join(allowedStandardImports, ", ")+"; additionally "+strings.Join(allowedTaskImports, ", "), serviceContractsModule,
				strings.Join(allowedModuleImports, ", "))
		}
	}
	return nil
}

func allowsContractImport(importPath, modulePath string) bool {
	if slices.Contains(allowedStandardImports, importPath) {
		return true
	}
	if slices.Contains(allowedTaskImports, importPath) {
		return true
	}
	local, ok := strings.CutPrefix(importPath, serviceContractsModule+"/")
	if !ok && modulePath != "" {
		local, ok = strings.CutPrefix(importPath, modulePath+"/")
		return ok && path.Clean(local) == local && (local == "app" || strings.HasPrefix(local, "services/"))
	}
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
