package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"slices"
	"strconv"
	"strings"
)

// Shared handles can be read directly. Passing the handle itself could give another function write access.
func checkSharedWrites(positions *token.FileSet, file *ast.File, modulePath string, registry []string, declared []string) error {
	aliases := map[string]bool{}
	for _, imported := range file.Imports {
		if path, _ := strconv.Unquote(imported.Path.Value); path == modulePath+"/store/tables" {
			name := "tables"
			if imported.Name != nil {
				name = imported.Name.Name
			}
			aliases[name] = true
		}
	}
	restricted := map[string]string{}
	for _, table := range registry {
		if !slices.Contains(declared, table) {
			restricted[pascal(strings.ReplaceAll(table, "_", "-"))] = table
		}
	}
	if len(restricted) == 0 {
		return nil
	}
	var problem error
	ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
		if problem != nil {
			return false
		}
		var table string
		switch reference := node.(type) {
		case *ast.SelectorExpr:
			packageName, ok := reference.X.(*ast.Ident)
			if ok && packageName.Obj == nil && aliases[packageName.Name] {
				table = restricted[reference.Sel.Name]
			}
		case *ast.Ident:
			if aliases["."] && reference.Obj == nil && (len(stack) == 0 || !selectorName(stack[len(stack)-1], reference)) {
				table = restricted[reference.Name]
			}
		case *ast.CallExpr:
			table = sharedDocumentWrite(reference, registry, declared)
		}
		if table == "" {
			return true
		}
		for index := len(stack) - 1; index >= 0; index-- {
			parent := stack[index]
			switch selector := parent.(type) {
			case *ast.ParenExpr:
				node = parent
				continue
			case *ast.SelectorExpr:
				if selector.X == node && slices.Contains([]string{"C", "Get", "Find", "Each", "Count"}, selector.Sel.Name) {
					table = ""
				}
			}
			break
		}
		if table != "" {
			problem = fmt.Errorf("%s: write access to shared table %q requires a shared declaration", positions.Position(node.Pos()), table)
		}
		return problem == nil
	})
	return problem
}

func selectorName(node ast.Node, name *ast.Ident) bool {
	selector, ok := node.(*ast.SelectorExpr)
	return ok && selector.Sel == name
}

func sharedDocumentWrite(call *ast.CallExpr, registry []string, declared []string) string {
	method, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || (method.Sel.Name != "Put" && method.Sel.Name != "Delete") || len(call.Args) == 0 {
		return ""
	}
	transaction, ok := method.X.(*ast.SelectorExpr)
	if !ok || transaction.Sel.Name != "Tx" {
		return ""
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return ""
	}
	table, _ := strconv.Unquote(literal.Value)
	if slices.Contains(registry, table) && !slices.Contains(declared, table) {
		return table
	}
	return ""
}
