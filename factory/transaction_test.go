package factory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

func TestOnlyRuntimeAndSagaBookkeepingOpenStoreTransactions(test *testing.T) {
	files := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		test.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, name, nil, parser.SkipObjectResolution)
		if err != nil {
			test.Fatal(err)
		}
		for _, declaration := range file.Decls {
			if permitsStoreTransaction(declaration) {
				continue
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == "Transaction" {
					test.Errorf("%s: use Runtime.transaction to give an author a transaction", files.Position(selector.Pos()))
				}
				return true
			})
		}
	}
}

func permitsStoreTransaction(declaration ast.Decl) bool {
	function, ok := declaration.(*ast.FuncDecl)
	if !ok || function.Recv == nil {
		return false
	}
	pointer, ok := function.Recv.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch receiver := pointer.X.(type) {
	case *ast.Ident:
		return receiver.Name == "Runtime" && function.Name.Name == "transaction"
	case *ast.IndexExpr:
		name, ok := receiver.X.(*ast.Ident)
		return ok && name.Name == "Runner" && (function.Name.Name == "Run" || function.Name.Name == "save" ||
			function.Name.Name == "recover" || function.Name.Name == "resume")
	}
	return false
}
