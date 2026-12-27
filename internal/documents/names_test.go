package documents

import (
	"go/ast"
	"go/constant"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

func TestRuntimeDocumentNamesUseReservedPrefix(test *testing.T) {
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, "names.go", nil, parser.SkipObjectResolution)
	if err != nil {
		test.Fatal(err)
	}
	configuration := types.Config{Importer: importer.Default()}
	packageInfo, err := configuration.Check("documents", files, []*ast.File{file}, nil)
	if err != nil {
		test.Fatal(err)
	}
	for _, name := range packageInfo.Scope().Names() {
		value, ok := packageInfo.Scope().Lookup(name).(*types.Const)
		if ok && (value.Val().Kind() != constant.String || !strings.HasPrefix(constant.StringVal(value.Val()), Prefix)) {
			test.Errorf("runtime document constant %s = %s lacks prefix %q", name, value.Val(), Prefix)
		}
	}
	for _, name := range []string{Idempotency, Handled, Sagas, Schedule} {
		if !Reserved(name) {
			test.Errorf("runtime document name %q is not reserved", name)
		}
	}
	if !Reserved(Prefix + "future-kind") {
		test.Error("the runtime prefix does not reserve a future document name")
	}
}
