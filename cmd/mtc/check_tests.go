package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
)

type TestHygieneFinding struct {
	File       string `json:"file"`
	Line       int    `json:"line"`
	Severity   string `json:"severity"`
	Code       string `json:"code"`
	Detail     string `json:"detail"`
	Suggestion string `json:"suggestion"`
}

type TestHygieneReport struct {
	FilesChecked int                  `json:"filesChecked"`
	Warnings     int                  `json:"warnings"`
	Suppressed   int                  `json:"suppressed"`
	Findings     []TestHygieneFinding `json:"findings"`
}

func checkTestHygiene(root string) (TestHygieneReport, error) {
	var rep TestHygieneReport
	fset := token.NewFileSet()

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "node_modules" || name == "testdata" || name == "dist" || name == "build" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}

		rep.FilesChecked++

		node, _ := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if node == nil {
			return nil
		}

		pkgLine := fset.Position(node.Package).Line
		var fileHeaderComments []*ast.Comment
		var otherComments []*ast.Comment
		if node.Comments != nil {
			for _, cg := range node.Comments {
				for _, c := range cg.List {
					if fset.Position(c.Pos()).Line < pkgLine {
						fileHeaderComments = append(fileHeaderComments, c)
					}
					otherComments = append(otherComments, c)
				}
			}
		}

		timeAlias := "time"
		for _, imp := range node.Imports {
			val := strings.Trim(imp.Path.Value, `"`)
			if val == "time" {
				if imp.Name != nil {
					if imp.Name.Name == "_" || imp.Name.Name == "." {
						timeAlias = ""
					} else {
						timeAlias = imp.Name.Name
					}
				}
				break
			}
		}

		if timeAlias == "" {
			return nil
		}

		ast.Inspect(node, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
					if id, ok := sel.X.(*ast.Ident); ok {
						if id.Name == timeAlias && sel.Sel.Name == "Sleep" {
							pos := fset.Position(call.Pos())
							suppressed := false
							for _, c := range fileHeaderComments {
								if strings.Contains(c.Text, "// mtc:allow test_sleep") {
									suppressed = true
									break
								}
							}
							if !suppressed {
								for _, c := range otherComments {
									cLine := fset.Position(c.Pos()).Line
									if (cLine == pos.Line || cLine == pos.Line-1) && strings.Contains(c.Text, "// mtc:allow test_sleep") {
										suppressed = true
										break
									}
								}
							}

							if suppressed {
								rep.Suppressed++
							} else {
								relPath, _ := filepath.Rel(root, path)
								rep.Findings = append(rep.Findings, TestHygieneFinding{
									File:       filepath.ToSlash(relPath),
									Line:       pos.Line,
									Severity:   "WARNING",
									Code:       "NO_TEST_SLEEP",
									Detail:     "Found time.Sleep in test",
									Suggestion: "Use fake.Clock, sim.Clock (mtc add sim), or testing/synctest instead of wall-clock time.Sleep in tests.",
								})
								rep.Warnings++
							}
						}
					}
				}
			}
			return true
		})

		return nil
	})

	if err != nil {
		return rep, err
	}

	sort.SliceStable(rep.Findings, func(i, j int) bool {
		if rep.Findings[i].File != rep.Findings[j].File {
			return rep.Findings[i].File < rep.Findings[j].File
		}
		return rep.Findings[i].Line < rep.Findings[j].Line
	})

	return rep, nil
}
