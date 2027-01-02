package factory

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func normalizeAST(decl ast.Decl) ([]byte, error) {
	ast.Inspect(decl, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncDecl:
			x.Doc = nil
		case *ast.GenDecl:
			x.Doc = nil
		case *ast.TypeSpec:
			x.Doc = nil
			x.Comment = nil
		case *ast.ValueSpec:
			x.Doc = nil
			x.Comment = nil
		case *ast.Field:
			x.Doc = nil
			x.Comment = nil
		case *ast.File:
			x.Doc = nil
			x.Comments = nil
		}
		return true
	})

	fset := token.NewFileSet()
	var buf bytes.Buffer
	f := &ast.File{
		Name:  &ast.Ident{Name: "p", NamePos: 1},
		Decls: []ast.Decl{decl},
	}
	if err := printer.Fprint(&buf, fset, f); err != nil {
		return nil, err
	}
	out := buf.String()
	out = strings.TrimPrefix(out, "package p\n")
	return []byte(strings.TrimSpace(out)), nil
}

func hashBytes(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func parseDecl(src string) ast.Decl {
	fset := token.NewFileSet()
	f, _ := parser.ParseFile(fset, "", src, 0)
	return f.Decls[0]
}

func TestTranscriptionNormalization(t *testing.T) {
	base := `package p
// doc
func foo() int {
	return 1
}
`
	withComments := `package p
// doc2
func foo() int {
	// a comment
	return 1
}
`
	shifted := `package p


func helper() {}


// shifted doc
func foo() int {
	return 1
}
`
	changed := `package p
func foo() int {
	return 2
}
`
	b1, _ := normalizeAST(parseDecl(base))
	b2, _ := normalizeAST(parseDecl(withComments))
	fsetShift := token.NewFileSet()
	fShift, err := parser.ParseFile(fsetShift, "", shifted, 0)
	if err != nil {
		t.Fatal(err)
	}
	bShift, err := normalizeAST(fShift.Decls[1])
	if err != nil {
		t.Fatal(err)
	}
	b3, _ := normalizeAST(parseDecl(changed))

	if string(b1) != string(b2) {
		t.Fatalf("hashes differ for comment changes")
	}
	if string(b1) != string(bShift) {
		t.Fatalf("hashes differ for line-number shifts:\n%s\nvs\n%s", b1, bShift)
	}
	if string(b1) == string(b3) {
		t.Fatalf("hashes match for semantic changes")
	}
}

type symbolRef struct {
	name string
	file string
	decl ast.Decl
}

type LockSymbol struct {
	Name       string `json:"name"`
	File       string `json:"file"`
	Provenance string `json:"provenance"`
	ASTSha256  string `json:"ast_sha256"`
}

type SpecLock struct {
	Spec       string       `json:"spec"`
	SpecSha256 string       `json:"spec_sha256"`
	Cfg        string       `json:"cfg"`
	CfgSha256  string       `json:"cfg_sha256"`
	Symbols    []LockSymbol `json:"symbols"`
}

type LockFile struct {
	Version int        `json:"version"`
	Specs   []SpecLock `json:"specs"`
}

func getFileHash(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
	return hashBytes([]byte(strings.TrimSpace(string(b))))
}

func parseTLAConstants(t *testing.T, path string) ([]string, []string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	parseSet := func(name string) []string {
		re := regexp.MustCompile(`(?s)` + name + `\s*==\s*\{(.*?)\}`)
		m := re.FindStringSubmatch(s)
		if len(m) < 2 {
			return nil
		}
		parts := strings.Split(m[1], ",")
		var res []string
		for _, p := range parts {
			p = strings.TrimSpace(p)
			p = strings.Trim(p, `"`)
			if p != "" {
				res = append(res, p)
			}
		}
		slices.Sort(res)
		return res
	}
	return parseSet("States"), parseSet("Triggers")
}

func parseGoConstants(names []string, symbols map[string]symbolRef) []string {
	var res []string
	for _, name := range names {
		sym, ok := symbols[name]
		if !ok {
			continue
		}
		gen, ok := sym.decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			vspec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, n := range vspec.Names {
				if n.Name == name {
					if i < len(vspec.Values) {
						if blit, ok := vspec.Values[i].(*ast.BasicLit); ok {
							val := strings.Trim(blit.Value, `"`)
							res = append(res, val)
						}
					}
				}
			}
		}
	}
	slices.Sort(res)
	return res
}

func collectSymbols(t *testing.T, symbols map[string]symbolRef, roots []string, allowedFiles []string, specName string) []LockSymbol {
	visited := make(map[string]string)
	var queue []string

	for _, root := range roots {
		if _, ok := symbols[root]; !ok {
			t.Fatalf("root symbol not found: %s", root)
		}
		visited[root] = specName + " -> " + root
		queue = append(queue, root)
	}

	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]

		sym := symbols[curr]
		var idents []string
		ast.Inspect(sym.decl, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok {
				idents = append(idents, id.Name)
			}
			return true
		})

		for _, id := range idents {
			var targets []string
			if targetSym, ok := symbols[id]; ok && slices.Contains(allowedFiles, targetSym.file) {
				targets = append(targets, id)
			}
			for sName, sSym := range symbols {
				if slices.Contains(allowedFiles, sSym.file) && strings.HasSuffix(sName, "."+id) {
					targets = append(targets, sName)
				}
			}

			for _, target := range targets {
				if _, ok := visited[target]; !ok {
					visited[target] = visited[curr] + " -> " + target
					queue = append(queue, target)
				}
			}
		}
	}

	res := make([]LockSymbol, 0, len(visited))
	for name, prov := range visited {
		sym := symbols[name]
		norm, err := normalizeAST(sym.decl)
		if err != nil {
			t.Fatal(err)
		}
		res = append(res, LockSymbol{
			Name:       name,
			File:       sym.file,
			Provenance: prov,
			ASTSha256:  hashBytes(norm),
		})
	}

	slices.SortFunc(res, func(a, b LockSymbol) int {
		return strings.Compare(a.Name, b.Name)
	})
	return res
}

func TestSpecTranscriptionLock(t *testing.T) {
	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}

	symbols := make(map[string]symbolRef)
	for _, filename := range files {
		if strings.HasSuffix(filename, "_test.go") {
			continue
		}
		f, parseErr := parser.ParseFile(fset, filename, nil, 0)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		base := filepath.Base(filename)
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				name := d.Name.Name
				if d.Recv != nil && len(d.Recv.List) > 0 {
					recvType := d.Recv.List[0].Type
					if star, ok := recvType.(*ast.StarExpr); ok {
						recvType = star.X
					}
					if idx, ok := recvType.(*ast.IndexListExpr); ok {
						recvType = idx.X
					} else if idx, ok := recvType.(*ast.IndexExpr); ok {
						recvType = idx.X
					}
					if id, ok := recvType.(*ast.Ident); ok {
						name = id.Name + "." + name
					} else if sel, ok := recvType.(*ast.SelectorExpr); ok {
						name = sel.Sel.Name + "." + name
					}
				}
				symbols[name] = symbolRef{name, base, d}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.ValueSpec:
						for _, n := range s.Names {
							// Deep copy the decl to isolate this single spec
							dCopy := &ast.GenDecl{Tok: d.Tok, Specs: []ast.Spec{s}}
							symbols[n.Name] = symbolRef{n.Name, base, dCopy}
						}
					case *ast.TypeSpec:
						dCopy := &ast.GenDecl{Tok: d.Tok, Specs: []ast.Spec{s}}
						symbols[s.Name.Name] = symbolRef{s.Name.Name, base, dCopy}
					}
				}
			}
		}
	}

	flowStates, flowTriggers := parseTLAConstants(t, "../specs/tla/DurableFlow.tla")
	flowGoStatesNames := []string{"flowPending", "flowRunning", "flowReady", "flowCompleted", "flowApplied", "flowDiscarded", "flowFailed", "flowTimedOut"}
	flowGoTriggersNames := []string{"flowDispatch", "flowDispatchFailed", "flowComplete", "flowCompleteForReview", "flowOutsideFailure", "flowExpire", "flowApply", "flowDiscard"}

	flowGoStates := parseGoConstants(flowGoStatesNames, symbols)
	flowGoTriggers := parseGoConstants(flowGoTriggersNames, symbols)

	if !slices.Equal(flowStates, flowGoStates) {
		t.Fatalf("DurableFlow States mismatch: TLA+ %v vs Go %v", flowStates, flowGoStates)
	}
	if !slices.Equal(flowTriggers, flowGoTriggers) {
		t.Fatalf("DurableFlow Triggers mismatch: TLA+ %v vs Go %v", flowTriggers, flowGoTriggers)
	}

	spec1Roots := slices.Concat(flowGoStatesNames, flowGoTriggersNames)
	spec1Roots = append(spec1Roots, "invalidFlowState", "terminalFlowStates", "flowMachine", "checkFlowVersion", "flowExpired", "FlowEndpoint.transitionFlow", "FlowEndpoint.commitFlow", "FlowEndpoint.fireFlow")
	spec1Symbols := collectSymbols(t, symbols, spec1Roots, []string{"flow_state.go", "flow.go"}, "DurableFlow.tla")

	spec2Roots := []string{"isTransientRelayStoreError", "Runtime.relay", "Runtime.finishRelay", "Runtime.relayTransaction"}
	spec2Symbols := collectSymbols(t, symbols, spec2Roots, []string{"relay.go"}, "OutboxRelay.tla")

	lock := LockFile{
		Version: 1,
		Specs: []SpecLock{
			{
				Spec:       "specs/tla/DurableFlow.tla",
				SpecSha256: getFileHash(t, "../specs/tla/DurableFlow.tla"),
				Cfg:        "specs/tla/DurableFlow.cfg",
				CfgSha256:  getFileHash(t, "../specs/tla/DurableFlow.cfg"),
				Symbols:    spec1Symbols,
			},
			{
				Spec:       "specs/tla/OutboxRelay.tla",
				SpecSha256: getFileHash(t, "../specs/tla/OutboxRelay.tla"),
				Cfg:        "specs/tla/OutboxRelay.cfg",
				CfgSha256:  getFileHash(t, "../specs/tla/OutboxRelay.cfg"),
				Symbols:    spec2Symbols,
			},
		},
	}

	slices.SortFunc(lock.Specs, func(a, b SpecLock) int {
		return strings.Compare(a.Spec, b.Spec)
	})

	var lockBuf bytes.Buffer
	enc := json.NewEncoder(&lockBuf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(lock); encErr != nil {
		t.Fatal(encErr)
	}
	lockBytes := lockBuf.Bytes()

	lockPath := "../specs/tla/transcription.lock"

	if os.Getenv("UPDATE_TRANSCRIPTION_LOCK") == "1" {
		if writeErr := os.WriteFile(filepath.Clean(lockPath), lockBytes, 0600); writeErr != nil {
			t.Fatal(writeErr)
		}
		return
	}

	existingBytes, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("failed to read lockfile: %v\nRun UPDATE_TRANSCRIPTION_LOCK=1 go test ./factory -run TestSpecTranscriptionLock", err)
	}

	if !bytes.Equal(lockBytes, existingBytes) {
		var existing LockFile
		_ = json.Unmarshal(existingBytes, &existing)
		existingSpecs := make(map[string]SpecLock, len(existing.Specs))
		for _, sp := range existing.Specs {
			existingSpecs[sp.Spec] = sp
		}
		for _, cur := range lock.Specs {
			prev, ok := existingSpecs[cur.Spec]
			if !ok {
				t.Errorf("spec added: %s", cur.Spec)
				continue
			}
			if prev.SpecSha256 != cur.SpecSha256 {
				t.Errorf("spec file drifted: %s (expected %s, got %s)", cur.Spec, prev.SpecSha256, cur.SpecSha256)
			}
			if prev.CfgSha256 != cur.CfgSha256 {
				t.Errorf("cfg file drifted: %s (expected %s, got %s)", cur.Cfg, prev.CfgSha256, cur.CfgSha256)
			}
			prevSyms := make(map[string]LockSymbol, len(prev.Symbols))
			for _, s := range prev.Symbols {
				prevSyms[s.Name] = s
			}
			seen := make(map[string]bool, len(cur.Symbols))
			for _, s := range cur.Symbols {
				seen[s.Name] = true
				old, had := prevSyms[s.Name]
				if !had {
					t.Errorf("[%s] symbol added: %s (%s) provenance=%q", cur.Spec, s.Name, s.File, s.Provenance)
				} else if old.ASTSha256 != s.ASTSha256 {
					t.Errorf("[%s] symbol drifted: %s (%s) provenance=%q expected=%s actual=%s", cur.Spec, s.Name, s.File, s.Provenance, old.ASTSha256, s.ASTSha256)
				}
			}
			for _, old := range prev.Symbols {
				if !seen[old.Name] {
					t.Errorf("[%s] symbol removed: %s (%s) provenance=%q", cur.Spec, old.Name, old.File, old.Provenance)
				}
			}
		}
		t.Fatalf("transcription lock drift detected; re-audit the TLA+ spec against Go and run: UPDATE_TRANSCRIPTION_LOCK=1 go test ./factory -run TestSpecTranscriptionLock")
	}
}
