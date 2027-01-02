package main

import (
	"encoding/json"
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

	"golang.org/x/tools/go/packages"
)

// TrustedBaseEntry describes an escape hatch or a reachable ambient effect.
type TrustedBaseEntry struct {
	Category string   `json:"category"`
	Severity string   `json:"severity"`
	Feature  string   `json:"feature,omitempty"`
	File     string   `json:"file"`
	Line     int      `json:"line,omitempty"`
	Detail   string   `json:"detail"`
	Chain    []string `json:"chain,omitempty"`
}

type effectFunction struct {
	file    string
	decl    *ast.FuncDecl
	imports map[string]string
}

func collectTrustedBase(root, featuresDir string, items []auditedFeature) ([]TrustedBaseEntry, error) {
	var entries []TrustedBaseEntry
	var err error
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	featuresDir, err = filepath.Abs(featuresDir)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	funcs := map[string]effectFunction{}
	modulePath, _, _ := module(root)
	err = filepath.WalkDir(root, func(filename string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, relErr := filepath.Rel(root, filename)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "vendor" || rel == "store/core-schema" || rel == "store/internal/sqlc" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") || d.Name() == "zz_generated.go" {
			return nil
		}
		file, parseErr := parser.ParseFile(fset, filename, nil, parser.ParseComments)
		if parseErr != nil {
			return parseErr
		}
		if ast.IsGenerated(file) {
			return nil
		}
		suppressions := map[int]string{}
		for _, group := range file.Comments {
			for _, c := range group.List {
				text := strings.TrimSpace(c.Text)
				if strings.HasPrefix(strings.ToLower(text), "//nolint") {
					entries = append(entries, TrustedBaseEntry{Category: "nolint_directive", Severity: "HIGH", File: rel, Line: fset.Position(c.Pos()).Line, Detail: text})
				}
				if strings.HasPrefix(text, "// mtc:allow unscoped_env ") {
					reason := strings.TrimSpace(strings.TrimPrefix(text, "// mtc:allow unscoped_env "))
					if reason != "" {
						line := fset.Position(c.Pos()).Line
						suppressions[line] = reason
						suppressions[line+1] = reason
					}
				}
			}
		}
		if strings.HasPrefix(rel, "services/") && strings.Contains(rel, "/client/") {
			return nil
		}
		dir := path.Dir(rel)
		imports := map[string]string{}
		for _, spec := range file.Imports {
			imp, unquoteErr := strconv.Unquote(spec.Path.Value)
			if unquoteErr != nil {
				return unquoteErr
			}
			alias := path.Base(imp)
			if imp == "math/rand/v2" {
				alias = "rand"
			}
			if spec.Name != nil {
				alias = spec.Name.Name
			}
			imports[alias] = imp
		}
		if strings.HasPrefix(rel, "features/") {
			ast.Inspect(file, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						if id, ok := sel.X.(*ast.Ident); ok {
							pkg := imports[id.Name]
							if (pkg == "os" && (sel.Sel.Name == "Getenv" || sel.Sel.Name == "LookupEnv" || sel.Sel.Name == "Environ")) ||
								(pkg == "syscall" && sel.Sel.Name == "Getenv") {
								pos := fset.Position(call.Pos())
								if reason, allowed := suppressions[pos.Line]; allowed {
									entries = append(entries, TrustedBaseEntry{
										Category: "unscoped_env_suppressed",
										Severity: "INFO",
										File:     rel,
										Line:     pos.Line,
										Detail:   fmt.Sprintf("suppressed %s.%s (%s)", pkg, sel.Sel.Name, reason),
									})
								} else {
									entries = append(entries, TrustedBaseEntry{
										Category: "UNSCOPED_ENV_ACCESS",
										Severity: "ERROR",
										File:     rel,
										Line:     pos.Line,
										Detail:   fmt.Sprintf("direct call to %s.%s inside features/", pkg, sel.Sel.Name),
									})
								}
							}
						}
					}
				}
				return true
			})
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			key := dir + "." + fn.Name.Name
			if fn.Recv != nil {
				receiver := localType(fn.Recv.List[0].Type, dir, imports, modulePath)
				if receiver == "" {
					continue
				}
				key = receiver + "." + fn.Name.Name
			}
			funcs[key] = effectFunction{file: rel, decl: fn, imports: imports}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	services, err := filepath.Glob(filepath.Join(root, "services", "*", "service.json"))
	if err != nil {
		return nil, err
	}
	for _, filename := range services {
		raw, err := os.ReadFile(filepath.Clean(filename))
		if err != nil {
			return nil, err
		}
		var svc struct {
			Protocol  string `json:"protocol"`
			Interface string `json:"interface"`
		}
		if err := json.Unmarshal(raw, &svc); err != nil {
			return nil, fmt.Errorf("%s: %w", filename, err)
		}
		if svc.Protocol == "adapter" {
			name := filepath.Base(filepath.Dir(filename))
			entries = append(entries, TrustedBaseEntry{Category: "adapter_boundary", Severity: "MEDIUM", Feature: name, File: path.Join("services", name, "service.json"), Detail: "unverified Go adapter interface " + svc.Interface})
		}
	}
	starts := []string{"Validate", "Authorize", "Same", "Bind", "Steps", "Apply", "Claim", "Process", "Begin", "OnPollDone", "CheckAccess", "Handle", "Project"}
	for _, item := range items {
		if item.feature.Auth != nil && item.feature.Auth.kind() == "none" {
			entries = append(entries, TrustedBaseEntry{Category: "public_route", Severity: "LOW", Feature: item.name, File: path.Join("features", item.name, "feature.json"), Detail: "unauthenticated public route"})
		}
		dir, err := filepath.Rel(root, filepath.Join(featuresDir, item.name))
		if err != nil {
			return nil, err
		}
		dir = filepath.ToSlash(dir)
		if fn, ok := funcs[dir+".Authorize"]; ok && fn.file == path.Join(dir, "contracts.go") && isAuthorizeNoop(&packages.Package{Syntax: []*ast.File{{Decls: []ast.Decl{fn.decl}}}}) {
			entries = append(entries, TrustedBaseEntry{Category: "authorize_noop", Severity: "MEDIUM", Feature: item.name, File: fn.file, Line: fset.Position(fn.decl.Pos()).Line, Detail: "Authorize contract unconditionally returns nil"})
		}
		var visit func(string, []string, map[string]bool)
		visit = func(key string, chain []string, visiting map[string]bool) {
			fn, ok := funcs[key]
			if !ok || visiting[key] {
				return
			}
			visiting[key] = true
			defer delete(visiting, key)
			chain = append(chain, key)
			emit := func(kind, target string, pos token.Pos) {
				c := append(slices.Clone(chain), target)
				entries = append(entries, TrustedBaseEntry{Category: "transitive_effect", Severity: "HIGH", Feature: item.name, File: fn.file, Line: fset.Position(pos).Line, Chain: c, Detail: kind + " via " + strings.Join(c, " -> ")})
			}
			clients := httpClients(fn)
			receivers := localReceivers(fn, modulePath)
			ast.Inspect(fn.decl.Body, func(n ast.Node) bool {
				if goStmt, ok := n.(*ast.GoStmt); ok {
					emit("goroutine_spawn", "go", goStmt.Go)
				}
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch target := call.Fun.(type) {
				case *ast.Ident:
					visit(path.Dir(fn.file)+"."+target.Name, chain, visiting)
				case *ast.SelectorExpr:
					if client, ok := target.X.(*ast.SelectorExpr); ok {
						if id, ok := client.X.(*ast.Ident); ok && id.Obj == nil && fn.imports[id.Name] == "net/http" && client.Sel.Name == "DefaultClient" && slices.Contains([]string{"Do", "Get", "Post", "PostForm", "Head"}, target.Sel.Name) {
							emit("network_io", "net/http.DefaultClient."+target.Sel.Name, call.Pos())
						}
					}
					id, ok := target.X.(*ast.Ident)
					if ok && receivers[id.Name] != "" {
						visit(receivers[id.Name]+"."+target.Sel.Name, chain, visiting)
					}
					if ok && clients[id.Name] && slices.Contains([]string{"Do", "Get", "Post", "PostForm", "Head"}, target.Sel.Name) {
						emit("network_io", "net/http.Client."+target.Sel.Name, call.Pos())
					}
					if !ok || id.Obj != nil {
						return true
					}
					imp, ok := fn.imports[id.Name]
					if !ok {
						return true
					}
					name := target.Sel.Name
					if kind := ambientEffect(imp, name); kind != "" {
						emit(kind, imp+"."+name, call.Pos())
					}
					if local, ok := strings.CutPrefix(imp, modulePath+"/"); ok && modulePath != "" {
						visit(local+"."+name, chain, visiting)
					}
				}
				return true
			})
		}
		for _, start := range starts {
			visit(dir+"."+start, nil, map[string]bool{})
		}
	}
	slices.SortFunc(entries, func(a, b TrustedBaseEntry) int {
		for _, p := range [][2]string{{a.Category, b.Category}, {a.Severity, b.Severity}, {a.Feature, b.Feature}, {a.File, b.File}} {
			if c := strings.Compare(p[0], p[1]); c != 0 {
				return c
			}
		}
		if a.Line != b.Line {
			return a.Line - b.Line
		}
		return strings.Compare(a.Detail, b.Detail)
	})
	return entries, nil
}

func ambientEffect(pkg, name string) string {
	switch pkg {
	case "time":
		if slices.Contains([]string{"Sleep", "After", "NewTimer", "NewTicker"}, name) {
			return "blocking_sleep"
		}
		if slices.Contains([]string{"Now", "Since", "Until"}, name) {
			return "wall_clock"
		}
	case "net/http":
		if slices.Contains([]string{"Get", "Post", "PostForm", "Head", "ListenAndServe", "ListenAndServeTLS"}, name) {
			return "network_io"
		}
	case "net":
		if strings.HasPrefix(name, "Dial") || strings.HasPrefix(name, "Listen") || strings.HasPrefix(name, "Lookup") {
			return "network_io"
		}
	case "net/rpc", "crypto/tls":
		if strings.HasPrefix(name, "Dial") || strings.HasPrefix(name, "Listen") || name == "Call" {
			return "network_io"
		}
	case "os":
		if slices.Contains([]string{"Getenv", "LookupEnv", "Setenv", "ReadFile", "WriteFile"}, name) || strings.HasPrefix(name, "Open") || strings.HasPrefix(name, "Create") || strings.HasPrefix(name, "Remove") {
			return "os_fs_env"
		}
	case "os/exec":
		return "os_fs_env"
	case "math/rand", "math/rand/v2":
		return "nondeterministic_rand"
	}
	return ""
}

func httpClients(fn effectFunction) map[string]bool {
	clients := map[string]bool{}
	var isClient func(ast.Expr) bool
	isClient = func(expr ast.Expr) bool {
		switch e := expr.(type) {
		case *ast.StarExpr:
			return isClient(e.X)
		case *ast.UnaryExpr:
			return isClient(e.X)
		case *ast.CompositeLit:
			return isClient(e.Type)
		case *ast.Ident:
			return e.Obj != nil && clients[e.Name]
		case *ast.SelectorExpr:
			id, ok := e.X.(*ast.Ident)
			return ok && id.Obj == nil && fn.imports[id.Name] == "net/http" && (e.Sel.Name == "Client" || e.Sel.Name == "DefaultClient")
		}
		return false
	}
	addFields := func(fields *ast.FieldList) {
		if fields == nil {
			return
		}
		for _, field := range fields.List {
			if isClient(field.Type) {
				for _, id := range field.Names {
					if id.Obj != nil {
						clients[id.Name] = true
					}
				}
			}
		}
	}
	addFields(fn.decl.Type.Params)
	ast.Inspect(fn.decl.Body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.ValueSpec:
			for i, id := range n.Names {
				if id.Obj != nil && (isClient(n.Type) || (i < len(n.Values) && isClient(n.Values[i]))) {
					clients[id.Name] = true
				}
			}
		case *ast.AssignStmt:
			for i, lhs := range n.Lhs {
				if id, ok := lhs.(*ast.Ident); ok && id.Obj != nil && i < len(n.Rhs) && isClient(n.Rhs[i]) {
					clients[id.Name] = true
				}
			}
		}
		return true
	})
	return clients
}

// localType resolves syntactically explicit workspace types for concrete method calls.
func localType(expr ast.Expr, dir string, imports map[string]string, modulePath string) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return localType(e.X, dir, imports, modulePath)
	case *ast.UnaryExpr:
		return localType(e.X, dir, imports, modulePath)
	case *ast.CompositeLit:
		return localType(e.Type, dir, imports, modulePath)
	case *ast.Ident:
		return dir + "." + e.Name
	case *ast.SelectorExpr:
		if id, ok := e.X.(*ast.Ident); ok && modulePath != "" {
			if local, ok := strings.CutPrefix(imports[id.Name], modulePath+"/"); ok {
				return local + "." + e.Sel.Name
			}
		}
	}
	return ""
}

func localReceivers(fn effectFunction, modulePath string) map[string]string {
	out := map[string]string{}
	dir := path.Dir(fn.file)
	addFields := func(fields *ast.FieldList) {
		if fields == nil {
			return
		}
		for _, field := range fields.List {
			typ := localType(field.Type, dir, fn.imports, modulePath)
			if typ != "" {
				for _, id := range field.Names {
					out[id.Name] = typ
				}
			}
		}
	}
	addFields(fn.decl.Recv)
	addFields(fn.decl.Type.Params)
	ast.Inspect(fn.decl.Body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.ValueSpec:
			for i, id := range n.Names {
				typ := localType(n.Type, dir, fn.imports, modulePath)
				if typ == "" && i < len(n.Values) {
					if _, ok := n.Values[i].(*ast.Ident); !ok {
						typ = localType(n.Values[i], dir, fn.imports, modulePath)
					}
				}
				if typ != "" {
					out[id.Name] = typ
				}
			}
		case *ast.AssignStmt:
			for i, lhs := range n.Lhs {
				if id, ok := lhs.(*ast.Ident); ok && i < len(n.Rhs) {
					if _, ok := n.Rhs[i].(*ast.Ident); !ok {
						if typ := localType(n.Rhs[i], dir, fn.imports, modulePath); typ != "" {
							out[id.Name] = typ
						}
					}
				}
			}
		}
		return true
	})
	return out
}
