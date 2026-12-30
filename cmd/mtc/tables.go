package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"text/template"

	"github.com/everything-dies/mechanization-takes-command/internal/migrations"
	"github.com/jinzhu/inflection"
	pgquery "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type catalogColumn struct {
	Name    string
	NotNull bool `json:"not_null"`
	IsArray bool `json:"is_array"`
	Type    struct{ Name, Schema string }
}

type catalogTable struct {
	Rel     struct{ Name string }
	Columns []catalogColumn
}

type schemaCatalog struct {
	Catalog struct {
		Schemas []struct {
			Name   string
			Tables []catalogTable
		}
	}
}

type tableColumn struct {
	Name, Field, Type string
}

type tableHandle struct {
	Name, Handle, Model, ColumnType string
	Tenant                          bool
	Columns                         []tableColumn
}

var tableNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

var flowTables = []string{"flow_runs", "flow_guards", "flow_run_tenants"}

var runtimeTables = []string{
	"documents", "outbox_messages", "outbox_deliveries", "replace_guards", "tracked_operations",
	"tracked_capacity_slots", "consumer_stamps", "ensure_intents", "agent_credentials", "access_audit",
}

func generateTables(directory, modulePath string) error {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if queryError := checkAuthorQueries(root); queryError != nil {
		return queryError
	}
	catalog, err := root.ReadFile("tables/zz_catalog.json")
	if err != nil {
		return err
	}
	models, err := root.ReadFile("internal/sqlc/zz_models.go")
	if err != nil {
		return err
	}
	registry, err := root.ReadFile("shared.json")
	if err != nil {
		return err
	}
	shared, err := decodeSharedTables(registry)
	if err != nil {
		return err
	}

	core, err := migrationSQL(migrations.Files, "*.sql")
	if err != nil {
		return err
	}
	consumer, err := migrationSQL(root.FS(), "migrations/*.sql")
	if err != nil {
		return err
	}
	schema, err := tableSchema(core + consumer)
	if err != nil {
		return err
	}
	result, err := renderTables(catalog, models, schema, shared, modulePath)
	if err != nil {
		return err
	}
	guards := map[string][]string{}
	for name, definition := range schema {
		if len(definition.guarded) != 0 {
			guards[name] = definition.guarded
		}
	}
	guardJSON, err := json.MarshalIndent(guards, "", "  ")
	if err != nil {
		return err
	}
	if err := root.WriteFile("tables/zz_tables.go", result, 0o600); err != nil {
		return err
	}
	return root.WriteFile("tables/zz_guards.json", append(guardJSON, '\n'), 0o600)
}

func migrationSQL(files fs.FS, pattern string) (string, error) {
	names, err := fs.Glob(files, pattern)
	if err != nil {
		return "", err
	}
	var sql strings.Builder
	for _, name := range names {
		source, err := fs.ReadFile(files, name)
		if err != nil {
			return "", err
		}
		up, _, _ := bytes.Cut(source, []byte("-- +goose Down"))
		sql.Write(up)
		sql.WriteByte('\n')
	}
	return sql.String(), nil
}

func emitCoreSchema(directory string) error {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err = checkAuthorQueries(root); err != nil {
		return err
	}
	if err = root.MkdirAll("core-schema", 0700); err != nil {
		return err
	}
	output, err := root.OpenRoot("core-schema")
	if err != nil {
		return err
	}
	defer func() { _ = output.Close() }()
	stale, err := fs.Glob(output.FS(), "*.sql")
	if err != nil {
		return err
	}
	for _, name := range stale {
		if err = output.Remove(name); err != nil {
			return err
		}
	}
	return os.CopyFS(filepath.Join(directory, "core-schema"), migrations.Files)
}

func checkAuthorQueries(root *os.Root) error {
	sql, err := migrationSQL(migrations.Files, "*.sql")
	if err != nil {
		return err
	}
	core, err := tableSchema(sql)
	if err != nil {
		return err
	}
	delete(core, "tenants")
	for _, pattern := range []string{"queries/*.sql", "migrations/*.sql"} {
		files, err := fs.Glob(root.FS(), pattern)
		if err != nil {
			return err
		}
		for _, file := range files {
			source, err := root.ReadFile(file)
			if err != nil {
				return err
			}
			tree, err := pgquery.Parse(string(source))
			if err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			if name := runtimeQueryRelation(tree.ProtoReflect(), core); name != "" {
				return fmt.Errorf("%s: table %q is reserved for the runtime", file, name)
			}
		}
	}
	return nil
}

func runtimeQueryRelation(message protoreflect.Message, core map[string]*tableDefinition) string {
	if relation, ok := message.Interface().(*pgquery.RangeVar); ok {
		name := relation.Relname
		if core[name] != nil || strings.HasPrefix(name, "river_") ||
			name == "goose_db_version" || name == "goose_consumer_version" {
			return name
		}
	}
	var name string
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() != protoreflect.MessageKind {
			return true
		}
		if field.IsList() {
			list := value.List()
			for index := 0; index < list.Len() && name == ""; index++ {
				name = runtimeQueryRelation(list.Get(index).Message(), core)
			}
		} else {
			name = runtimeQueryRelation(value.Message(), core)
		}
		return name == ""
	})
	return name
}

func readSharedTables(directory string) ([]string, error) {
	registry, err := os.ReadFile(filepath.Clean(filepath.Join(directory, "shared.json")))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decodeSharedTables(registry)
}

func decodeSharedTables(registry []byte) ([]string, error) {
	var groups struct{ Shared []string }
	if err := json.Unmarshal(registry, &groups); err != nil {
		return nil, fmt.Errorf("shared.json: %w", err)
	}
	return groups.Shared, nil
}

func renderTables(catalog, models []byte, schema map[string]*tableDefinition, shared []string, modulePath string) ([]byte, error) {
	var request schemaCatalog
	if err := json.Unmarshal(catalog, &request); err != nil {
		return nil, fmt.Errorf("sqlc catalog: %w", err)
	}
	for _, name := range shared {
		if definition := schema[name]; definition != nil {
			if foreignKeyError := definition.checkSharedForeignKeys(schema, shared); foreignKeyError != nil {
				return nil, fmt.Errorf("table %s: %w", name, foreignKeyError)
			}
		}
	}
	modelFile, err := parser.ParseFile(token.NewFileSet(), "zz_models.go", models, 0)
	if err != nil {
		return nil, err
	}
	data := struct {
		StandardImports []string
		Imports         []string
		Tables          []tableHandle
		Models          []string
	}{}
	imports := map[string]string{
		"genruntime": strconv.Quote(coreModule + "/genruntime"),
		"store":      strconv.Quote(coreModule + "/store"),
	}
	var flowModels []string
	for _, name := range flowTables {
		_, model := tableNames(name)
		flowModels = append(flowModels, model)
	}
	for _, declaration := range modelFile.Decls {
		if general, ok := declaration.(*ast.GenDecl); ok && general.Tok == token.TYPE {
			for _, specification := range general.Specs {
				model := specification.(*ast.TypeSpec)
				if model.Name.IsExported() && model.Name.Name != "PushAttempt" && model.Name.Name != "ConsumerStamp" && model.Name.Name != "EnsureIntent" &&
					!slices.Contains(flowModels, model.Name.Name) {
					data.Models = append(data.Models, model.Name.Name)
				}
			}
		}
	}
	modelImports := make(map[string]string, len(modelFile.Imports))
	for _, imported := range modelFile.Imports {
		name := path.Base(strings.Trim(imported.Path.Value, `"`))
		declaration := imported.Path.Value
		if imported.Name != nil {
			name = imported.Name.Name
			declaration = name + " " + declaration
		}
		modelImports[name] = declaration
	}
	for _, namespace := range request.Catalog.Schemas {
		if namespace.Name == "pg_catalog" || namespace.Name == "information_schema" {
			continue
		}
		for _, table := range namespace.Tables {
			name := table.Rel.Name
			if namespace.Name != "public" {
				return nil, fmt.Errorf("table %s.%s: expected public schema", namespace.Name, name)
			}
			if definition := schema[name]; definition != nil && definition.view {
				continue
			}
			// These regional and global platform tables are available only through the runtime.
			if name == "partner_signatures" || name == "push_attempts" || name == "ensure_intents" || name == "agent_credentials" || name == "access_audit" {
				continue
			}
			tenant := !slices.Contains(shared, name)
			if definition := schema[name]; tenant && definition != nil {
				if err := definition.checkTenantUniqueness(); err != nil {
					return nil, fmt.Errorf("table %s: %w", name, err)
				}
			}
			// Framework tables are available only through their adapters.
			if slices.Contains(runtimeTables, name) || slices.Contains(flowTables, name) {
				continue
			}
			if err := checkTable(table, schema[name], tenant); err != nil {
				return nil, fmt.Errorf("table %s: %w", name, err)
			}
			// Only the schedule adapter can change lease and continuation state.
			if name == "schedule_state" {
				continue
			}
			handle, model := tableNames(name)
			fields, err := modelColumns(modelFile, model, modelImports, imports)
			if err != nil {
				return nil, err
			}
			entry := tableHandle{Name: name, Handle: handle, Model: model, ColumnType: strings.ToLower(handle[:1]) + handle[1:] + "Columns", Tenant: tenant}
			for _, column := range table.Columns {
				field, ok := fields[column.Name]
				if !ok {
					return nil, fmt.Errorf("table %s: sqlc model %s has no field for %s", name, model, column.Name)
				}
				if column.Type.Name == "geometry" && field.Type != "platform.Area" {
					return nil, fmt.Errorf("table %s: geometry column %s requires a sqlc override to platform.Area", name, column.Name)
				}
				entry.Columns = append(entry.Columns, field)
			}
			data.Tables = append(data.Tables, entry)
		}
	}
	slices.SortFunc(data.Tables, func(left, right tableHandle) int { return strings.Compare(left.Name, right.Name) })
	if len(data.Tables) == 0 {
		clear(imports)
	}
	if len(data.Models) != 0 {
		imports["sqlc"] = strconv.Quote(modulePath + "/store/internal/sqlc")
	}
	for _, declaration := range slices.Sorted(maps.Values(imports)) {
		importPath := declaration[strings.IndexAny(declaration, "\"`")+1:]
		first, _, _ := strings.Cut(importPath, "/")
		if strings.Contains(first, ".") {
			data.Imports = append(data.Imports, declaration)
		} else {
			data.StandardImports = append(data.StandardImports, declaration)
		}
	}
	slices.Sort(data.Models)
	var generated bytes.Buffer
	if err := tableTemplate.Execute(&generated, data); err != nil {
		return nil, err
	}
	return format.Source(generated.Bytes())
}

func tableNames(name string) (string, string) {
	handle := pascal(strings.ReplaceAll(name, "_", "-"))
	model := pascal(strings.ReplaceAll(inflection.Singular(name), "_", "-"))
	if model == handle {
		model += "Row"
	}
	return handle, model
}

func (feature *Feature) checkRowResource(root string) error {
	if feature.Resource == nil || feature.Resource.Row == "" {
		return nil
	}
	return checkTableHandle(root, "resource.row", feature.Resource.Row)
}

func checkTableHandle(root string, setting string, name string) error {
	if tableNamePattern.MatchString(name) {
		filename := filepath.Join(root, "store", "tables", "zz_tables.go")
		file, err := parser.ParseFile(token.NewFileSet(), filename, nil, 0)
		if err != nil {
			return fmt.Errorf("%s %q: %w", setting, name, err)
		}
		handle, _ := tableNames(name)
		if object := file.Scope.Lookup(handle); object != nil && object.Kind == ast.Var {
			value, _ := object.Decl.(*ast.ValueSpec)
			if value != nil && len(value.Values) == 1 {
				if call, ok := value.Values[0].(*ast.CallExpr); ok && len(call.Args) > 0 {
					if table, ok := call.Args[0].(*ast.BasicLit); ok && table.Value == strconv.Quote(name) {
						return nil
					}
				}
			}
		}
	}
	return fmt.Errorf("%s %q does not name a table in store/tables", setting, name)
}

func tableColumns(root, setting, name string) ([]catalogColumn, error) {
	filename := filepath.Join(root, "store", "tables", "zz_catalog.json")
	raw, err := os.ReadFile(filepath.Clean(filename))
	if err != nil {
		return nil, err
	}
	var catalog schemaCatalog
	if err := json.Unmarshal(raw, &catalog); err != nil {
		return nil, err
	}
	for _, schema := range catalog.Catalog.Schemas {
		if schema.Name != "public" {
			continue
		}
		for _, table := range schema.Tables {
			if table.Rel.Name == name {
				return table.Columns, nil
			}
		}
	}
	return nil, fmt.Errorf("%s %q is missing from the catalog", setting, name)
}

func modelColumns(file *ast.File, model string, modelImports, imports map[string]string) (map[string]tableColumn, error) {
	for _, declaration := range file.Decls {
		general, ok := declaration.(*ast.GenDecl)
		if !ok || general.Tok != token.TYPE {
			continue
		}
		for _, specification := range general.Specs {
			definition, ok := specification.(*ast.TypeSpec)
			if !ok || definition.Name.Name != model {
				continue
			}
			structure, ok := definition.Type.(*ast.StructType)
			if !ok {
				break
			}
			columns := make(map[string]tableColumn, len(structure.Fields.List))
			for _, field := range structure.Fields.List {
				if field.Tag == nil || len(field.Names) != 1 {
					continue
				}
				tag, err := strconv.Unquote(field.Tag.Value)
				if err != nil {
					return nil, err
				}
				name := reflect.StructTag(tag).Get("db")
				var typeName bytes.Buffer
				if err := format.Node(&typeName, token.NewFileSet(), field.Type); err != nil {
					return nil, err
				}
				ast.Inspect(field.Type, func(node ast.Node) bool {
					if selector, ok := node.(*ast.SelectorExpr); ok {
						if qualifier, ok := selector.X.(*ast.Ident); ok {
							imports[qualifier.Name] = modelImports[qualifier.Name]
						}
					}
					return true
				})
				columns[name] = tableColumn{Name: name, Field: field.Names[0].Name, Type: typeName.String()}
			}
			return columns, nil
		}
	}
	return nil, fmt.Errorf("sqlc model %s is missing", model)
}

var tableTemplate = template.Must(template.New("tables").Parse(`// Code generated by cmd/mtc from sqlc. DO NOT EDIT.

// Package tables provides generated handles for service relations.
package tables
{{if or .StandardImports .Imports}}
import (
	{{range .StandardImports}}{{.}}
	{{end}}{{if and .StandardImports .Imports}}
	{{end}}
	{{range .Imports}}{{.}}
	{{end}}
)
{{end}}
{{range .Models}}
// {{.}} is the generated database row model.
type {{.}} = {{if eq . "Tenant"}}store{{else}}sqlc{{end}}.{{.}}
{{end}}
{{range .Tables}}
{{$model := .Model}}
type {{.ColumnType}} struct {
	{{range .Columns}}// {{.Field}} filters and sorts by {{.Name}}.
	{{.Field}} {{if eq .Type "string"}}store.Text[{{$model}}]{{else if eq .Type "platform.Area"}}store.Shape[{{$model}}]{{else}}store.Column[{{.Type}}, {{$model}}]{{end}}
	{{end}}
}

// {{.Handle}} is the typed handle for the {{.Name}} table.
var {{.Handle}} = genruntime.NewTable[{{.Model}}]({{printf "%q" .Name}}, {{.Tenant}}, {{.ColumnType}}{
	{{range .Columns}}{{.Field}}: {{if eq .Type "string"}}store.Text[{{$model}}]{Column: {{else if eq .Type "platform.Area"}}store.Shape[{{$model}}]{Column: {{end}}genruntime.NewColumn[{{.Type}}, {{$model}}]({{printf "%q" .Name}}){{if or (eq .Type "string") (eq .Type "platform.Area")}}}{{end}},
	{{end}}
})
{{end}}`))
