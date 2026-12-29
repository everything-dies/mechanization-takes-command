package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestTableGeneratorGolden(test *testing.T) {
	root := test.TempDir()
	store := filepath.Join(root, "store")
	source := filepath.Join(fixtureRoot, "store")
	for _, name := range []string{"sqlc.yaml", "shared.json", "migrations", "queries"} {
		copyFixture(test, filepath.Join(source, name), filepath.Join(store, name))
	}
	if err := emitCoreSchema(store); err != nil {
		test.Fatal(err)
	}
	runSQLC(test, filepath.Join(store, "sqlc.yaml"))
	if err := generateTables(store, fixtureModule); err != nil {
		test.Fatal(err)
	}
	generated := readFixture(test, filepath.Join(store, "tables", "zz_tables.go"))
	golden := readFixture(test, filepath.Join(source, "tables", "zz_tables.go"))
	if !bytes.Equal(generated, golden) {
		test.Fatal("table generation differs from store/tables/zz_tables.go")
	}
	generated = readFixture(test, filepath.Join(store, "tables", "zz_guards.json"))
	golden = readFixture(test, filepath.Join(source, "tables", "zz_guards.json"))
	if !bytes.Equal(generated, golden) {
		test.Fatalf("guard catalogue = %s, want %s", generated, golden)
	}
}

func TestTableGuardCatalogue(test *testing.T) {
	directory := test.TempDir()
	source := filepath.Join(fixtureRoot, "store")
	for _, name := range []string{"shared.json", "migrations", "tables/zz_catalog.json", "internal/sqlc/zz_models.go"} {
		copyFixture(test, filepath.Join(source, name), filepath.Join(directory, name))
	}
	if err := os.Remove(filepath.Join(directory, "migrations", "00040_price_pilot_guard.sql")); err != nil {
		test.Fatal(err)
	}
	for _, fixture := range []struct{ name, call, diagnostic string }{
		{"registered columns", "'public.price_pilots'::regclass, ARRAY['starts_at', 'ends_at']::text[]", ""},
		{"unknown column", "'price_pilots', ARRAY['target_occupancy']", `table price_pilots has no column "target_occupancy"`},
		{"unknown table", "'public.price_pilot_reviews', ARRAY['starts_at']", `unknown table "public.price_pilot_reviews"`},
		{"no tenant", "'public.tenants', ARRAY['name']", `table tenants has no column "tenant"`},
		{"empty columns", "'public.price_pilots', ARRAY[]::text[]", "requires a non-empty ARRAY"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			migration := "SELECT public.guard_columns(" + fixture.call + ");"
			if err := os.WriteFile(filepath.Join(directory, "migrations", "99999_guard_fixture.sql"), []byte(migration), 0o600); err != nil {
				test.Fatal(err)
			}
			err := generateTables(directory, fixtureModule)
			if fixture.diagnostic != "" {
				expect(test, err, fixture.diagnostic)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			got := readFixture(test, filepath.Join(directory, "tables", "zz_guards.json"))
			want := "{\n  \"price_pilots\": [\n    \"starts_at\",\n    \"ends_at\"\n  ]\n}\n"
			if string(got) != want {
				test.Fatalf("guard catalogue = %s, want %s", got, want)
			}
		})
	}
}

func TestGeneratedTablesHideTrackedRuntimeHandles(test *testing.T) {
	path := filepath.Join(fixtureRoot, "store", "tables", "zz_tables.go")
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		test.Fatal(err)
	}
	for _, declaration := range file.Decls {
		values, ok := declaration.(*ast.GenDecl)
		if !ok || values.Tok != token.VAR {
			continue
		}
		for _, spec := range values.Specs {
			for _, name := range spec.(*ast.ValueSpec).Names {
				if name.Name == "TrackedOperations" || name.Name == "TrackedCapacitySlots" || name.Name == "EnsureIntents" {
					test.Errorf("generated tables expose runtime handle %s", name)
				}
			}
		}
	}
}

func TestTableGeneratorRejectsRuntimeQueries(test *testing.T) {
	directory := test.TempDir()
	queries := filepath.Join(directory, "queries")
	if err := os.Mkdir(queries, 0o700); err != nil {
		test.Fatal(err)
	}
	file := filepath.Join(queries, "parking.sql")
	for _, fixture := range []struct{ query, table string }{
		{`WITH runs AS (SELECT id FROM public."flow_runs") SELECT id FROM runs`, "flow_runs"},
		{`SELECT 1 FROM tariffs JOIN documents ON true`, "documents"},
		{`DELETE FROM flow_guards`, "flow_guards"},
		{`INSERT INTO flow_run_tenants VALUES ('run', 'lisbon', 'tariff-review', 'west')`, "flow_run_tenants"},
		{`UPDATE river_job SET state = 'running'`, "river_job"},
		{`SELECT definition_hash FROM public.ensure_intents`, "ensure_intents"},
	} {
		if err := os.WriteFile(file, []byte(fixture.query), 0o600); err != nil {
			test.Fatal(err)
		}
		expect(test, generateTables(directory, fixtureModule), "parking.sql", `table "`+fixture.table+`" is reserved for the runtime`)
	}
	if err := os.WriteFile(file, []byte(`SELECT 'flow_runs' AS documents FROM public.tariffs -- flow_guards`), 0o600); err != nil {
		test.Fatal(err)
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	if err := checkAuthorQueries(root); err != nil {
		test.Errorf("parking query with a runtime name in a string, alias and comment: %v", err)
	}
}

func TestPartnerSignaturesHaveNoFeatureHandle(test *testing.T) {
	err := checkTableHandle(fixtureRoot, "resource.row", "partner_signatures")
	expect(test, err, "partner_signatures")
}

func TestTableGeneratorRejectsBrokenSchemas(test *testing.T) {
	fixtures := []struct {
		name, diagnostic string
		shared           []string
	}{
		{name: "id_type", diagnostic: "expected id text and PRIMARY KEY (tenant, id)"},
		{name: "primary_key", diagnostic: "expected id text and PRIMARY KEY (tenant, id)"},
		{name: "version", diagnostic: "expected version bigint NOT NULL"},
		{name: "tenant", diagnostic: "expected tenant text NOT NULL or a declaration in shared.json"},
		{name: "tenant_default", diagnostic: "tenant must default to current_setting('app.tenant')"},
		{name: "version_default", diagnostic: "expected version DEFAULT 1"},
		{name: "forced_policy", diagnostic: "missing forced tenant policy from tenant_table"},
		{name: "unforced_policy", diagnostic: "missing forced tenant policy from tenant_table"},
		{name: "foreign_key", diagnostic: "foreign key (id) must pair (tenant, column) with (tenant, id)"},
		{name: "unique_constraint", diagnostic: "unique constraint (status) must include tenant"},
		{name: "unique_column", diagnostic: "unique constraint (status) must include tenant"},
		{name: "unique_index", diagnostic: "unique index tariffs_status must include tenant"},
		{name: "exclusion_constraint", diagnostic: "exclusion constraint tariffs_status_exclusion must include tenant"},
		{name: "shared_tenant", diagnostic: "shared table declares a tenant column", shared: []string{"tariffs"}},
		{name: "geometry_srid", diagnostic: "geometry column status requires SRID 4326"},
		{name: "geometry_index", diagnostic: "geometry column status requires a GiST index"},
	}
	directory := test.TempDir()
	queryFile := filepath.Join(directory, "query.sql")
	if err := os.WriteFile(queryFile, []byte("-- name: TariffID :one\nSELECT id FROM public.tariffs LIMIT 1;\n"), 0o600); err != nil {
		test.Fatal(err)
	}
	var configuration strings.Builder
	configuration.WriteString("version: \"2\"\nsql:\n")
	for _, fixture := range fixtures {
		filename := fixture.name + ".sql"
		copyFixture(test, filepath.Join("testdata", "table_schema", filename), filepath.Join(directory, filename))
		_, _ = fmt.Fprintf(&configuration, `  - engine: postgresql
    schema: %[1]s.sql
    queries: query.sql
    gen:
      go:
        package: tables
        out: %[1]s
        emit_db_tags: true
      json:
        out: %[1]s
`, fixture.name)
	}
	configFile := filepath.Join(directory, "sqlc.yaml")
	if err := os.WriteFile(configFile, []byte(configuration.String()), 0o600); err != nil {
		test.Fatal(err)
	}
	runSQLC(test, configFile)
	for _, fixture := range fixtures {
		test.Run(fixture.name, func(test *testing.T) {
			output := filepath.Join(directory, fixture.name)
			schema := readFixture(test, filepath.Join(directory, fixture.name+".sql"))
			err := checkTableFixture(
				readFixture(test, filepath.Join(output, "codegen_request.json")),
				readFixture(test, filepath.Join(output, "models.go")),
				string(schema), fixture.shared,
			)
			if want := "table tariffs: " + fixture.diagnostic; err == nil || err.Error() != want {
				test.Errorf("schema diagnostic = %v, want %q", err, want)
			}
		})
	}
}

func TestGeneratedColumnRequiresItsType(test *testing.T) {
	tableImport, files, configuration := tableTypeChecker(test)
	for _, fixture := range []struct {
		argument, diagnostic string
	}{
		{argument: `"active"`},
		{argument: "1", diagnostic: "cannot use 1"},
	} {
		source := fmt.Sprintf("package contract\nimport %q\nvar _ = tables.Tariffs.C.Status.Is(%s)\n", tableImport, fixture.argument)
		file, err := parser.ParseFile(files, "contracts.go", source, 0)
		if err != nil {
			test.Fatal(err)
		}
		_, err = configuration.Check("contract", files, []*ast.File{file}, nil)
		if fixture.diagnostic == "" {
			if err != nil {
				test.Errorf("valid string argument: %v", err)
			}
		} else if err == nil || !strings.Contains(err.Error(), fixture.diagnostic) {
			test.Errorf("invalid integer argument: got %v, want %q", err, fixture.diagnostic)
		}
	}
}

func TestTableGeneratorRequiresViewInvoker(test *testing.T) {
	const catalog = `{"catalog":{"schemas":[{"name":"public","tables":[{"rel":{"name":"active_tariffs"}}]}]}}`
	const models = "package sqlc"
	const safeView = "CREATE VIEW public.active_tariffs WITH (security_invoker = true) AS SELECT 'active'::text AS status;"
	const diagnostic = "view active_tariffs: requires security_invoker = true"
	fixture := readFixture(test, filepath.Join("testdata", "table_schema", "view_without_invoker.sql"))
	for _, migrations := range []string{
		string(fixture),
		safeView + "ALTER VIEW public.active_tariffs RESET (security_invoker);",
		safeView + "ALTER VIEW public.active_tariffs SET (security_invoker = false);",
	} {
		if err := checkTableFixture([]byte(catalog), []byte(models), migrations, nil); err == nil || err.Error() != diagnostic {
			test.Errorf("schema diagnostic = %v, want %q", err, diagnostic)
		}
	}
	if err := checkTableFixture([]byte(catalog), []byte(models), safeView, nil); err != nil {
		test.Fatalf("invoker view: %v", err)
	}
}

func TestGeneratedFiltersAndOrdersBelongToTheirTable(test *testing.T) {
	tableImport, files, configuration := tableTypeChecker(test)
	for _, fixture := range []struct {
		name, table, diagnostic string
	}{
		{name: "own filter", table: `tables.Tariffs.Find(nil, nil, tables.Tariffs.C.ID.Is("central"))`},
		{name: "foreign filter", table: `tables.Tariffs.Find(nil, nil, tables.RateBands.C.ID.Is("central"))`, diagnostic: "store.Filter"},
		{name: "own order", table: `tables.Tariffs.Find(nil, nil, tables.Tariffs.C.ID.Is("central"), tables.Tariffs.C.ID.Up())`},
		{name: "foreign order", table: `tables.Tariffs.Find(nil, nil, tables.Tariffs.C.ID.Is("central"), tables.RateBands.C.ID.Up())`, diagnostic: "store.Order"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			source := fmt.Sprintf("package contract\nimport %q\nvar _, _ = %s\n", tableImport, fixture.table)
			file, err := parser.ParseFile(files, "contracts.go", source, 0)
			if err != nil {
				test.Fatal(err)
			}
			_, err = configuration.Check("contract", files, []*ast.File{file}, nil)
			if fixture.diagnostic == "" {
				if err != nil {
					test.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), fixture.diagnostic) {
				test.Fatalf("type checking: got %v, want %q", err, fixture.diagnostic)
			}
		})
	}
}

func tableTypeChecker(test *testing.T) (string, *token.FileSet, types.Config) {
	test.Helper()
	tableImport := fixtureModule + "/store/tables"
	command := exec.CommandContext(test.Context(), "go", "list", "-deps", "-export", "-f", "{{.ImportPath}} {{.Export}}", tableImport)
	output, err := command.Output()
	if err != nil {
		test.Fatalf("list package exports: %v", err)
	}
	exports := map[string]string{}
	for line := range strings.SplitSeq(string(output), "\n") {
		if name, filename, ok := strings.Cut(line, " "); ok {
			exports[name] = filename
		}
	}
	files := token.NewFileSet()
	configuration := types.Config{Importer: importer.ForCompiler(files, "gc", func(name string) (io.ReadCloser, error) {
		return os.Open(filepath.Clean(exports[name]))
	})}
	return tableImport, files, configuration
}

func TestTableGeneratorRejectsSharedReferencesToTenantTables(test *testing.T) {
	for _, definition := range []string{
		`CREATE TABLE region_tariffs (tariff_id text REFERENCES public.tariffs);`,
		`CREATE TABLE region_tariffs (city text, tariff_id text, FOREIGN KEY (city, tariff_id) REFERENCES public.tariffs(tenant, id));`,
		`CREATE TABLE region_tariffs (city text, tariff_id text); ALTER TABLE region_tariffs ADD FOREIGN KEY (city, tariff_id) REFERENCES public.tariffs(tenant, id);`,
	} {
		const catalog = `{"catalog":{"schemas":[]}}`
		migrations := "CREATE TABLE public.tariffs (tenant text, id text, PRIMARY KEY (tenant, id)); " + definition
		err := checkTableFixture([]byte(catalog), []byte("package tables"), migrations, []string{"region_tariffs"})
		expect(test, err, `table region_tariffs: shared table cannot reference tenant table "tariffs"`)
	}
}

func TestTableGeneratorRejectsFlowTenantForeignKey(test *testing.T) {
	const migrations = `CREATE TABLE public.flow_runs (tenant text, id text, PRIMARY KEY (tenant, id));
		CREATE TABLE public.flow_run_tenants (city text, run_id text,
			FOREIGN KEY (city, run_id) REFERENCES public.flow_runs (tenant, id));`
	err := checkTableFixture([]byte(`{"catalog":{"schemas":[]}}`), []byte("package tables"), migrations, []string{"flow_run_tenants"})
	expect(test, err, `table flow_run_tenants: shared table cannot reference tenant table "flow_runs"`)
}

func checkTableFixture(catalog, models []byte, migrations string, shared []string) error {
	schema, err := tableSchema(migrations)
	if err != nil {
		return err
	}
	_, err = renderTables(catalog, models, schema, shared, fixtureModule)
	return err
}

func runSQLC(test *testing.T, configuration string) {
	test.Helper()
	command := exec.CommandContext(test.Context(), "go", "tool", "sqlc", "generate")
	command.Args = append(command.Args, "-f="+filepath.Clean(configuration))
	if output, err := command.CombinedOutput(); err != nil {
		test.Fatalf("sqlc fixture: %v\n%s", err, output)
	}
}

func readFixture(test *testing.T, filename string) []byte {
	test.Helper()
	contents, err := os.ReadFile(filepath.Clean(filename))
	if err != nil {
		test.Fatal(err)
	}
	return contents
}

func copyFixture(test *testing.T, source, destination string) {
	test.Helper()
	info, err := os.Stat(source)
	if err != nil {
		test.Fatal(err)
	}
	if info.IsDir() {
		if err := os.CopyFS(destination, os.DirFS(source)); err != nil {
			test.Fatal(err)
		}
		return
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		test.Fatal(err)
	}
	if err := os.WriteFile(destination, readFixture(test, source), 0o600); err != nil {
		test.Fatal(err)
	}
}

// TestTablePackageHidesQuerySurface checks the compiled public table package.
func TestTablePackageHidesQuerySurface(test *testing.T) {
	tableImport, _, configuration := tableTypeChecker(test)
	tables, err := configuration.Importer.Import(tableImport)
	if err != nil {
		test.Fatal(err)
	}
	for _, name := range []string{"DBTX", "New", "Queries", "ZoneBoundaryParams",
		"FlowRuns", "FlowRun", "FlowGuards", "FlowGuard", "FlowRunTenants", "FlowRunTenant"} {
		if tables.Scope().Lookup(name) != nil {
			test.Errorf("store/tables exposes %s", name)
		}
	}
}

// TestTenantExclusionIncludesTenantColumn requires a direct tenant column in inline exclusions.
func TestTenantExclusionIncludesTenantColumn(test *testing.T) {
	for _, columns := range []string{"tenant WITH =, status WITH =", "status WITH =", "(lower(tenant)) WITH =, status WITH ="} {
		test.Run(columns, func(test *testing.T) {
			migrations := "CREATE TABLE public.tariffs (tenant text, status text, CONSTRAINT tariff_exclusion EXCLUDE USING gist (" + columns + "));"
			tables, err := tableSchema(migrations)
			if err != nil {
				test.Fatal(err)
			}
			err = tables["tariffs"].checkTenantUniqueness()
			if strings.HasPrefix(columns, "tenant ") {
				if err != nil {
					test.Fatal(err)
				}
			} else {
				expect(test, err, "exclusion constraint tariff_exclusion must include tenant")
			}
		})
	}
}

func TestConsumerForeignKeyToTenants(test *testing.T) {
	store := test.TempDir()
	source := filepath.Join(fixtureRoot, "store")
	for _, name := range []string{"sqlc.yaml", "shared.json", "migrations", "queries"} {
		copyFixture(test, filepath.Join(source, name), filepath.Join(store, name))
	}
	fixture := filepath.Join("testdata", "tenant_fk")
	copyFixture(test, filepath.Join(fixture, "00046_notes.sql"), filepath.Join(store, "migrations", "00046_notes.sql"))
	copyFixture(test, filepath.Join(fixture, "notes.sql"), filepath.Join(store, "queries", "notes.sql"))
	if err := emitCoreSchema(store); err != nil {
		test.Fatal(err)
	}
	runSQLC(test, filepath.Join(store, "sqlc.yaml"))
	if err := generateTables(store, fixtureModule); err != nil {
		test.Fatal(err)
	}
	generated := filepath.Join(store, "internal", "sqlc")
	for _, name := range []string{"00046_notes.sql", "notes_test.go"} {
		copyFixture(test, filepath.Join(fixture, name), filepath.Join(generated, name))
	}
	files, err := filepath.Glob(filepath.Join(generated, "*.go"))
	if err != nil {
		test.Fatal(err)
	}
	command := exec.CommandContext(test.Context(), "go", "test", "-count=1")
	command.Args = append(command.Args, files...)
	if output, err := command.CombinedOutput(); err != nil {
		test.Fatalf("run sqlc fixture: %v\n%s", err, output)
	}
}

func TestConsumerForeignKeysRejectPrivateCoreTables(test *testing.T) {
	root := test.TempDir()
	if err := os.Mkdir(filepath.Join(root, "migrations"), 0700); err != nil {
		test.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE TABLE notes (id text REFERENCES public.documents);",
		"ALTER TABLE notes ADD FOREIGN KEY (id) REFERENCES public.documents;",
	} {
		if err := os.WriteFile(filepath.Join(root, "migrations", "00001_notes.sql"), []byte(sql), 0600); err != nil {
			test.Fatal(err)
		}
		expect(test, emitCoreSchema(root), "00001_notes.sql", `table "documents" is reserved for the runtime`)
	}
}

func TestTableSchemaAlterInventory(test *testing.T) {
	schema, err := tableSchema(`CREATE TABLE things (a text, b text, c text);
 CREATE INDEX things_a ON things (a);
 ALTER TABLE things DROP COLUMN b;
 ALTER TABLE things ADD COLUMN d text;
 ALTER TABLE things ALTER COLUMN a SET NOT NULL;
 ALTER TABLE things ALTER COLUMN c SET NOT NULL;
 ALTER TABLE things ALTER COLUMN c DROP NOT NULL;
 ALTER TABLE things ALTER COLUMN d TYPE bigint;`)
	if err != nil {
		test.Fatal(err)
	}
	table := schema["things"]
	if strings.Join(table.columnOrder, ",") != "a,c,d" || len(table.indexes) != 1 {
		test.Fatalf("unexpected inventory: %+v", table)
	}
	if !table.columns["a"].IsNotNull || table.columns["c"].IsNotNull {
		test.Fatal("not-null changes were not applied")
	}
	if strings.Join(sqlNames(table.columns["d"].TypeName.Names), ".") != "pg_catalog.int8" {
		test.Fatalf("unexpected type: %v", table.columns["d"].TypeName.Names)
	}
}
