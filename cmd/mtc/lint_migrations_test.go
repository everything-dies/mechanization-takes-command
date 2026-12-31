package main

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestLintMigrationsRules(t *testing.T) {
	tests := []struct {
		name, sql, code string
		count           int
	}{
		{"missing down", "-- +goose Up\nSELECT 1;", "MISSING_DOWN_MIGRATION", 1},
		{"empty down", "-- +goose Up\nSELECT 1;\n-- +goose Down\n-- only a comment", "MISSING_DOWN_MIGRATION", 1},
		{"not null", "ALTER TABLE public.items ADD COLUMN n text NOT NULL;", "ADD_COLUMN_NOT_NULL_NO_DEFAULT", 1},
		{"default", "ALTER TABLE public.items ADD COLUMN n text NOT NULL DEFAULT 'x';", "ADD_COLUMN_NOT_NULL_NO_DEFAULT", 0},
		{"volatile", "ALTER TABLE public.items ADD COLUMN n text DEFAULT coalesce(gen_random_uuid()::text, '');", "VOLATILE_DEFAULT_REWRITE", 1},
		{"stable", "ALTER TABLE public.items ADD COLUMN n timestamp DEFAULT now();", "VOLATILE_DEFAULT_REWRITE", 0},
		{"type", "ALTER TABLE public.items ALTER COLUMN n TYPE integer;", "UNSAFE_TYPE_CHANGE", 1},
		{"widen", "ALTER TABLE public.items ALTER COLUMN n TYPE text;", "UNSAFE_TYPE_CHANGE", 0},
		{"create index", "CREATE INDEX items_n ON public.items(n);", "REQUIRE_CONCURRENT_INDEX", 1},
		{"concurrent index", "CREATE INDEX CONCURRENTLY items_n ON public.items(n);", "REQUIRE_CONCURRENT_INDEX", 0},
		{"drop index", "DROP INDEX public.items_old;", "REQUIRE_CONCURRENT_INDEX", 1},
		{"drop concurrent", "DROP INDEX CONCURRENTLY public.items_old;", "REQUIRE_CONCURRENT_INDEX", 0},
		{"check", "ALTER TABLE public.items ADD CONSTRAINT chk CHECK (n <> '');", "ADD_CONSTRAINT_NOT_VALID", 1},
		{"foreign key", "ALTER TABLE public.items ADD CONSTRAINT fk FOREIGN KEY (n) REFERENCES items(n);", "ADD_CONSTRAINT_NOT_VALID", 1},
		{"not valid", "ALTER TABLE public.items ADD CONSTRAINT chk CHECK (n <> '') NOT VALID;", "ADD_CONSTRAINT_NOT_VALID", 0},
		{"set not null", "ALTER TABLE public.items ALTER COLUMN n SET NOT NULL;", "SET_NOT_NULL_DIRECT", 1},
		{"drop column", "ALTER TABLE public.items DROP COLUMN n;", "DESTRUCTIVE_DROP", 1},
		{"drop table", "DROP TABLE public.items;", "DESTRUCTIVE_DROP", 1},
		{"tenant", "CREATE TABLE public.other (tenant text);", "MISSING_TENANT_RLS", 1},
		{"tenant enabled", "CREATE TABLE public.other (tenant text); ALTER TABLE public.other ENABLE ROW LEVEL SECURITY; ALTER TABLE public.other FORCE ROW LEVEL SECURITY;", "MISSING_TENANT_RLS", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			report, err := lintMigrationFiles(map[string]string{"01.sql": "CREATE TABLE public.items (n varchar(10)); CREATE INDEX items_old ON public.items(n);", "02.sql": tt.sql}, nil)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, f := range report.Findings {
				if f.Code == tt.code {
					count++
				}
			}
			if count != tt.count {
				t.Fatalf("%s: got %d, want %d: %+v", tt.code, count, tt.count, report.Findings)
			}
		})
	}
}

func TestLintMigrationsGenesisAndSuppression(t *testing.T) {
	genesis := "-- +goose Up\nCREATE TABLE public.items (tenant text, n text); CREATE INDEX items_n ON public.items(n); SELECT public.tenant_table('public.items');\n-- +goose Down\nDROP TABLE public.items;"
	report, err := lintMigrationFiles(map[string]string{"01.sql": genesis}, nil)
	if err != nil || len(report.Findings) != 0 {
		t.Fatalf("genesis: %+v, %v", report, err)
	}
	report, err = lintMigrationFiles(map[string]string{"01.sql": genesis, "02.sql": "ALTER TABLE items DROP COLUMN n; -- mtc:allow destructive_drop reason\n"}, nil)
	if err != nil || report.Suppressed != 1 || len(report.Findings) != 0 {
		t.Fatalf("suppression: %+v, %v", report, err)
	}
	report, err = lintMigrationFiles(map[string]string{"01.sql": "CREATE TABLE public.items (tenant text);"}, []string{"items"})
	if err != nil || report.Errors != 0 {
		t.Fatalf("shared: %+v, %v", report, err)
	}
}

func TestLintMigrationsDirectory(t *testing.T) {
	report, err := lintMigrations(t.TempDir())
	if err != nil || report.FilesChecked != 0 || report.Dir != "store/migrations" {
		t.Fatalf("missing directory: %+v %v", report, err)
	}
	report, err = lintMigrations(filepath.Join("..", "..", "examples", "parking"))
	if err != nil {
		t.Fatal(err)
	}
	if report.FilesChecked == 0 {
		t.Fatal("no migrations checked")
	}
	found := false
	for _, f := range report.Findings {
		if f.Code == "VOLATILE_DEFAULT_REWRITE" && f.Table == "driver_groups" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected existing volatile default finding: %+v", report.Findings)
	}
}

func TestMigrationLintOutputAndThresholds(t *testing.T) {
	files := map[string]string{"z.sql": "ALTER TABLE items DROP COLUMN n;", "a.sql": "CREATE TABLE items (n text);"}
	first, err := lintMigrationFiles(files, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := lintMigrationFiles(files, nil)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("reports differ: %+v %+v %v", first, second, err)
	}
	for _, write := range []func(io.Writer, MigrationLintReport) error{writeMigrationLintText, writeMigrationLintJSON} {
		var a, b bytes.Buffer
		if err := write(&a, first); err != nil {
			t.Fatal(err)
		}
		if err := write(&b, second); err != nil {
			t.Fatal(err)
		}
		if a.String() != b.String() || !strings.Contains(a.String(), "DESTRUCTIVE_DROP") {
			t.Fatalf("output: %q, %q", a.String(), b.String())
		}
		if err := write(failingMigrationWriter{}, first); err == nil {
			t.Fatal("expected writer error")
		}
	}
	for _, tt := range []struct {
		threshold     string
		fail, invalid bool
	}{{"", false, false}, {"ERROR", false, false}, {"WARN", true, false}, {"NONE", false, false}, {"bad", false, true}} {
		fail, err := migrationLintFails(first, tt.threshold)
		if fail != tt.fail || (err != nil) != tt.invalid {
			t.Fatalf("threshold %s: %v %v", tt.threshold, fail, err)
		}
	}
	first.Errors = 1
	if fail, err := migrationLintFails(first, ""); err != nil || !fail {
		t.Fatalf("default: %v %v", fail, err)
	}
}

type failingMigrationWriter struct{}

func (failingMigrationWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }
