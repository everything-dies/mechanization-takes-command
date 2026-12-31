package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"text/tabwriter"

	pgquery "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type MigrationFinding struct {
	File       string `json:"file"`
	Severity   string `json:"severity"`
	Code       string `json:"code"`
	Table      string `json:"table,omitempty"`
	Detail     string `json:"detail"`
	Suggestion string `json:"suggestion,omitempty"`
}
type MigrationLintReport struct {
	Dir          string             `json:"dir"`
	FilesChecked int                `json:"filesChecked"`
	Errors       int                `json:"errors"`
	Warnings     int                `json:"warnings"`
	Suppressed   int                `json:"suppressed"`
	Findings     []MigrationFinding `json:"findings"`
}

var migrationMarker = regexp.MustCompile(`(?im)^\s*--\s*\+goose\s+(up|down)\s*$`)
var migrationAllow = regexp.MustCompile(`(?im)--\s*mtc:allow\s+([a-z0-9_]+)`)
var migrationComments = regexp.MustCompile(`(?m)--[^\n]*|(?s:/\*.*?\*/)`)

func lintMigrations(root string) (MigrationLintReport, error) {
	dir := filepath.Join(root, "store", "migrations")
	report := MigrationLintReport{Dir: filepath.ToSlash(filepath.Join("store", "migrations")), Findings: []MigrationFinding{}}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return report, nil
	}
	if err != nil {
		return report, err
	}
	migrationRoot, err := os.OpenRoot(dir)
	if err != nil {
		return report, err
	}
	defer func() { _ = migrationRoot.Close() }()
	files := map[string]string{}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".sql" {
			continue
		}
		data, readErr := migrationRoot.ReadFile(entry.Name())
		if readErr != nil {
			return report, readErr
		}
		files[entry.Name()] = string(data)
	}
	shared, err := readSharedTables(filepath.Join(root, "store"))
	if err != nil {
		return report, err
	}
	result, err := lintMigrationFiles(files, shared)
	result.Dir = report.Dir
	return result, err
}

func migrationSections(sql string) (string, bool, bool) {
	markers := migrationMarker.FindAllStringSubmatchIndex(sql, -1)
	upStart, downStart, downEnd := -1, -1, -1
	for _, m := range markers {
		marker := strings.ToLower(sql[m[2]:m[3]])
		if marker == "up" && upStart < 0 {
			upStart = m[1]
		}
		if marker == "down" && downStart < 0 {
			downStart, downEnd = m[0], m[1]
		}
	}
	start := 0
	if upStart >= 0 {
		start = upStart
	}
	end := len(sql)
	if downStart >= start {
		end = downStart
	}
	down := downEnd >= 0 && strings.TrimSpace(migrationComments.ReplaceAllString(sql[downEnd:], "")) != ""
	return sql[start:end], upStart >= 0, down
}

func migrationVolatile(m protoreflect.Message) bool {
	if node, ok := m.Interface().(*pgquery.Node); ok {
		if call := node.GetFuncCall(); call != nil {
			names := sqlNames(call.Funcname)
			if len(names) > 0 && slices.Contains([]string{"random", "gen_random_uuid", "uuid_generate_v4", "clock_timestamp", "nextval"}, names[len(names)-1]) {
				return true
			}
		}
	}
	found := false
	m.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() != protoreflect.MessageKind {
			return true
		}
		if field.IsList() {
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				if migrationVolatile(list.Get(i).Message()) {
					found = true
					return false
				}
			}
		} else if migrationVolatile(value.Message()) {
			found = true
			return false
		}
		return true
	})
	return found
}

func migrationType(column *pgquery.ColumnDef) string {
	names := sqlNames(column.GetTypeName().GetNames())
	if len(names) == 0 {
		return ""
	}
	return names[len(names)-1]
}

type migrationState struct {
	report  MigrationLintReport
	prior   map[string]bool
	indexes map[string]string
	types   map[string]map[string]string
	shared  []string
	file    string
	allowed map[string]bool
	same    map[string]bool
}

func (s *migrationState) add(severity, code, table, detail, suggestion string) {
	if s.allowed[code] {
		s.report.Suppressed++
		return
	}
	s.report.Findings = append(s.report.Findings, MigrationFinding{s.file, severity, code, table, detail, suggestion})
	if severity == "ERROR" {
		s.report.Errors++
	} else {
		s.report.Warnings++
	}
}
func (s *migrationState) old(table string) bool { return s.prior[table] && !s.same[table] }

func (s *migrationState) alter(alter *pgquery.AlterTableStmt) {
	if !publicRelation(alter.Relation) {
		return
	}
	table := alter.Relation.Relname
	for _, node := range alter.Cmds {
		cmd := node.GetAlterTableCmd()
		if s.old(table) {
			s.alterCommand(table, cmd)
		}
		switch cmd.Subtype {
		case pgquery.AlterTableType_AT_AddColumn, pgquery.AlterTableType_AT_AlterColumnType:
			column := cmd.Def.GetColumnDef()
			if column != nil && s.types[table] != nil {
				name := column.Colname
				if name == "" {
					name = cmd.Name
				}
				s.types[table][name] = migrationType(column)
			}
		case pgquery.AlterTableType_AT_DropColumn:
			delete(s.types[table], cmd.Name)
		}
	}
}
func (s *migrationState) alterCommand(table string, cmd *pgquery.AlterTableCmd) {
	switch cmd.Subtype {
	case pgquery.AlterTableType_AT_AddColumn:
		col := cmd.Def.GetColumnDef()
		notNull, hasDefault, volatile := col.GetIsNotNull(), false, false
		for _, n := range col.GetConstraints() {
			c := n.GetConstraint()
			if c.GetContype() == pgquery.ConstrType_CONSTR_NOTNULL {
				notNull = true
			}
			if c.GetContype() == pgquery.ConstrType_CONSTR_DEFAULT {
				hasDefault = true
				volatile = c.RawExpr != nil && migrationVolatile(c.RawExpr.ProtoReflect())
			}
		}
		if notNull && !hasDefault {
			s.add("ERROR", "ADD_COLUMN_NOT_NULL_NO_DEFAULT", table, "Adding a NOT NULL column without a default blocks existing rows.", "Add a nullable column and backfill it first.")
		}
		if volatile {
			s.add("ERROR", "VOLATILE_DEFAULT_REWRITE", table, "A volatile default rewrites the table.", "Add the column without a volatile default and backfill it.")
		}
	case pgquery.AlterTableType_AT_AlterColumnType:
		old, target := s.types[table][cmd.Name], migrationType(cmd.Def.GetColumnDef())
		if old != "varchar" || target != "text" || cmd.Def.GetColumnDef().GetRawDefault() != nil {
			s.add("ERROR", "UNSAFE_TYPE_CHANGE", table, "Changing the column type can rewrite the table.", "Use a new column and backfill it.")
		}
	case pgquery.AlterTableType_AT_AddConstraint:
		c := cmd.Def.GetConstraint()
		if (c.GetContype() == pgquery.ConstrType_CONSTR_CHECK || c.GetContype() == pgquery.ConstrType_CONSTR_FOREIGN) && !c.GetSkipValidation() {
			s.add("ERROR", "ADD_CONSTRAINT_NOT_VALID", table, "Adding this constraint validates existing rows under lock.", "Add it NOT VALID, then validate separately.")
		}
	case pgquery.AlterTableType_AT_SetNotNull:
		s.add("WARN", "SET_NOT_NULL_DIRECT", table, "Setting NOT NULL directly can scan the table under lock.", "First validate a CHECK (column IS NOT NULL).")
	case pgquery.AlterTableType_AT_DropColumn:
		s.add("WARN", "DESTRUCTIVE_DROP", table, "Dropping a column can break running clients.", "Remove client dependencies before dropping the column.")
	}
}

func lintMigrationFiles(files map[string]string, sharedTables []string) (MigrationLintReport, error) {
	s := migrationState{report: MigrationLintReport{Findings: []MigrationFinding{}}, prior: map[string]bool{}, indexes: map[string]string{}, types: map[string]map[string]string{}, shared: sharedTables}
	for _, file := range slices.Sorted(maps.Keys(files)) {
		s.file, s.same, s.allowed = file, map[string]bool{}, map[string]bool{}
		for _, match := range migrationAllow.FindAllStringSubmatch(files[file], -1) {
			s.allowed[strings.ToUpper(match[1])] = true
		}
		up, hasUp, hasDown := migrationSections(files[file])
		tree, err := pgquery.Parse(up)
		if err != nil {
			return s.report, fmt.Errorf("parse migration %s: %w", file, err)
		}
		s.report.FilesChecked++
		if hasUp && !hasDown {
			s.add("WARN", "MISSING_DOWN_MIGRATION", "", "Migration has no Down SQL section.", "Add a rollback migration.")
		}
		tenants, protected, enabled, forced := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
		for _, raw := range tree.Stmts {
			n := raw.Stmt
			if c := n.GetCreateStmt(); c != nil && publicRelation(c.Relation) {
				name := c.Relation.Relname
				s.same[name] = true
				s.types[name] = map[string]string{}
				for _, elt := range c.TableElts {
					if col := elt.GetColumnDef(); col != nil {
						s.types[name][col.Colname] = migrationType(col)
						if col.Colname == "tenant" {
							tenants[name] = true
						}
					}
				}
			}
		}
		for _, raw := range tree.Stmts {
			n := raw.Stmt
			switch {
			case n.GetSelectStmt() != nil:
				protected[tenantTableCall(n.GetSelectStmt())] = true
			case n.GetAlterTableStmt() != nil:
				a := n.GetAlterTableStmt()
				if publicRelation(a.Relation) {
					for _, item := range a.Cmds {
						switch item.GetAlterTableCmd().Subtype {
						case pgquery.AlterTableType_AT_EnableRowSecurity:
							enabled[a.Relation.Relname] = true
						case pgquery.AlterTableType_AT_ForceRowSecurity:
							forced[a.Relation.Relname] = true
						case pgquery.AlterTableType_AT_DisableRowSecurity:
							enabled[a.Relation.Relname] = false
						case pgquery.AlterTableType_AT_NoForceRowSecurity:
							forced[a.Relation.Relname] = false
						}
					}
				}
				s.alter(a)
			case n.GetIndexStmt() != nil:
				idx := n.GetIndexStmt()
				if publicRelation(idx.Relation) {
					table := idx.Relation.Relname
					if !idx.Concurrent && s.old(table) {
						s.add("WARN", "REQUIRE_CONCURRENT_INDEX", table, "Creating an index blocks writes.", "Create the index CONCURRENTLY outside a transaction.")
					}
					if idx.Idxname != "" {
						s.indexes[idx.Idxname] = table
					}
				}
			case n.GetDropStmt() != nil:
				d := n.GetDropStmt()
				for _, obj := range d.Objects {
					names := sqlNames(obj.GetList().GetItems())
					if len(names) == 0 || (len(names) > 1 && names[len(names)-2] != "public") {
						continue
					}
					name := names[len(names)-1]
					switch d.RemoveType {
					case pgquery.ObjectType_OBJECT_INDEX:
						table := s.indexes[name]
						if !d.Concurrent && s.old(table) {
							s.add("WARN", "REQUIRE_CONCURRENT_INDEX", table, "Dropping an index can block access.", "Drop the index CONCURRENTLY outside a transaction.")
						}
						delete(s.indexes, name)
					case pgquery.ObjectType_OBJECT_TABLE:
						if s.old(name) {
							s.add("WARN", "DESTRUCTIVE_DROP", name, "Dropping a table can break running clients.", "Remove client dependencies before dropping the table.")
						}
						delete(s.prior, name)
						delete(s.same, name)
						delete(s.types, name)
					}
				}
			}
		}
		for _, name := range slices.Sorted(maps.Keys(tenants)) {
			if s.same[name] && !slices.Contains(s.shared, name) && !protected[name] && (!enabled[name] || !forced[name]) {
				s.add("ERROR", "MISSING_TENANT_RLS", name, "Tenant table lacks forced row-level security.", "Call public.tenant_table or enable and force row-level security.")
			}
		}
		for name := range s.same {
			s.prior[name] = true
		}
	}
	return s.report, nil
}

func writeMigrationLintJSON(w io.Writer, report MigrationLintReport) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}
func writeMigrationLintText(w io.Writer, report MigrationLintReport) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintf(tw, "Migrations: %d files, %d errors, %d warnings, %d suppressed\n", report.FilesChecked, report.Errors, report.Warnings, report.Suppressed); err != nil {
		return err
	}
	for _, f := range report.Findings {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", f.Severity, f.File, f.Code, f.Table, f.Detail); err != nil {
			return err
		}
		if f.Suggestion != "" {
			if _, err := fmt.Fprintf(tw, "\t\t\t\t%s\n", f.Suggestion); err != nil {
				return err
			}
		}
	}
	return tw.Flush()
}
func migrationLintFails(report MigrationLintReport, failOn string) (bool, error) {
	switch strings.ToUpper(failOn) {
	case "", "ERROR":
		return report.Errors > 0, nil
	case "WARN":
		return report.Errors > 0 || report.Warnings > 0, nil
	case "NONE":
		return false, nil
	default:
		return false, fmt.Errorf("invalid migration lint threshold %q", failOn)
	}
}
