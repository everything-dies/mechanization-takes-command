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

func viewHasSecurityInvoker(options []*pgquery.Node) bool {
	for _, opt := range options {
		def := opt.GetDefElem()
		if def == nil || !strings.EqualFold(def.Defname, "security_invoker") {
			continue
		}
		if def.Arg == nil {
			return true
		}
		if b := def.Arg.GetBoolean(); b != nil {
			return b.Boolval
		}
		if s := def.Arg.GetString_(); s != nil {
			v := strings.ToLower(strings.TrimSpace(s.Sval))
			return v == "true" || v == "on" || v == "1" || v == "yes"
		}
		if n := def.Arg.GetInteger(); n != nil {
			return n.Ival != 0
		}
		if t := def.Arg.GetTypeName(); t != nil {
			names := sqlNames(t.Names)
			if len(names) > 0 {
				v := strings.ToLower(names[len(names)-1])
				return v == "true" || v == "on"
			}
		}
	}
	return false
}

func setsPositiveLockTimeout(v *pgquery.VariableSetStmt) bool {
	if v == nil || !strings.EqualFold(v.Name, "lock_timeout") {
		return false
	}
	if v.Kind != pgquery.VariableSetKind_VAR_SET_VALUE || len(v.Args) == 0 {
		return false
	}
	arg := v.Args[0].GetAConst()
	if arg == nil {
		return true
	}
	if iv := arg.GetIval(); iv != nil {
		return iv.Ival > 0
	}
	if sv := arg.GetSval(); sv != nil {
		raw := strings.ToLower(strings.TrimSpace(sv.Sval))
		return raw != "" && raw != "0" && raw != "0ms" && raw != "0s" && raw != "0min"
	}
	return true
}

func columnIsNotNull(col *pgquery.ColumnDef) bool {
	if col.GetIsNotNull() {
		return true
	}
	for _, n := range col.GetConstraints() {
		ct := n.GetConstraint().GetContype()
		if ct == pgquery.ConstrType_CONSTR_NOTNULL || ct == pgquery.ConstrType_CONSTR_PRIMARY {
			return true
		}
	}
	return false
}

type foreignKeyRef struct {
	table string
	cols  []string
}

type migrationState struct {
	report      MigrationLintReport
	prior       map[string]bool
	indexes     map[string]string
	indexedCols map[string][][]string
	types       map[string]map[string]string
	notNull     map[string]map[string]bool
	shared      []string
	file        string
	allowed     map[string]bool
	same        map[string]bool
	fileFKs     []foreignKeyRef
	lockTimeout bool
	lockFlagged bool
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

func (s *migrationState) noteBlockingDDL(table string) {
	if s.lockTimeout || s.lockFlagged {
		return
	}
	s.lockFlagged = true
	s.add("WARN", "MISSING_LOCK_TIMEOUT", table, "Blocking DDL on an existing table runs without a lock_timeout guard.", "Add SET lock_timeout = '2s'; before blocking DDL on existing tables.")
}

func (s *migrationState) recordIndexed(table string, cols []string) {
	if table == "" || len(cols) == 0 {
		return
	}
	norm := make([]string, len(cols))
	for i, c := range cols {
		norm[i] = strings.ToLower(c)
	}
	s.indexedCols[table] = append(s.indexedCols[table], norm)
}

func (s *migrationState) hasSupportingIndex(table string, fkCols []string) bool {
	if len(fkCols) == 0 {
		return true
	}
	norm := make([]string, len(fkCols))
	for i, c := range fkCols {
		norm[i] = strings.ToLower(c)
	}
	matchesPrefix := func(idx, want []string) bool {
		if len(idx) < len(want) {
			return false
		}
		for i := range want {
			if idx[i] != want[i] {
				return false
			}
		}
		return true
	}
	tenantPrefixed := append([]string{"tenant"}, norm...)
	for _, idx := range s.indexedCols[table] {
		if matchesPrefix(idx, norm) || matchesPrefix(idx, tenantPrefixed) {
			return true
		}
	}
	return false
}

func (s *migrationState) inspectForeignKey(table string, cols []string, c *pgquery.Constraint) {
	if len(cols) > 0 {
		s.fileFKs = append(s.fileFKs, foreignKeyRef{table: table, cols: cols})
	}
	if strings.EqualFold(c.GetFkDelAction(), "c") {
		s.add("WARN", "ON_DELETE_CASCADE_AUDIT_RISK", table, "ON DELETE CASCADE silently removes child rows without application audit trails.", "Prefer ON DELETE RESTRICT or explicit transactional deletion.")
	}
}

func (s *migrationState) inspectUniqueColumns(table string, cols []string, nullsNotDistinct bool) {
	if nullsNotDistinct || len(cols) == 0 {
		return
	}
	colNulls := s.notNull[table]
	colTypes := s.types[table]
	if colTypes == nil {
		return
	}
	for _, col := range cols {
		if _, known := colTypes[col]; known && !colNulls[col] {
			s.add("WARN", "UNIQUE_NULLABLE_WITHOUT_NOT_DISTINCT", table,
				fmt.Sprintf("UNIQUE constraint or index on nullable column %q allows duplicate NULLs in PostgreSQL.", col),
				"Use UNIQUE NULLS NOT DISTINCT, make the column NOT NULL, or add a partial WHERE ... IS NOT NULL index.")
			return
		}
	}
}

func (s *migrationState) alter(alter *pgquery.AlterTableStmt) {
	if !publicRelation(alter.Relation) {
		return
	}
	table := alter.Relation.Relname
	if s.old(table) {
		needsLockTimeout := false
		for _, node := range alter.Cmds {
			sub := node.GetAlterTableCmd().GetSubtype()
			if sub != pgquery.AlterTableType_AT_ValidateConstraint {
				needsLockTimeout = true
				break
			}
		}
		if needsLockTimeout {
			s.noteBlockingDDL(table)
		}
	}
	for _, node := range alter.Cmds {
		cmd := node.GetAlterTableCmd()
		if (cmd.Subtype == pgquery.AlterTableType_AT_DropColumn || cmd.Subtype == pgquery.AlterTableType_AT_DropConstraint) &&
			cmd.Behavior == pgquery.DropBehavior_DROP_CASCADE {
			s.add("ERROR", "DROP_CASCADE_TRAP", table, "DROP ... CASCADE silently removes dependent views, constraints, and policies.", "Drop dependents explicitly instead of using CASCADE.")
		}
		if s.old(table) {
			s.alterCommand(table, cmd)
		}
		switch cmd.Subtype {
		case pgquery.AlterTableType_AT_AddColumn:
			column := cmd.Def.GetColumnDef()
			if column != nil {
				name := column.Colname
				if name == "" {
					name = cmd.Name
				}
				if s.types[table] != nil {
					s.types[table][name] = migrationType(column)
				}
				if s.notNull[table] != nil {
					s.notNull[table][name] = columnIsNotNull(column)
				}
				for _, cn := range column.GetConstraints() {
					c := cn.GetConstraint()
					switch c.GetContype() {
					case pgquery.ConstrType_CONSTR_PRIMARY:
						s.recordIndexed(table, []string{name})
					case pgquery.ConstrType_CONSTR_UNIQUE:
						s.recordIndexed(table, []string{name})
						s.inspectUniqueColumns(table, []string{name}, c.GetNullsNotDistinct())
					case pgquery.ConstrType_CONSTR_FOREIGN:
						s.inspectForeignKey(table, []string{name}, c)
					}
				}
			}
		case pgquery.AlterTableType_AT_AlterColumnType:
			column := cmd.Def.GetColumnDef()
			if column != nil && s.types[table] != nil {
				name := column.Colname
				if name == "" {
					name = cmd.Name
				}
				s.types[table][name] = migrationType(column)
			}
		case pgquery.AlterTableType_AT_AddConstraint:
			c := cmd.Def.GetConstraint()
			switch c.GetContype() {
			case pgquery.ConstrType_CONSTR_PRIMARY:
				keys := sqlNames(c.Keys)
				s.recordIndexed(table, keys)
				if s.notNull[table] != nil {
					for _, k := range keys {
						s.notNull[table][k] = true
					}
				}
			case pgquery.ConstrType_CONSTR_UNIQUE:
				keys := sqlNames(c.Keys)
				s.recordIndexed(table, keys)
				s.inspectUniqueColumns(table, keys, c.GetNullsNotDistinct())
			case pgquery.ConstrType_CONSTR_FOREIGN:
				s.inspectForeignKey(table, sqlNames(c.FkAttrs), c)
			}
		case pgquery.AlterTableType_AT_SetNotNull:
			if s.notNull[table] != nil {
				s.notNull[table][cmd.Name] = true
			}
		case pgquery.AlterTableType_AT_DropNotNull:
			if s.notNull[table] != nil {
				s.notNull[table][cmd.Name] = false
			}
		case pgquery.AlterTableType_AT_DropColumn:
			delete(s.types[table], cmd.Name)
			delete(s.notNull[table], cmd.Name)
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
	s := migrationState{
		report:      MigrationLintReport{Findings: []MigrationFinding{}},
		prior:       map[string]bool{},
		indexes:     map[string]string{},
		indexedCols: map[string][][]string{},
		types:       map[string]map[string]string{},
		notNull:     map[string]map[string]bool{},
		shared:      sharedTables,
	}
	for _, file := range slices.Sorted(maps.Keys(files)) {
		s.file, s.same, s.allowed = file, map[string]bool{}, map[string]bool{}
		s.fileFKs, s.lockTimeout, s.lockFlagged = nil, false, false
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
		// First pass over CREATE TABLE: record table columns, types, nullability, PKs, and constraints.
		for _, raw := range tree.Stmts {
			n := raw.Stmt
			if c := n.GetCreateStmt(); c != nil && publicRelation(c.Relation) {
				name := c.Relation.Relname
				s.same[name] = true
				s.types[name] = map[string]string{}
				s.notNull[name] = map[string]bool{}
				for _, elt := range c.TableElts {
					if col := elt.GetColumnDef(); col != nil {
						s.types[name][col.Colname] = migrationType(col)
						s.notNull[name][col.Colname] = columnIsNotNull(col)
						if col.Colname == "tenant" {
							tenants[name] = true
						}
					}
					if con := elt.GetConstraint(); con != nil && con.GetContype() == pgquery.ConstrType_CONSTR_PRIMARY {
						keys := sqlNames(con.Keys)
						s.recordIndexed(name, keys)
						for _, k := range keys {
							s.notNull[name][k] = true
						}
					}
				}
				// Inspect inline & table-level UNIQUE and FOREIGN KEY constraints after all columns/PKs are registered.
				for _, elt := range c.TableElts {
					if col := elt.GetColumnDef(); col != nil {
						for _, cn := range col.GetConstraints() {
							con := cn.GetConstraint()
							switch con.GetContype() {
							case pgquery.ConstrType_CONSTR_PRIMARY:
								s.recordIndexed(name, []string{col.Colname})
							case pgquery.ConstrType_CONSTR_UNIQUE:
								s.recordIndexed(name, []string{col.Colname})
								s.inspectUniqueColumns(name, []string{col.Colname}, con.GetNullsNotDistinct())
							case pgquery.ConstrType_CONSTR_FOREIGN:
								s.inspectForeignKey(name, []string{col.Colname}, con)
							}
						}
					}
					if con := elt.GetConstraint(); con != nil {
						switch con.GetContype() {
						case pgquery.ConstrType_CONSTR_UNIQUE:
							keys := sqlNames(con.Keys)
							s.recordIndexed(name, keys)
							s.inspectUniqueColumns(name, keys, con.GetNullsNotDistinct())
						case pgquery.ConstrType_CONSTR_FOREIGN:
							s.inspectForeignKey(name, sqlNames(con.FkAttrs), con)
						}
					}
				}
			}
		}
		for _, raw := range tree.Stmts {
			n := raw.Stmt
			switch {
			case n.GetVariableSetStmt() != nil:
				if setsPositiveLockTimeout(n.GetVariableSetStmt()) {
					s.lockTimeout = true
				}
			case n.GetViewStmt() != nil:
				v := n.GetViewStmt()
				if publicRelation(v.View) && !viewHasSecurityInvoker(v.Options) {
					s.add("ERROR", "VIEW_MISSING_SECURITY_INVOKER", v.View.Relname,
						"PostgreSQL views execute as the view owner by default and bypass FORCE ROW LEVEL SECURITY.",
						"Define the view with WITH (security_invoker = true).")
				}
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
						s.noteBlockingDDL(table)
						s.add("WARN", "REQUIRE_CONCURRENT_INDEX", table, "Creating an index blocks writes.", "Create the index CONCURRENTLY outside a transaction.")
					}
					if idx.Idxname != "" {
						s.indexes[idx.Idxname] = table
					}
					var cols []string
					for _, p := range idx.IndexParams {
						colName := p.GetIndexElem().GetName()
						if colName == "" {
							break
						}
						cols = append(cols, colName)
					}
					if idx.WhereClause == nil && len(cols) > 0 {
						s.recordIndexed(table, cols)
						if idx.Unique {
							s.inspectUniqueColumns(table, cols, idx.NullsNotDistinct)
						}
					}
				}
			case n.GetDropStmt() != nil:
				d := n.GetDropStmt()
				if d.Behavior == pgquery.DropBehavior_DROP_CASCADE {
					target := ""
					if len(d.Objects) > 0 {
						if names := sqlNames(d.Objects[0].GetList().GetItems()); len(names) > 0 {
							target = names[len(names)-1]
						} else if str := d.Objects[0].GetString_(); str != nil {
							target = str.Sval
						}
					}
					s.add("ERROR", "DROP_CASCADE_TRAP", target, "DROP ... CASCADE silently removes dependent views, foreign keys, and policies.", "Drop dependents explicitly instead of using CASCADE.")
				}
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
							s.noteBlockingDDL(table)
							s.add("WARN", "REQUIRE_CONCURRENT_INDEX", table, "Dropping an index can block access.", "Drop the index CONCURRENTLY outside a transaction.")
						}
						delete(s.indexes, name)
					case pgquery.ObjectType_OBJECT_TABLE:
						if s.old(name) {
							s.noteBlockingDDL(name)
							s.add("WARN", "DESTRUCTIVE_DROP", name, "Dropping a table can break running clients.", "Remove client dependencies before dropping the table.")
						}
						delete(s.prior, name)
						delete(s.same, name)
						delete(s.types, name)
						delete(s.notNull, name)
						delete(s.indexedCols, name)
					}
				}
			}
		}
		for _, fk := range s.fileFKs {
			if !s.hasSupportingIndex(fk.table, fk.cols) {
				s.add("WARN", "UNINDEXED_FOREIGN_KEY", fk.table,
					fmt.Sprintf("Foreign key (%s) has no supporting index; parent DELETE/UPDATE will sequentially scan %s.", strings.Join(fk.cols, ", "), fk.table),
					fmt.Sprintf("Add an index on %s (%s).", fk.table, strings.Join(fk.cols, ", ")))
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
