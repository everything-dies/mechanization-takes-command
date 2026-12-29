package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	pgquery "github.com/pganalyze/pg_query_go/v6"
)

type tableDefinition struct {
	columns       map[string]*pgquery.ColumnDef
	columnOrder   []string
	indexes       []*pgquery.IndexStmt
	defaults      map[string]*pgquery.Node
	constraints   []*pgquery.Constraint
	uniqueIndexes []*pgquery.IndexStmt
	protected     bool
	guarded       []string
	spatial       map[string]bool
	view          bool
}

// The sqlc catalog describes row types but omits keys, indexes and policies.
func tableSchema(migrations string) (map[string]*tableDefinition, error) {
	tree, err := pgquery.Parse(migrations)
	if err != nil {
		return nil, fmt.Errorf("parse schema migrations: %w", err)
	}
	tables := map[string]*tableDefinition{}
	for _, statement := range tree.Stmts {
		node := statement.Stmt
		switch {
		case node.GetViewStmt() != nil:
			view := node.GetViewStmt()
			if !publicRelation(view.View) {
				continue
			}
			name := view.View.Relname
			if !slices.ContainsFunc(view.Options, invokerEnabled) {
				return nil, fmt.Errorf("view %s: requires security_invoker = true", name)
			}
			tables[name] = &tableDefinition{view: true}
		case node.GetCreateStmt() != nil:
			create := node.GetCreateStmt()
			if !publicRelation(create.Relation) {
				continue
			}
			table := &tableDefinition{columns: map[string]*pgquery.ColumnDef{}, defaults: map[string]*pgquery.Node{}, spatial: map[string]bool{}}
			for _, element := range create.TableElts {
				if column := element.GetColumnDef(); column != nil {
					table.addColumn(column)
				} else if constraint := element.GetConstraint(); constraint != nil {
					table.constraints = append(table.constraints, constraint)
				}
			}
			tables[create.Relation.Relname] = table
		case node.GetSelectStmt() != nil:
			selectStatement := node.GetSelectStmt()
			name := tenantTableCall(selectStatement)
			if table := tables[name]; table != nil {
				table.protected = true
			}
			for _, target := range selectStatement.TargetList {
				call := target.GetResTarget().GetVal().GetFuncCall()
				names := sqlNames(call.GetFuncname())
				if slices.Equal(names, []string{"public", "guard_columns"}) || slices.Equal(names, []string{"guard_columns"}) {
					if err := recordGuard(tables, call.GetArgs()); err != nil {
						return nil, err
					}
				}
			}
		case node.GetIndexStmt() != nil:
			index := node.GetIndexStmt()
			table := tables[index.Relation.Relname]
			if table == nil || !publicRelation(index.Relation) {
				continue
			}
			table.indexes = append(table.indexes, index)
			if index.Unique {
				table.uniqueIndexes = append(table.uniqueIndexes, index)
			}
			if index.AccessMethod == "gist" && index.WhereClause == nil {
				for _, parameter := range index.IndexParams {
					table.spatial[parameter.GetIndexElem().GetName()] = true
				}
			}
		case node.GetAlterTableStmt() != nil:
			alter := node.GetAlterTableStmt()
			if !publicRelation(alter.Relation) {
				continue
			}
			table := tables[alter.Relation.Relname]
			for _, element := range alter.Cmds {
				command := element.GetAlterTableCmd()
				if alter.Objtype == pgquery.ObjectType_OBJECT_VIEW || (table != nil && table.view) {
					for _, option := range command.Def.GetList().GetItems() {
						if option.GetDefElem().GetDefname() == "security_invoker" &&
							(command.Subtype == pgquery.AlterTableType_AT_ResetRelOptions || !invokerEnabled(option)) {
							return nil, fmt.Errorf("view %s: requires security_invoker = true", alter.Relation.Relname)
						}
					}
				} else if table != nil {
					table.alter(command)
				}
			}
		case node.GetDropStmt() != nil:
			drop := node.GetDropStmt()
			for _, object := range drop.Objects {
				name := sqlNames(object.GetList().GetItems())
				switch {
				case (drop.RemoveType == pgquery.ObjectType_OBJECT_TABLE || drop.RemoveType == pgquery.ObjectType_OBJECT_VIEW) &&
					len(name) != 0 && (len(name) == 1 || name[len(name)-2] == "public"):
					delete(tables, name[len(name)-1])
				case drop.RemoveType == pgquery.ObjectType_OBJECT_POLICY && len(name) >= 2 &&
					slices.Contains([]string{"tenant_scope", "tenant_insert", "tenant_update", "tenant_delete"}, name[len(name)-1]):
					if table := tables[name[len(name)-2]]; table != nil {
						table.protected = false
					}
				}
			}
		}
	}
	return tables, nil
}

func invokerEnabled(option *pgquery.Node) bool {
	definition := option.GetDefElem()
	if definition.GetDefname() != "security_invoker" {
		return false
	}
	argument := definition.GetArg()
	switch strings.ToLower(argument.GetString_().GetSval()) {
	case "true", "on", "yes", "1":
		return true
	default:
		return argument == nil || argument.GetInteger().GetIval() == 1
	}
}

func (table *tableDefinition) checkSharedForeignKeys(tables map[string]*tableDefinition, shared []string) error {
	constraints := slices.Clone(table.constraints)
	for _, name := range slices.Sorted(maps.Keys(table.columns)) {
		for _, element := range table.columns[name].Constraints {
			constraints = append(constraints, element.GetConstraint())
		}
	}
	for _, constraint := range constraints {
		target := constraint.GetPktable()
		if target != nil && publicRelation(target) && tables[target.Relname] != nil && !slices.Contains(shared, target.Relname) {
			return fmt.Errorf("shared table cannot reference tenant table %q", target.Relname)
		}
	}
	return nil
}

func (table *tableDefinition) checkTenantUniqueness() error {
	for _, index := range table.uniqueIndexes {
		if !slices.ContainsFunc(index.IndexParams, func(parameter *pgquery.Node) bool {
			return parameter.GetIndexElem().GetName() == "tenant"
		}) {
			return fmt.Errorf("unique index %s must include tenant", index.Idxname)
		}
	}
	for _, constraint := range table.constraints {
		if constraint.GetContype() == pgquery.ConstrType_CONSTR_EXCLUSION &&
			!slices.ContainsFunc(constraint.GetExclusions(), func(element *pgquery.Node) bool {
				parts := element.GetList().GetItems()
				return len(parts) != 0 && parts[0].GetIndexElem().GetName() == "tenant"
			}) {
			return fmt.Errorf("exclusion constraint %s must include tenant", constraint.Conname)
		}
		if constraint.GetContype() != pgquery.ConstrType_CONSTR_UNIQUE || slices.Contains(sqlNames(constraint.Keys), "tenant") {
			continue
		}
		if constraint.Indexname != "" && slices.ContainsFunc(table.uniqueIndexes, func(index *pgquery.IndexStmt) bool {
			return index.Idxname == constraint.Indexname
		}) {
			continue
		}
		return fmt.Errorf("unique constraint (%s) must include tenant", strings.Join(sqlNames(constraint.Keys), ", "))
	}
	for _, name := range slices.Sorted(maps.Keys(table.columns)) {
		if name != "tenant" && slices.ContainsFunc(table.columns[name].Constraints, func(node *pgquery.Node) bool {
			return node.GetConstraint().GetContype() == pgquery.ConstrType_CONSTR_UNIQUE
		}) {
			return fmt.Errorf("unique constraint (%s) must include tenant", name)
		}
	}
	return nil
}

func (table *tableDefinition) alter(command *pgquery.AlterTableCmd) {
	switch command.Subtype {
	case pgquery.AlterTableType_AT_AddConstraint:
		table.constraints = append(table.constraints, command.Def.GetConstraint())
	case pgquery.AlterTableType_AT_DropConstraint:
		table.constraints = slices.DeleteFunc(table.constraints, func(constraint *pgquery.Constraint) bool {
			return constraint.Conname == command.Name
		})
	case pgquery.AlterTableType_AT_AddColumn:
		column := command.Def.GetColumnDef()
		table.addColumn(column)
	case pgquery.AlterTableType_AT_DropColumn:
		table.columnOrder = slices.DeleteFunc(table.columnOrder, func(name string) bool { return name == command.Name })
		delete(table.columns, command.Name)
		delete(table.defaults, command.Name)
	case pgquery.AlterTableType_AT_SetNotNull, pgquery.AlterTableType_AT_DropNotNull:
		if column := table.columns[command.Name]; column != nil {
			column.IsNotNull = command.Subtype == pgquery.AlterTableType_AT_SetNotNull
		}
	case pgquery.AlterTableType_AT_AlterColumnType:
		if column := table.columns[command.Name]; column != nil && command.Def.GetColumnDef() != nil {
			column.TypeName = command.Def.GetColumnDef().TypeName
		}
	case pgquery.AlterTableType_AT_ColumnDefault:
		table.defaults[command.Name] = command.Def
	case pgquery.AlterTableType_AT_DisableRowSecurity, pgquery.AlterTableType_AT_NoForceRowSecurity:
		table.protected = false
	}
}

func (table *tableDefinition) addColumn(column *pgquery.ColumnDef) {
	if table.columns[column.Colname] == nil {
		table.columnOrder = append(table.columnOrder, column.Colname)
	}
	table.columns[column.Colname] = column
	for _, element := range column.Constraints {
		constraint := element.GetConstraint()
		switch constraint.GetContype() {
		case pgquery.ConstrType_CONSTR_DEFAULT:
			table.defaults[column.Colname] = constraint.RawExpr
		case pgquery.ConstrType_CONSTR_NOTNULL:
			column.IsNotNull = true
		}
	}
}

func publicRelation(relation *pgquery.RangeVar) bool {
	return relation.Schemaname == "" || relation.Schemaname == "public"
}

func sqlNames(nodes []*pgquery.Node) []string {
	names := make([]string, len(nodes))
	for index, node := range nodes {
		names[index] = node.GetString_().GetSval()
	}
	return names
}

func tenantTableCall(selectStatement *pgquery.SelectStmt) string {
	for _, target := range selectStatement.TargetList {
		call := target.GetResTarget().GetVal().GetFuncCall()
		names := sqlNames(call.GetFuncname())
		if !slices.Equal(names, []string{"tenant_table"}) && !slices.Equal(names, []string{"public", "tenant_table"}) {
			continue
		}
		if len(call.GetArgs()) == 1 {
			name := call.Args[0].GetAConst().GetSval().GetSval()
			return strings.TrimPrefix(name, "public.")
		}
	}
	return ""
}

func recordGuard(tables map[string]*tableDefinition, args []*pgquery.Node) error {
	if len(args) != 2 {
		return errors.New("guard_columns requires a table name and a column array")
	}
	target, columns := args[0], args[1]
	if cast := target.GetTypeCast(); cast != nil {
		target = cast.Arg
	}
	if cast := columns.GetTypeCast(); cast != nil {
		columns = cast.Arg
	}
	targetName := target.GetAConst().GetSval().GetSval()
	name := strings.TrimPrefix(targetName, "public.")
	table := tables[name]
	if table == nil || table.view {
		return fmt.Errorf("guard_columns: unknown table %q", targetName)
	}
	elements := columns.GetAArrayExpr().GetElements()
	if len(elements) == 0 {
		return fmt.Errorf("guard_columns: table %s requires a non-empty ARRAY of column names", name)
	}
	for _, column := range []string{"tenant", "id"} {
		if table.columns[column] == nil {
			return fmt.Errorf("guard_columns: table %s has no column %q", name, column)
		}
	}
	guarded := make([]string, len(elements))
	for index, element := range elements {
		column := element.GetAConst().GetSval().GetSval()
		if table.columns[column] == nil {
			return fmt.Errorf("guard_columns: table %s has no column %q", name, column)
		}
		guarded[index] = column
	}
	table.guarded = guarded
	return nil
}

func referencesTenantID(constraint *pgquery.Constraint) bool {
	target := constraint.GetPktable()
	return target != nil && publicRelation(target) && target.Relname == "tenants" &&
		(len(constraint.PkAttrs) == 0 || slices.Equal(sqlNames(constraint.PkAttrs), []string{"id"}))
}

func checkTable(table catalogTable, definition *tableDefinition, tenant bool) error {
	if definition == nil {
		return errors.New("missing table declaration in migrations")
	}
	if !tableNamePattern.MatchString(table.Rel.Name) {
		return errors.New("expected a lower-case SQL identifier")
	}
	columns := make(map[string]catalogColumn, len(table.Columns))
	for _, column := range table.Columns {
		if !tableNamePattern.MatchString(column.Name) {
			return fmt.Errorf("column %s must be a lower-case SQL identifier", column.Name)
		}
		columns[column.Name] = column
	}
	for _, column := range definition.guarded {
		if _, exists := columns[column]; !exists {
			return fmt.Errorf("guard_columns: missing column %q from catalog", column)
		}
	}
	scope, hasTenant := columns["tenant"]
	if tenant && (!hasTenant || scope.Type.Name != "text" || !scope.NotNull || scope.IsArray) {
		return errors.New("expected tenant text NOT NULL or a declaration in shared.json")
	}
	if !tenant && hasTenant {
		return errors.New("shared table declares a tenant column")
	}
	key := []string{"id"}
	if tenant {
		key = []string{"tenant", "id"}
	}
	id := columns["id"]
	if id.Type.Name != "text" || id.IsArray || !slices.Equal(tableKey(definition), key) {
		return fmt.Errorf("expected id text and PRIMARY KEY (%s)", strings.Join(key, ", "))
	}
	version := columns["version"]
	if version.Type.Name != "int8" || version.Type.Schema != "pg_catalog" || !version.NotNull || version.IsArray {
		return errors.New("expected version bigint NOT NULL")
	}
	if definition.defaults["version"].GetAConst().GetIval().GetIval() != 1 {
		return errors.New("expected version DEFAULT 1")
	}
	if tenant && !tenantDefault(definition.defaults["tenant"]) {
		return errors.New("tenant must default to current_setting('app.tenant')")
	}
	if tenant && !definition.protected {
		return errors.New("missing forced tenant policy from tenant_table")
	}
	for _, constraint := range definition.constraints {
		if tenant && constraint.Contype == pgquery.ConstrType_CONSTR_FOREIGN {
			local, referenced := sqlNames(constraint.FkAttrs), sqlNames(constraint.PkAttrs)
			if slices.Equal(local, []string{"tenant"}) && referencesTenantID(constraint) {
				continue
			}
			if len(local) != 2 || local[0] != "tenant" || !slices.Equal(referenced, []string{"tenant", "id"}) {
				return fmt.Errorf("foreign key (%s) must pair (tenant, column) with (tenant, id)", strings.Join(local, ", "))
			}
		}
	}
	for _, column := range table.Columns {
		if tenant && slices.ContainsFunc(definition.columns[column.Name].GetConstraints(), func(constraint *pgquery.Node) bool {
			return constraint.GetConstraint().GetContype() == pgquery.ConstrType_CONSTR_FOREIGN && (column.Name != "tenant" || !referencesTenantID(constraint.GetConstraint()))
		}) {
			return fmt.Errorf("foreign key (%s) must pair (tenant, column) with (tenant, id)", column.Name)
		}
		if column.Type.Name == "geometry" {
			modifiers := definition.columns[column.Name].GetTypeName().GetTypmods()
			if len(modifiers) != 2 || modifiers[1].GetAConst().GetIval().GetIval() != 4326 {
				return fmt.Errorf("geometry column %s requires SRID 4326", column.Name)
			}
			if !definition.spatial[column.Name] {
				return fmt.Errorf("geometry column %s requires a GiST index", column.Name)
			}
		}
	}
	return nil
}

func tenantDefault(expression *pgquery.Node) bool {
	call := expression.GetFuncCall()
	names := sqlNames(call.GetFuncname())
	arguments := call.GetArgs()
	return (slices.Equal(names, []string{"current_setting"}) || slices.Equal(names, []string{"pg_catalog", "current_setting"})) &&
		(len(arguments) == 1 || len(arguments) == 2) && arguments[0].GetAConst().GetSval().GetSval() == "app.tenant"
}

func tableKey(definition *tableDefinition) []string {
	for _, constraint := range definition.constraints {
		if constraint.Contype == pgquery.ConstrType_CONSTR_PRIMARY {
			return sqlNames(constraint.Keys)
		}
	}
	if slices.ContainsFunc(definition.columns["id"].GetConstraints(), func(constraint *pgquery.Node) bool {
		return constraint.GetConstraint().GetContype() == pgquery.ConstrType_CONSTR_PRIMARY
	}) {
		return []string{"id"}
	}
	return nil
}
