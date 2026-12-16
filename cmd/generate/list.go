package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

func (list *List) check() error {
	switch {
	case list == nil:
		return errors.New("work \"list\" needs a list declaration")
	case list.Row == "":
		return errors.New("list.row is required")
	case list.Size < 1 || list.Max < list.Size || list.Max == math.MaxInt:
		return errors.New("list.size and list.max must be positive and size must not exceed max")
	case list.Sort == "" || len(list.Sorts[list.Sort]) == 0:
		return errors.New("list.sort must name a default order in list.sorts")
	}
	for _, name := range slices.Sorted(maps.Keys(list.Sorts)) {
		columns := list.Sorts[name]
		if name == "" || len(columns) == 0 {
			return errors.New("list.sorts needs names and at least one column per order")
		}
		descending := strings.HasPrefix(columns[0], "-")
		seen := map[string]bool{}
		for index, order := range columns {
			column, reversed := strings.CutPrefix(order, "-")
			if !tableNamePattern.MatchString(column) || seen[column] || (column == "id" && index != len(columns)-1) {
				return fmt.Errorf("list.sorts.%s: invalid or repeated sort column %q, or id is not last", name, column)
			}
			if descending != reversed {
				return fmt.Errorf("list.sorts.%s: every column must sort in the same direction", name)
			}
			seen[column] = true
		}
	}
	return nil
}

func (list *List) checkSchema(root string) error {
	if list == nil {
		return nil
	}
	if err := checkTableHandle(root, "list.row", list.Row); err != nil {
		return err
	}
	filename := filepath.Join(root, "store", "tables", "zz_catalog.json")
	raw, err := os.ReadFile(filepath.Clean(filename))
	if err != nil {
		return err
	}
	var catalog schemaCatalog
	if err := json.Unmarshal(raw, &catalog); err != nil {
		return err
	}
	for _, schema := range catalog.Catalog.Schemas {
		if schema.Name != "public" {
			continue
		}
		for _, table := range schema.Tables {
			if table.Rel.Name == list.Row {
				return list.checkColumns(table.Columns)
			}
		}
	}
	return fmt.Errorf("list.row %q is missing from the catalog", list.Row)
}

func (list *List) checkColumns(columns []catalogColumn) error {
	for _, name := range slices.Sorted(maps.Keys(list.Sorts)) {
		for _, order := range list.Sorts[name] {
			column := strings.TrimPrefix(order, "-")
			index := slices.IndexFunc(columns, func(candidate catalogColumn) bool { return candidate.Name == column })
			switch {
			case index < 0:
				return fmt.Errorf("list.sorts.%s: %s.%s does not exist", name, list.Row, column)
			case !columns[index].NotNull:
				return fmt.Errorf("list.sorts.%s: %s.%s is nullable", name, list.Row, column)
			}
		}
	}
	return nil
}

func listWiring(endpoint string, list *List) string {
	handle, _ := tableNames(list.Row)
	var sorts strings.Builder
	for _, name := range slices.Sorted(maps.Keys(list.Sorts)) {
		orders := strings.TrimPrefix(stringList(list.Sorts[name], "string"), "[]string")
		fmt.Fprintf(&sorts, "%q: %s,\n", name, orders)
	}
	return fmt.Sprintf("return factory.ServeList(runtime, service, factory.Endpoint[Input, struct{}, factory.ListPage[Output]]{\n%s}, tables.%s, factory.ListOptions{\nSorts: map[string][]string{\n%s},\nSort: %q, Size: %d, Max: %d, Count: %t,\n}, Filter, Show)\n",
		endpoint, handle, sorts.String(), list.Sort, list.Size, list.Max, list.Count)
}
