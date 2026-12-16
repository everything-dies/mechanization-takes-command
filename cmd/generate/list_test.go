package main

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestListBuildChecksSortColumns exercises the declared orders against the generated catalog.
func TestListBuildChecksSortColumns(test *testing.T) {
	root := filepath.Join("..", "..")
	for _, fixture := range []struct {
		row        string
		columns    []string
		diagnostic string
	}{
		{"facilities", []string{"-updated_at", "-id"}, ""},
		{"facilities", []string{"kind", "name"}, ""},
		{"tariffs", []string{"daily_cap"}, "tariffs.daily_cap is nullable"},
		{"facilities", []string{"unknown"}, "facilities.unknown does not exist"},
		{"facilities", []string{"name", "-updated_at"}, "must sort in the same direction"},
		{"facilities", []string{"id", "name"}, "id is not last"},
	} {
		test.Run(fixture.row+"/"+strings.Join(fixture.columns, ","), func(test *testing.T) {
			list := &List{Row: fixture.row, Sort: "directory", Sorts: map[string][]string{"directory": fixture.columns}, Size: 1, Max: 2}
			err := list.check()
			if err == nil {
				err = list.checkSchema(root)
			}
			if fixture.diagnostic != "" {
				expect(test, err, fixture.diagnostic)
			} else if err != nil {
				test.Fatal(err)
			}
		})
	}
}

// TestSerializableDeclarationChecksRetrySafety checks retry defaults and incompatible settings.
func TestSerializableDeclarationChecksRetrySafety(test *testing.T) {
	for _, fixture := range []struct{ fields, expected, diagnostic string }{
		{`"isolation":"serializable"`, "Retries: 3", ""},
		{`"isolation":"serializable","retries":0`, "Retries: 0", ""},
		{`"isolation":"serializable","calls":{}`, "", "isolation cannot be combined with calls"},
		{`"isolation":"serializable","optional":true`, "", "isolation cannot be combined"},
		{`"isolation":"serializable","work":"process","capacity":{"waiting":1,"workers":1}`, "", "isolation cannot be combined"},
		{`"isolation":"serializable","retries":-1`, "", "nonnegative integer"},
		{`"retries":1`, "", "requires serializable isolation"},
		{`"isolation":"repeatable read"`, "", "isolation must be serializable"},
	} {
		test.Run(fixture.fields, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "order-rules", `{"route":"PUT /rules",`+fixture.fields+`}`, "")
			declaration, err := read(filepath.Join(root, "features", "order-rules", "feature.json"), nil)
			if fixture.diagnostic != "" {
				expect(test, err, fixture.diagnostic)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			generated := wiring("orderrules", declaration, nil, nil)
			if !strings.Contains(generated, fixture.expected) || !strings.Contains(generated, "Isolation: platform.Serializable") {
				test.Fatalf("generated declaration lacks serializable isolation or %s:\n%s", fixture.expected, generated)
			}
		})
	}
}
