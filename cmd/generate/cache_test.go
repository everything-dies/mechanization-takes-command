package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestAnswerCacheDeclaration(test *testing.T) {
	const declaration = `"cache":{"ttl":"30s","entries":20}`
	for _, invalid := range []struct{ name, spec, message string }{
		{"writes", `{"route":"POST /facilities",` + declaration + `}`, "cache requires a read-only HTTP"},
		{"resource", `{"route":"GET /facilities/{id}","resource":{"table":"facilities","param":"id"},` + declaration + `}`, "without a resource"},
		{"kind", `{"kind":"consumer","topic":"facilities.changed",` + declaration + `}`, `field "cache" does not apply`},
		{"ttl", `{"route":"GET /facilities","cache":{"ttl":"0s","entries":20}}`, "cache.ttl must be a positive duration"},
		{"entries", `{"route":"GET /facilities","cache":{"ttl":"30s","entries":0}}`, "cache.entries must be a positive whole number"},
		{"fraction", `{"route":"GET /facilities","cache":{"ttl":"30s","entries":1.5}}`, "cannot unmarshal number 1.5"},
		{"null", `{"route":"GET /facilities","cache":null}`, "cache must be an object"},
	} {
		test.Run(invalid.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "list-facilities", invalid.spec, "")
			_, err := read(filepath.Join(root, "features", "list-facilities", "feature.json"), nil)
			expect(test, err, invalid.message)
		})
	}
}

func TestAnswerCacheFilter(test *testing.T) {
	root := test.TempDir()
	const name = "list-facilities"
	dir := filepath.Join(root, "features", name)
	spec := string(readFixture(test, filepath.Join("..", "..", "features", name, "feature.json")))
	spec = strings.Replace(spec, `"work": "list"`, `"work": "list", "cache": {"ttl":"30s", "entries":20}`, 1)
	contracts := string(readFixture(test, filepath.Join("..", "..", "features", name, "contracts.go")))
	contracts = strings.Replace(contracts, "func Filter(_ platform.Identity", "func Filter(officer platform.Identity", 1)

	for _, filter := range []struct {
		name, body string
		refused    bool
	}{
		{"unused", contracts, false},
		{"shadowed", strings.Replace(contracts, "if input.Zone", "{ officer := input; _ = officer }; if input.Zone", 1), false},
		{"used", strings.Replace(contracts, "if input.Zone", "if officer.Tenant", 1), true},
	} {
		test.Run(filter.name, func(test *testing.T) {
			feature(test, root, name, spec, filter.body)
			settings, err := read(filepath.Join(dir, "feature.json"), nil)
			if err != nil {
				test.Fatal(err)
			}
			_, err = build(dir, settings, nil, nil)
			if filter.refused {
				expect(test, err, "cache cannot be used when Filter uses its caller parameter")
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			generated := string(readFixture(test, filepath.Join(dir, "zz_generated.go")))
			if !strings.Contains(generated, "&factory.CacheSettings{TTL: 30 * time.Second, Entries: 20}") {
				test.Errorf("generated facility list is missing its cache settings:\n%s", generated)
			}
		})
	}
}
