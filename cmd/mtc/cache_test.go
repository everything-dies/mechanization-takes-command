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

func TestAnswerCacheRefusesAudit(test *testing.T) {
	const cache = `"cache":{"ttl":"30s","entries":20}`
	for _, route := range []struct {
		name, spec string
		refused    bool
	}{
		{"audit", `{"route":"GET /zones",` + cache + `,"audit":{"action":"read-zones"}}`, true},
		{"audit false", `{"route":"GET /zones",` + cache + `,"audit":false}`, false},
		{"no audit", `{"route":"GET /zones",` + cache + `}`, false},
	} {
		test.Run(route.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "list-zones", route.spec, "")
			_, err := read(filepath.Join(root, "features", "list-zones", "feature.json"), nil)
			if route.refused {
				expect(test, err, "cache cannot be used with audit")
				return
			}
			if err != nil {
				test.Fatal(err)
			}
		})
	}
}

func cachedSteps(tag, steps string) string {
	return head + "type Input struct {\n\tZone string " + tag + "\n}\ntype Output struct{}\n\n" +
		"func Validate(input Input) error { return nil }\n" +
		"func Authorize(caller platform.Identity, input Input) error { return nil }\n" +
		"func helper(env factory.Env) (Output, error) { return Output{}, nil }\n" + steps + "\n"
}

func TestAnswerCacheStepsEnvironment(test *testing.T) {
	const spec = `{"route":"GET /zones","cache":{"ttl":"30s","entries":20}}`
	const signature = "func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) "
	for _, steps := range []struct {
		name, body string
		refused    bool
	}{
		{"unused", "func Steps(ctx context.Context, _ factory.Env, input Input) (Output, error) { return Output{}, nil }", false},
		{"transaction", signature + "{ _ = env.Tx; return Output{}, nil }", false},
		{"identifier", signature + "{ _ = env.NewID(); return Output{}, nil }", false},
		{"shadowed", signature + "{ { env := input; _ = env }; return Output{}, nil }", false},
		{"caller", signature + "{ _ = env.Caller.UserID; return Output{}, nil }", true},
		{"city of the caller", signature + "{ _ = env.Caller.Tenant; return Output{}, nil }", true},
		{"helper", signature + "{ return helper(env) }", true},
		{"copy", signature + "{ copied := env; _ = copied; return Output{}, nil }", true},
	} {
		test.Run(steps.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "list-zones", spec, cachedSteps("`json:\"zone\"`", steps.body))
			err := run(test, root)
			if steps.refused {
				expect(test, err, "cache cannot be used when Steps reads env.Caller or passes env on")
				return
			}
			if err != nil {
				test.Fatal(err)
			}
		})
	}
}

func TestAnswerCacheRefusesBind(test *testing.T) {
	const steps = "func Steps(ctx context.Context, _ factory.Env, input Input) (Output, error) { return Output{}, nil }"
	for _, route := range []struct {
		name, spec, tag string
		refused         bool
	}{
		{"query", `{"route":"GET /zones","cache":{"ttl":"30s","entries":20}}`, "`json:\"-\" query:\"zone\"`", false},
		{"path", `{"route":"GET /zones/{zone}","cache":{"ttl":"30s","entries":20}}`, "`json:\"-\" path:\"zone\"`", false},
		{"body only", `{"route":"GET /zones","cache":{"ttl":"30s","entries":20}}`, "`json:\"zone\"`", false},
		{"no cache", `{"route":"GET /zones/{zone}"}`, "`json:\"-\" path:\"zone\"`", false},
	} {
		test.Run(route.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "list-zones", route.spec, cachedSteps(route.tag, steps))
			err := run(test, root)
			if route.refused {
				expect(test, err, "cache cannot be used with Bind")
				return
			}
			if err != nil {
				test.Fatal(err)
			}
		})
	}
}

func TestAnswerCacheFilter(test *testing.T) {
	root := test.TempDir()
	const name = "list-facilities"
	dir := filepath.Join(root, "features", name)
	const spec = `{"route":"GET /facilities","work":"list","cache":{"ttl":"30s","entries":20},
 "list":{"row":"facilities","sorts":{"name":["name"],"newest":["-updated_at"]},"sort":"name","size":50,"max":200,"count":true}}`
	const contracts = `package listfacilities
 import (
 "example.com/checkout/store/tables"
 "github.com/everything-dies/mechanization-takes-command/platform"
 "github.com/everything-dies/mechanization-takes-command/store"
 )
 type Input struct{ Zone string }
 type Row = tables.Facility
 type Output struct{}
 func Validate(input Input) error { return nil }
 func Authorize(_ platform.Identity, _ Input) error { return nil }
 func Filter(officer platform.Identity, input Input) store.Filter[Row] {
 if input.Zone != "" { return tables.Facilities.C.ZoneID.Is(input.Zone) }
 return store.All[Row]()
 }
 func Show(row Row) Output { return Output{} }
 `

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
			settings.modulePath = "example.com/checkout"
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

func TestStringSliceQueryBinding(test *testing.T) {
	root := test.TempDir()
	source := strings.Replace(cachedSteps("`json:\"-\" query:\"zone\"`", "func Steps(ctx context.Context, _ factory.Env, input Input) (Output, error) { return Output{}, nil }"), "Zone string", "Zone []string", 1)
	feature(test, root, "list-zones", `{"route":"GET /zones"}`, source)
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	generated := readFixture(test, filepath.Join(root, "features", "list-zones", "zz_generated.go"))
	if !strings.Contains(string(generated), `request.URL.Query()["zone"]`) || !strings.Contains(string(generated), "len(request.URL.RawQuery)") {
		test.Fatal("missing bounded slice query binding")
	}
}
