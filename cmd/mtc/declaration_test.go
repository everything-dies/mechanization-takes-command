package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGatingDeclarations checks the gate vocabulary and the generated runtime settings.
func TestGatingDeclarations(test *testing.T) {
	for _, scenario := range []struct {
		name, declaration, expected, problem string
	}{
		{"HTTP environments", `{"route":"GET /seed","environments":["local","test"],"regionSwitch":true}`, `Environments: []platform.Environment{"local", "test"}`, ""},
		{"saga switch", `{"kind":"saga","route":"POST /orders","deadline":"1s","steps":[{"name":"ship"}],"regionSwitch":true}`, "RegionSwitch: true", ""},
		{"optional consumer", `{"kind":"consumer","topic":"events","skipMissingQueue":true}`, "SkipMissingQueue: true", ""},
		{"optional projection", `{"kind":"projection","topic":"events","view":"orders","skipMissingQueue":true}`, "SkipMissingQueue: true", ""},
		{"unknown environment", `{"route":"GET /seed","environments":["testing"]}`, "", `unknown environment "testing"`},
		{"empty environments", `{"route":"GET /seed","environments":[]}`, "", "environments must list at least one environment"},
		{"queue switch on HTTP", `{"route":"GET /seed","skipMissingQueue":true}`, "", `field "skipMissingQueue" does not apply to kind "http"`},
		{"environments on a consumer", `{"kind":"consumer","topic":"events","environments":["test"]}`, "", `field "environments" does not apply to kind "consumer"`},
		{"push with optional queue", `{"kind":"consumer","topic":"events","ingress":{"kind":"push","route":"POST /push/events"},"skipMissingQueue":true}`, "", `skipMissingQueue cannot be used with push ingress`},
		{"push needs route", `{"kind":"consumer","topic":"events","ingress":{"kind":"push"}}`, "", `push ingress needs a route`},
		{"push projection", `{"kind":"projection","topic":"parking.forecasts","view":"forecast","ingress":{"kind":"push","route":"POST /push/forecasts"}}`, `factory.PushIngress{Route: "POST /push/forecasts", Protocol: "cloudevents"}`, ""},
		{"push needs POST", `{"kind":"consumer","topic":"parking.forecasts","ingress":{"kind":"push","route":"GET /push/forecasts"}}`, "", `ingress.route must be a POST route`},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "gated", scenario.declaration, "")
			declaration, err := read(filepath.Join(root, "features", "gated", "feature.json"), nil)
			if scenario.problem != "" {
				expect(test, err, scenario.problem)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			if generated := wiring("gated", declaration, nil, nil); !strings.Contains(generated, scenario.expected) {
				test.Fatalf("generated declaration lacks %q:\n%s", scenario.expected, generated)
			}
		})
	}
}

func TestFileDeclarationRefusals(test *testing.T) {
	const settings = `"file":{"bucket":"imports","name":"object","format":"csv","maxBytes":1024,"maxRows":10}`
	const grant = `"files":{"imports":{"mode":"read","limit":1024}}`
	const exclusive = `"exclusive":"region"`
	const object = "Object string"
	const contract = "package importfile\n" +
		"type Event struct { " + object + " `json:\"object,omitempty\"` }\n" +
		"func Identify(event Event) string { return \"\" }\n" +
		"func Handle(ctx context.Context, env factory.Env, event Event, rows [][]string) error { return nil }\n"
	for _, fixture := range []struct{ name, settings, grant, exclusive, event, problem string }{
		{"missing exclusive", settings, grant, "", object, `file consumer needs "exclusive": "region"`},
		{"exclusive without file", "", "", exclusive, object, "exclusive requires file"},
		{"empty exclusive", settings, grant, `"exclusive":""`, object, "exclusive must be region"},
		{"unsupported exclusive", settings, grant, `"exclusive":"city"`, object, "exclusive must be region"},
		{"missing bucket", strings.Replace(settings, "imports", "", 1), grant, exclusive, object, "file.bucket is required"},
		{"missing name", strings.Replace(settings, "object", "", 1), grant, exclusive, object, "file.name is required"},
		{"unsupported format", strings.Replace(settings, "csv", "json", 1), grant, exclusive, object, "file.format must be csv"},
		{"missing bytes", strings.Replace(settings, `,"maxBytes":1024`, "", 1), grant, exclusive, object, "file.maxBytes must be positive"},
		{"zero bytes", strings.Replace(settings, `"maxBytes":1024`, `"maxBytes":0`, 1), grant, exclusive, object, "file.maxBytes must be positive"},
		{"missing rows", strings.Replace(settings, `,"maxRows":10`, "", 1), grant, exclusive, object, "file.maxRows must be positive"},
		{"negative rows", strings.Replace(settings, `"maxRows":10`, `"maxRows":-1`, 1), grant, exclusive, object, "file.maxRows must be positive"},
		{"missing grant", settings, "", exclusive, object, "file.bucket requires a files.imports grant"},
		{"wrong grant", settings, strings.Replace(grant, "read", "write", 1), exclusive, object, "files.imports must grant read"},
		{"above grant limit", settings, strings.Replace(grant, "1024", "512", 1), exclusive, object, "file.maxBytes must not exceed files.imports.limit"},
		{"no matching field", settings, grant, exclusive, "object string", `file.name "object" must name a string JSON field of Event`},
		{"non-string field", settings, grant, exclusive, "Object int", `file.name "object" must name a string JSON field of Event`},
		{"latest mode", settings, grant, exclusive + `,"mode":"latest"`, object, `file consumer cannot use mode "latest"`},
		{"push ingress", settings, grant, exclusive + `,"ingress":{"kind":"push","route":"POST /files"}`, object, `file consumer cannot use ingress.kind "push"`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			var declaration strings.Builder
			declaration.WriteString(`{"kind":"consumer","topic":"occupancy.files"`)
			for _, setting := range []string{fixture.settings, fixture.grant, fixture.exclusive} {
				if setting != "" {
					declaration.WriteString("," + setting)
				}
			}
			feature(test, root, "import-occupancy-file", declaration.String()+"}", strings.Replace(contract, object, fixture.event, 1))
			expect(test, run(test, root), fixture.problem)
		})
	}
}

// TestTenantAndSharedDeclarations checks the regional scope and shared table vocabulary.
func TestTenantAndSharedDeclarations(test *testing.T) {
	for _, fixture := range []struct {
		name, declaration, problem string
	}{
		{"regional role and shared tenants", `{"route":"POST /cities","tenant":{"from":"none"},"roles":["city-admin"],"shared":["tenants"]}`, ""},
		{"missing global role", `{"route":"POST /cities","tenant":{"from":"none"}}`, `tenant.from "none" requires a global role`},
		{"blank global role", `{"route":"POST /cities","tenant":{"from":"none"},"roles":[" "]}`, `tenant.from "none" requires a global role`},
		{"unknown tenant source", `{"route":"POST /cities","tenant":{"from":"regional"}}`, `unsupported tenant.from "regional"`},
		{"missing tenant object", `{"route":"POST /cities","tenant":null}`, "tenant must be an object"},
		{"tenant source on consumer", `{"kind":"consumer","topic":"parking","tenant":{"from":"none"}}`, `field "tenant" does not apply to kind "consumer"`},
		{"tenant table is not shared", `{"route":"POST /cities","shared":["tariffs"]}`, `shared table "tariffs" is not declared`},
		{"duplicate shared table", `{"route":"POST /cities","shared":["tenants","tenants"]}`, `shared table "tenants" is listed more than once`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "set-up-city", fixture.declaration, "")
			err := run(test, root)
			if fixture.problem != "" {
				expect(test, err, filepath.Join("set-up-city", "feature.json"), fixture.problem)
			} else if err != nil {
				test.Fatal(err)
			}
		})
	}
}

func TestAuthDeclarationRefusals(test *testing.T) {
	for _, fixture := range []struct{ name, auth, tenant, want string }{
		{"bad-kind", `"auth":{"kind":"basic"}`, "token", `unsupported auth.kind`},
		{"bad-duration", `"auth":{"maxSkew":"later"}`, "token", "auth.maxSkew must be a positive duration"},
		{"zero-skew", `"auth":{"maxSkew":"0s"}`, "token", "auth.maxSkew must be a positive duration"},
		{"empty-skew", `"auth":{"maxSkew":""}`, "token", "auth.maxSkew must be a positive duration"},
		{"partner-without-hmac", `"auth":{"kind":"bearer"}`, "partner", `tenant.from "partner" requires auth.kind "hmac"`},
		{"partner-default-bearer", `"kind":"http"`, "partner", `tenant.from "partner" requires auth.kind "hmac"`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			declaration := `{"route":"GET /cities","permission":"read",` + fixture.auth + `,"tenant":{"from":"` + fixture.tenant + `"}}`
			feature(test, root, fixture.name, declaration, "")
			expect(test, run(test, root), fixture.want)
		})
	}
}

func TestClosedDeclarations(test *testing.T) {
	const transient = "func Transient(err error) bool { return false }\n"
	cases := []struct {
		name, declaration, contracts, file, problem string
	}{
		{"duplicate key", `{"route":"GET /x","calls":{"upstream":{"attempts":1,"attempts":2}}}`, "", "feature.json", `duplicate JSON key "attempts"`},
		{"trailing data", spec + " {}", "", "feature.json", "trailing data after the JSON object"},
		{"trailing garbage", spec + " garbage", "", "feature.json", "trailing data after the JSON object"},
		{"irrelevant field", `{"kind":"consumer","topic":"events","status":0}`, "", "feature.json", `field "status" does not apply to kind "consumer"`},
		{"irrelevant null field", `{"kind":"projection","topic":"events","view":"orders","calls":null}`, "", "feature.json", `field "calls" does not apply to kind "projection"`},
		{"misspelt optional contract", spec, good + "\nfunc Transitent(err error) bool { return false }\n", "contracts.go", "unknown contract Transitent"},
		{"duplicate optional contract", spec, good + "\n" + transient + transient, "contracts.go", "duplicate declaration of contract Transient"},
		{"saga step collision", `{"kind":"saga","route":"POST /x","deadline":"1s","steps":[{"name":"ship-now"},{"name":"ship--now"}]}`, "", "feature.json", `share generated name "StepShipNow"`},
	}
	for _, fixture := range cases {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "payment", fixture.declaration, fixture.contracts)
			expect(test, run(test, root), filepath.Join("payment", fixture.file), fixture.problem)
		})
	}
	test.Run("generated feature name collision", func(test *testing.T) {
		root := test.TempDir()
		feature(test, root, "show-payment", `{"route":"GET /one"}`, "")
		feature(test, root, "showpayment", `{"route":"GET /two"}`, "")
		expect(test, run(test, root), `generated name "showpayment" also used by`,
			filepath.Join("show-payment", "feature.json"), filepath.Join("showpayment", "feature.json"))
	})
}

func TestPushRouteCollision(test *testing.T) {
	for _, pushName := range []string{"a-push", "z-push"} {
		test.Run(pushName, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, pushName, `{"kind":"consumer","topic":"parking.forecasts","ingress":{"kind":"push","route":"POST /push/{zone}"},"audit":false}`, "")
			feature(test, root, "parking-route", `{"route":"POST /push/{id}","audit":false}`, "")
			expect(test, run(test, root), "already answers")
		})
	}
}

func TestHTTPFileBuckets(test *testing.T) {
	for _, fixture := range []struct{ fields, problem string }{
		{`"files":["results"],"readonly":true`, ""},
		{`"files":["results"],"readonly":false`, "read-only steps"},
		{`"files":["results"],"idempotent":true`, "without idempotency"},
		{`"files":["results"],"work":"ask"`, "read-only steps"},
		{`"files":["results"],"tenant":{"from":"none"},"roles":["admin"]`, "tenant-scoped"},
		{`"files":[]`, "at least one bucket"},
		{`"files":["results","results"]`, "distinct"},
		{`"files":["unknown"]`, "buckets.json"},
		{`"files":["shared"]`, `scope "tenant"`},
		{`"files":{"results":{"mode":"write","limit":1}}`, "files"},
	} {
		root := test.TempDir()
		if err := os.WriteFile(filepath.Join(root, "buckets.json"), []byte(`{"results":{"scope":"tenant"},"shared":{"scope":"region"}}`), 0o600); err != nil {
			test.Fatal(err)
		}
		feature(test, root, "reports", `{"route":"GET /reports",`+fixture.fields+"}", "")
		err := run(test, root)
		if fixture.problem != "" {
			expect(test, err, fixture.problem)
			continue
		}
		if err != nil {
			test.Fatal(err)
		}
		dir := filepath.Join(root, "features", "reports")
		contracts := string(readFixture(test, filepath.Join(dir, "contracts.go")))
		wiring := string(readFixture(test, filepath.Join(dir, "zz_generated.go")))
		if !strings.Contains(contracts, "func ReadFiles(ctx context.Context, files platform.ReadFiles, input Input, output *Output) error") ||
			!strings.Contains(wiring, `[]string{"results"}`) || !strings.Contains(strings.Join(strings.Fields(wiring), " "), "ReadFiles: ReadFiles,") {
			test.Fatalf("missing file contracts or wiring:\n%s\n%s", contracts, wiring)
		}
	}
}

func TestSagaBeginReadContract(test *testing.T) {
	root := test.TempDir()
	const declaration = `{"kind":"saga","route":"POST /orders","deadline":"5s","steps":[{"name":"reserve"}]}`
	feature(test, root, "orders", declaration, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	dir := filepath.Join(root, "features", "orders")
	contracts := string(readFixture(test, filepath.Join(dir, "contracts.go")))
	contracts = strings.Replace(contracts, "Begin(caller platform.Identity, input Input) State", "Begin(ctx context.Context, env factory.Env, input Input) (State, error)", 1)
	contracts = strings.Replace(contracts, "return State{}", "return State{}, nil", 1)
	feature(test, root, "orders", declaration, contracts)
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	wiring := string(readFixture(test, filepath.Join(dir, "zz_generated.go")))
	if !strings.Contains(strings.Join(strings.Fields(wiring), " "), "BeginRead: Begin,") {
		test.Fatalf("missing saga lookup:\n%s", wiring)
	}
}
