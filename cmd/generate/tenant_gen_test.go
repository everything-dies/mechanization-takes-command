package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTenantDeclarationsAndWiring(test *testing.T) {
	for _, fixture := range []struct {
		name, declaration, problem string
		wired                      []string
	}{
		{"path", `{"route":"GET /cities/{city}","tenant":{"from":"path","param":"city"},"permission":"read"}`, "",
			[]string{`factory.TenantSource{From: "path", Param: "city"}`, `"read"`}},
		{"bad-parameter", `{"route":"GET /cities/{city}","tenant":{"from":"path","param":"id"},"permission":"read"}`, `tenant.param "id" is not a parameter`, nil},
		{"missing-permission", `{"route":"GET /cities/{city}","tenant":{"from":"path","param":"city"}}`, "path requires permission", nil},
		{"bad-permission", `{"route":"GET /cities","permission":"manage"}`, `unsupported permission "manage"`, nil},
		{"payload-http", `{"route":"GET /cities","tenant":{"from":"payload"}}`, `unsupported tenant.from "payload"`, nil},
		{"envelope-http", `{"route":"GET /cities","tenant":{"from":"envelope"}}`, `unsupported tenant.from "envelope"`, nil},
		{"partner", `{"route":"GET /cities","auth":{"kind":"hmac"},"tenant":{"from":"partner"},"permission":"read"}`, "", []string{`From: "partner"`, `"read"`}},
		{"signed-max-skew", `{"route":"GET /cities","auth":{"kind":"hmac","maxSkew":"2m"},"permission":"read"}`, "", []string{"PartnerMaxSkew: 120 * time.Second"}},
		{"token-city", `{"route":"GET /cities","tenant":{"from":"token"},"permission":"read"}`, "", []string{`From: "token"`, `"read"`}},
		{"token-missing-permission", `{"route":"GET /cities","tenant":{"from":"token"}}`, `tenant.from token requires permission`, nil},
		{"partner-missing-permission", `{"route":"GET /cities","auth":{"kind":"hmac"},"tenant":{"from":"partner"}}`, `tenant.from partner requires permission`, nil},
		{"default-token-missing-permission", `{"route":"GET /cities"}`, "a city route requires permission", nil},
		{"regional", `{"route":"POST /cities","tenant":{"from":"none"},"roles":["city-admin"],"shared":["tenants"]}`, "",
			[]string{`From: "none"`, `[]string{"tenants"}`}},
		{"saga", `{"kind":"saga","route":"POST /cities/{city}","tenant":{"from":"path","param":"city"},"permission":"write","deadline":"1s","steps":[{"name":"reserve"}]}`, "",
			[]string{`factory.ServeSaga(`, `From: "path", Param: "city"`, `"write"`}},
		{"consumer-envelope", `{"kind":"consumer","topic":"events","tenant":{"from":"envelope"}}`, "",
			[]string{`factory.Subscribe(`}},
		{"consumer-payload", `{"kind":"consumer","topic":"events","tenant":{"from":"payload"}}`, "",
			[]string{`factory.Subscribe(`, `Tenant:`}},
		{"projection-payload", `{"kind":"projection","topic":"events","tenant":{"from":"payload"},"view":"summary"}`, "",
			[]string{`factory.Follow(`, `Tenant:`}},
		{"fractional-burst", `{"route":"GET /cities","allowance":{"rate":2,"burst":1.5}}`, "cannot unmarshal number 1.5", nil},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, fixture.name, fixture.declaration, "")
			err := run(test, root)
			if fixture.problem != "" {
				expect(test, err, fixture.problem)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			path := filepath.Join(root, "features", fixture.name, "zz_generated.go")
			source, err := os.ReadFile(filepath.Clean(path))
			if err != nil {
				test.Fatal(err)
			}
			for _, snippet := range fixture.wired {
				if !strings.Contains(string(source), snippet) {
					test.Errorf("%s is missing %q:\n%s", path, snippet, source)
				}
			}
		})
	}
}

func TestPayloadTenantContractIsRequiredAndTyped(test *testing.T) {
	const declaration = `{"kind":"consumer","topic":"events","tenant":{"from":"payload"}}`
	const contracts = head + `
type Event struct{}
func Identify(event Event) string { return "" }
func Handle(ctx context.Context, env factory.Env, event Event) error { return nil }
`
	for _, fixture := range []struct{ name, tenant, problem string }{
		{"missing", "", "Tenant is missing"},
		{"wrong-signature", "func Tenant(event Event) string { return \"\" }", "Tenant has the wrong signature"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "consume", declaration, contracts+fixture.tenant)
			expect(test, run(test, root), fixture.problem, "func Tenant(event Event) (string, error)")
		})
	}
	root := test.TempDir()
	feature(test, root, "consume", declaration, "")
	manifest, err := slotsManifest([]string{filepath.Join(root, "features")})
	if err != nil {
		test.Fatal(err)
	}
	for _, slot := range manifest[0].Slots {
		if slot.Name == "Tenant" && !slot.Optional && slot.Signature == "func Tenant(event Event) (string, error)" {
			return
		}
	}
	test.Fatalf("missing required Tenant slot: %+v", manifest[0].Slots)
}

func TestReadPermissionRefusesWritingRoutes(test *testing.T) {
	for _, fixture := range []struct{ name, declaration, contracts, problem string }{
		{"apply", `{"route":"POST /tariffs/{id}","permission":"read","work":"apply","resource":{"table":"tariffs","param":"id"}}`, "", "cannot require only read permission"},
		{"claim", `{"route":"POST /tariffs/{id}","permission":"read","work":"claim","resource":{"table":"tariffs","param":"id"}}`, "", "cannot require only read permission"},
		{"steps", `{"route":"POST /tariffs","permission":"read","work":"steps"}`, "", "cannot require only read permission"},
		{"writable-get", `{"route":"GET /tariffs","permission":"read","readonly":false}`, "", "cannot require only read permission"},
		{"process", `{"route":"POST /tariffs","permission":"read","work":"process","capacity":{"waiting":1,"workers":1}}`, "", "cannot require only read permission"},
		{"saga", `{"kind":"saga","route":"POST /tariffs","permission":"read","deadline":"1s","steps":[{"name":"prepare"}]}`, "", "cannot require only read permission"},
		{"idempotent", `{"route":"GET /tariffs","permission":"read","idempotent":true}`, "", "cannot require only read permission"},
		{"publish", `{"route":"GET /tariffs/{id}","permission":"read","resource":{"table":"tariffs","param":"id"}}`,
			strings.Replace(good, "return Output{}, nil", `return Output{}, env.Publish("tariff.checked", true)`, 1), "Publish requires write permission"},
		{"put", `{"route":"GET /tariffs/{id}","permission":"read","resource":{"table":"tariffs","param":"id"}}`,
			strings.Replace(good, "return Output{}, nil", `_, err := env.Tx.Put("tariffs", "one", true, platform.Absent); return Output{}, err`, 1), "Put requires write permission"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, fixture.name, fixture.declaration, fixture.contracts)
			expect(test, run(test, root), fixture.problem)
		})
	}
}

func TestSharedWritesUseTheStoreRegistry(test *testing.T) {
	contracts := strings.Replace(good, "import (", `import (
	registry "github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"`, 1)
	for _, fixture := range []struct{ name, setting, statement, problem string }{
		{"undeclared", "", `_, err := registry.RegionSettings.Put(ctx, env.Tx, registry.RegionSetting{}, platform.Absent); return Output{}, err`, `write access to shared table "region_settings" requires a shared declaration`},
		{"declared", `,"shared":["region_settings"]`, `_, err := registry.RegionSettings.Put(ctx, env.Tx, registry.RegionSetting{}, platform.Absent); return Output{}, err`, ""},
		{"document-write", "", `_, err := env.Tx.Put("region_settings", "one", true, platform.Absent); return Output{}, err`, `write access to shared table "region_settings" requires a shared declaration`},
		{"read", "", `_, err := registry.RegionSettings.Get(ctx, env.Tx, "one"); return Output{}, err`, ""},
		{"unknown", `,"shared":["tenants"]`, "return Output{}, nil", `shared table "tenants" is not declared`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			store := filepath.Join(root, "store")
			if err := os.Mkdir(filepath.Clean(store), 0o750); err != nil {
				test.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(store, "shared.json"), []byte(`{"shared":["region_settings"]}`), 0o600); err != nil {
				test.Fatal(err)
			}
			declaration := strings.TrimSuffix(strings.Replace(spec, "GET /payments/{id}", "POST /payments/{id}", 1), "}") + fixture.setting + "}"
			feature(test, root, "city", declaration, strings.Replace(contracts, "return Output{}, nil", fixture.statement, 1))
			err := run(test, root)
			if fixture.problem != "" {
				expect(test, err, fixture.problem)
			} else if err != nil {
				test.Fatal(err)
			}
		})
	}
}
