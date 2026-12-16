package main

import (
	"path/filepath"
	"testing"
)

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
