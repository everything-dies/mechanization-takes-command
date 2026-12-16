package main

import (
	"path/filepath"
	"testing"
)

func TestClosedDeclarations(test *testing.T) {
	const transient = "func Transient(err error) bool { return false }\n"
	cases := []struct {
		name, declaration, contracts, file, problem string
	}{
		{"duplicate key", `{"route":"GET /x","calls":{"provider":{"attempts":1,"attempts":2}}}`, "", "feature.json", `duplicate JSON key "attempts"`},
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
