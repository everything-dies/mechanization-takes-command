package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBuildRejectsAnUnlistedFlag(test *testing.T) {
	root := test.TempDir()
	copyFixture(test, filepath.Join("..", "..", "flags", "flags.json"), filepath.Join(root, "flags", "flags.json"))
	contracts := strings.Replace(good, `"context"`, `"context"
		parkingflags "github.com/fernandocamargo/contracts-experiment/service-contracts/flags"`, 1)
	contracts = strings.Replace(contracts, "return Output{}, nil", "_ = env.Flags.On(parkingflags.EventSurcharge); return Output{}, nil", 1)
	feature(test, root, "show-tariff", `{"route":"GET /tariffs/{id}","resource":{"table":"tariffs","param":"id"}}`, contracts)
	expect(test, run(test, root), `flag "event-surcharge" must be listed`, "contracts.go:")
}

func TestBuildRejectsUnlistedFlagForImportSpellings(test *testing.T) {
	for _, spec := range []struct{ name, declaration string }{
		{"raw string", "parkingflags `github.com/fernandocamargo/contracts-experiment/service-contracts/flags`"},
		{"blank", "_ `github.com/fernandocamargo/contracts-experiment/service-contracts/flags`\n\t\tparkingflags \"github.com/fernandocamargo/contracts-experiment/service-contracts/flags\""},
		{"trailing blank", "parkingflags \"github.com/fernandocamargo/contracts-experiment/service-contracts/flags\"\n\t\t_ \"github.com/fernandocamargo/contracts-experiment/service-contracts/flags\""},
		{"dot", ". `github.com/fernandocamargo/contracts-experiment/service-contracts/flags`"},
		{"other name", "renamedflags `github.com/fernandocamargo/contracts-experiment/service-contracts/flags`"},
	} {
		test.Run(spec.name, func(test *testing.T) {
			root := test.TempDir()
			copyFixture(test, filepath.Join("..", "..", "flags", "flags.json"), filepath.Join(root, "flags", "flags.json"))
			contracts := strings.Replace(good, `"context"`, "\"context\"\n\t\t"+spec.declaration, 1)
			qualifier := "parkingflags.EventSurcharge"
			if spec.name == "dot" {
				qualifier = "EventSurcharge"
			}
			if spec.name == "other name" {
				qualifier = "renamedflags.EventSurcharge"
			}
			contracts = strings.Replace(contracts, "return Output{}, nil", "_ = env.Flags.On("+qualifier+"); return Output{}, nil", 1)
			feature(test, root, "show-tariff", `{"route":"GET /tariffs/{id}","resource":{"table":"tariffs","param":"id"}}`, contracts)
			expect(test, run(test, root), `flag "event-surcharge" must be listed`, "contracts.go:")
		})
	}
}

func TestRestrictSignatureAndStub(test *testing.T) {
	const declaration = `{"route":"GET /tariffs/{id}","resource":{"table":"tariffs","param":"id"},"restrict":true}`
	const signature = "func Restrict(flags factory.Flags, input Input) error"
	root := test.TempDir()
	feature(test, root, "show-tariff", declaration, good+"\nfunc Restrict(input Input) error { return nil }\n")
	expect(test, run(test, root), "Restrict has the wrong signature", signature)

	root = test.TempDir()
	feature(test, root, "show-tariff", declaration, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	stub := readFixture(test, filepath.Join(root, "features", "show-tariff", "contracts.go"))
	if !strings.Contains(string(stub), signature) {
		test.Fatalf("stub lacks %s", signature)
	}
}

func TestGenerateRowResourceWithScanAndReadOnly(test *testing.T) {
	root := test.TempDir()
	copyFixture(test, filepath.Join("..", "..", "store", "tables", "zz_tables.go"), filepath.Join(root, "store", "tables", "zz_tables.go"))
	feature(test, root, "claim-tariff", `{"route":"POST /tariffs/{id}/claim","resource":{"row":"tariffs","param":"id"},"work":"claim","readonly":true,"scan":3}`, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	folder := filepath.Join(root, "features", "claim-tariff")
	stub := readFixture(test, filepath.Join(folder, "contracts.go"))
	wiring := readFixture(test, filepath.Join(folder, "zz_generated.go"))
	for _, fragment := range []string{"factory.RowResource(tables.Tariffs", "ReadOnly:", "Scan:", "Claim:"} {
		if !strings.Contains(string(wiring), fragment) {
			test.Errorf("wiring lacks %q", fragment)
		}
	}
	if !strings.Contains(string(stub), "type Resource = tables.Tariff") {
		test.Fatal("stub lacks the generated model alias")
	}
	if err := os.WriteFile(filepath.Join(folder, "feature.json"), []byte(`{"route":"GET /tariffs/{id}","permission":"read","resource":{"row":"rate__bands","param":"id"}}`), 0o600); err != nil {
		test.Fatal(err)
	}
	expect(test, run(test, root), `resource.row "rate__bands" does not name a table`)
}
