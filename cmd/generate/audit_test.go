package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditDeclarationRequiredForWrites(test *testing.T) {
	for _, scenario := range []struct {
		name, spec, diagnostic string
	}{
		{"missing POST", `{"route":"POST /tariffs","permission":"write"}`, "writing feature requires an audit field"},
		{"missing saga", `{"kind":"saga","route":"POST /price-pilots","permission":"write","deadline":"1s","steps":[{"name":"plan"}]}`, "writing feature requires an audit field"},
		{"missing schedule", `{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"1s"}`, "writing feature requires an audit field"},
		{"missing consumer", `{"kind":"consumer","topic":"promotion.joined"}`, "writing feature requires an audit field"},
		{"missing projection", `{"kind":"projection","topic":"pilot.history","view":"pilot_history"}`, "writing feature requires an audit field"},
		{"false", `{"route":"POST /tariffs","permission":"write","audit":false}`, ""},
		{"null", `{"route":"POST /tariffs","permission":"write","audit":null}`, "audit.action is required"},
		{"true", `{"route":"POST /tariffs","permission":"write","audit":true}`, "audit:"},
		{"unknown property", `{"route":"POST /tariffs","permission":"write","audit":{"action":"tariff.changed","extra":true}}`, `unknown field "extra"`},
		{"GET", `{"route":"GET /tariffs","permission":"read"}`, ""},
		{"writing GET missing audit", `{"route":"GET /tariffs","permission":"write","readonly":false}`, "writing feature requires an audit field"},
		{"writing GET with audit", `{"route":"GET /tariffs","permission":"write","readonly":false,"audit":{"action":"tariff.changed"}}`, ""},
		{"readonly POST", `{"route":"POST /zone-of-position","permission":"read","readonly":true}`, ""},
		{"ask", `{"route":"POST /tariffs/estimate","permission":"read","work":"ask"}`, ""},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			root := test.TempDir()
			writeFeature(test, root, "parking", scenario.spec, "")
			err := run(test, root)
			if scenario.diagnostic == "" {
				if err != nil {
					test.Fatal(err)
				}
			} else {
				expect(test, err, scenario.diagnostic)
			}
		})
	}
}

func TestAuditContractAndRowWiring(test *testing.T) {
	root := test.TempDir()
	writeFeature(test, root, "create-tariff", `{"route":"POST /tariffs","permission":"write","audit":{"action":"tariff.created"}}`, `package createtariff
import (
	"context"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)
type Input struct{}
type Output struct{}
func Validate(input Input) error { return nil }
func Authorize(caller platform.Identity, input Input) error { return nil }
func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) { return Output{}, nil }
`)
	expect(test, run(test, root), "Audit is missing", "func Audit(input Input, output Output) factory.Change")

	root = test.TempDir()
	copyFixture(test, filepath.Join("..", "..", "store", "tables", "zz_tables.go"), filepath.Join(root, "store", "tables", "zz_tables.go"))
	writeFeature(test, root, "change-tariff", `{"route":"PUT /tariffs/{id}","permission":"write","work":"apply","resource":{"row":"tariffs","param":"id"},"audit":{"action":"tariff.changed","hide":["event_surcharge"]}}`, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	generated, err := os.ReadFile(filepath.Clean(filepath.Join(root, "features", "change-tariff", "zz_generated.go")))
	if err != nil {
		test.Fatal(err)
	}
	if !strings.Contains(string(generated), `factory.AuditSettings{Action: "tariff.changed", Hide: []string{"event_surcharge"}}`) {
		test.Fatalf("row audit configuration was not generated:\n%s", generated)
	}
}

func TestEnsureAuditWiring(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "ensure-pilot-layers", `{"kind":"schedule","trigger":"startup","scope":"region","task":"ensure","deadline":"2m","audit":{"action":"pilot-layer.ensured"}}`, `package ensurepilotlayers
import (
	"context"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
)
func Ensure(ctx context.Context, services factory.Services, tick factory.Tick) error { return nil }
`)
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	generated, err := os.ReadFile(filepath.Clean(filepath.Join(root, "features", "ensure-pilot-layers", "zz_generated.go")))
	if err != nil {
		test.Fatal(err)
	}
	if !strings.Contains(string(generated), `factory.AuditSettings{Action: "pilot-layer.ensured"`) {
		test.Fatalf("ensure audit configuration was not generated:\n%s", generated)
	}
}
