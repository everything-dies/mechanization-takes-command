package main

import (
	"path/filepath"
	"strings"
	"testing"
)

const facilityConsumer = `package facility
import (
	"context"
	"time"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
)
type Event struct{}
func Handle(ctx context.Context, env factory.Env, event Event) error { return nil }
`

const identifyFacility = `func Identify(event Event) string { return "garage" }` + "\n"
const stampFacility = `func Stamp(event Event) (string, time.Time) { return "garage", time.Time{} }` + "\n"

func TestConsumerDeclarationRefusals(test *testing.T) {
	for _, fixture := range []struct {
		name, settings, contracts string
		problems                  []string
	}{
		{"missing stamp", `,"mode":"latest"`, identifyFacility, []string{"Stamp is missing", "unknown contract Identify"}},
		{"both in latest", `,"mode":"latest"`, identifyFacility + stampFacility, []string{"unknown contract Identify"}},
		{"wrong stamp", `,"mode":"latest"`, `func Stamp(event Event) (string, int64) { return "", 0 }`, []string{"Stamp has the wrong signature", "func Stamp(event Event) (string, time.Time)"}},
		{"missing identify", "", stampFacility, []string{"Identify is missing", "unknown contract Stamp"}},
		{"both in once", `,"mode":"once"`, identifyFacility + stampFacility, []string{"unknown contract Stamp"}},
		{"unrecognised mode", `,"mode":"newest"`, identifyFacility, []string{"mode must be once or latest"}},
		{"negative concurrency", `,"concurrency":-1`, identifyFacility, []string{"concurrency must be a nonnegative whole number"}},
		{"fractional concurrency", `,"concurrency":1.5`, identifyFacility, []string{"concurrency", "cannot unmarshal"}},
		{"null concurrency", `,"concurrency":null`, identifyFacility, []string{"concurrency must be a nonnegative whole number"}},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "facility-sync", `{"kind":"consumer","topic":"asset-registry.facilities"`+fixture.settings+"}", facilityConsumer+fixture.contracts)
			expect(test, run(test, root), fixture.problems...)
		})
	}
}

func TestConsumerAndProjectionDeliveryWiring(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "facility-sync", `{"kind":"consumer","topic":"asset-registry.facilities","mode":"latest","concurrency":1}`, "")
	feature(test, root, "facility-history", `{"kind":"projection","topic":"parking.facility-history","view":"facility_history","concurrency":2}`, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	for _, fixture := range []struct {
		name string
		want []string
	}{
		{"facility-sync", []string{"Stamp: Stamp", "Concurrency: 1"}},
		{"facility-history", []string{"Order: Order", "Concurrency: 2"}},
	} {
		raw := readFixture(test, filepath.Join(root, "features", fixture.name, "zz_generated.go"))
		words := strings.Join(strings.Fields(string(raw)), " ")
		for _, want := range fixture.want {
			if !strings.Contains(words, want) {
				test.Errorf("%s wiring is missing %q", fixture.name, want)
			}
		}
	}
}

func TestPrepareSelectsTransactionalSignature(test *testing.T) {
	const submit = `{"route":"POST /work","work":"process","capacity":{"waiting":2,"workers":1}`
	const tracked = submit + `,"tracked":{"route":"GET /work/{operation}","attempts":2,"timeout":"1m","retain":"1h"}}`
	const process = head + `
type Input struct{}
type Prepared struct{}
func Validate(input Input) error { return nil }
func Authorize(caller platform.Identity, input Input) error { return nil }
func Prepare(ctx context.Context, services app.Services, input Input) (Prepared, error) { return Prepared{}, nil }
func Process(ctx context.Context, env factory.Env, input Input, prepared Prepared) error { return nil }
`
	const latest = `{"kind":"consumer","topic":"events","mode":"latest"}`
	event := strings.Replace(facilityConsumer, "event Event)", "event Event, prepared Prepared)", 1) + stampFacility + `
type Prepared struct{}
func Prepare(ctx context.Context, services app.Services, event Event) (Prepared, error) { return Prepared{}, nil }
`
	for _, fixture := range []struct{ name, spec, contracts, want, problem string }{
		{"process", tracked, process, "factory.PrepareWork(services, Prepare, Process)", ""},
		{"latest", latest, event, "factory.PrepareWork(services, Prepare, Handle)", ""},
		{"untracked", submit + "}", process, "", "unknown contract Prepare"},
		{"missing-type", tracked, strings.Replace(process, "type Prepared struct{}", "", 1), "", "type Prepared is missing"},
		{"short-process", tracked, strings.Replace(process, ", prepared Prepared", "", 1), "", "Process has the wrong signature"},
		{"short-handle", latest, strings.Replace(event, ", prepared Prepared", "", 1), "", "Handle has the wrong signature"},
		{"bad-prepare", latest, strings.Replace(event, "services app.Services", "env factory.Env", 1), "", "Prepare has the wrong signature"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, fixture.name, fixture.spec, fixture.contracts)
			err := run(test, root)
			if fixture.problem != "" {
				expect(test, err, fixture.problem)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			raw := readFixture(test, filepath.Join(root, "features", fixture.name, "zz_generated.go"))
			if !strings.Contains(string(raw), fixture.want) {
				test.Errorf("missing %s in %s", fixture.want, raw)
			}
		})
	}
}
