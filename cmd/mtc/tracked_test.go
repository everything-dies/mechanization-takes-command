package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestTrackedProcessVocabulary(test *testing.T) {
	valid := Feature{
		Kind: "http", Route: "POST /cities/{city}/tariff-rollbacks", Work: "process", Permission: "write",
		Idempotent: true,
		Tenant:     &TenantSource{From: "path", Param: "city"}, Capacity: &Capacity{Waiting: 10, Workers: 2},
		Tracked: &Tracked{Route: "GET /cities/{city}/tariff-rollbacks/{operation}", Attempts: 3, Timeout: "10m", Retain: "720h"},
		name:    "rollback-city-tariffs",
	}
	if problems := valid.check([]string{"kind", "route", "work", "permission", "tenant", "capacity", "tracked"}, nil); len(problems) != 0 {
		test.Fatalf("valid tracked declaration rejected: %v", problems)
	}
	_, contracts := valid.contracts()
	hasSame := false
	for _, contract := range contracts {
		hasSame = hasSame || contract.name == "Same" && contract.required
	}
	if !hasSame {
		test.Fatal("tracked idempotent declaration did not add Same")
	}
	for name, feature := range map[string]Feature{
		"tracked on non-process": {Kind: "http", Route: "POST /x", Work: "steps", Tracked: valid.Tracked, name: "tracked"},
		"non-202 success":        {Kind: "http", Route: "POST /x", Work: "process", Status: 200, Capacity: valid.Capacity, Tracked: valid.Tracked, name: "tracked"},
		"cross-city status":      {Kind: "http", Route: valid.Route, Work: "process", Permission: "write", Tenant: valid.Tenant, Capacity: valid.Capacity, Tracked: &Tracked{Route: "GET /cities/{other}/work/{operation}", Attempts: 3, Timeout: "1s", Retain: "1h"}, name: "tracked"},
		"bad timeout":            {Kind: "http", Route: "POST /x", Work: "process", Capacity: valid.Capacity, Tracked: &Tracked{Route: "GET /x/{operation}", Attempts: 1, Timeout: "0s", Retain: "1h"}, name: "tracked"},
	} {
		test.Run(name, func(test *testing.T) {
			fields := []string{"kind", "route", "work", "capacity", "tracked", "status", "tenant", "permission"}
			problems := feature.check(fields, nil)
			if len(problems) == 0 {
				test.Fatal("invalid declaration passed")
			}
		})
	}
	duplicate := Feature{Kind: "http", Route: "POST /other", Tracked: valid.Tracked, name: "other"}
	if problems := checkRouteCollisions([]*Feature{&valid, &duplicate}); len(problems) == 0 || !strings.Contains(problems[0], valid.Tracked.Route) {
		test.Fatalf("duplicate status route was not reported: %v", problems)
	}
}

func TestTrackedProcessRejectsRequestBindings(test *testing.T) {
	const submit = `{"route":"POST /cities/{city}/tariff-rollbacks/{revision}","work":"process","permission":"write","tenant":{"from":"path","param":"city"},"capacity":{"waiting":2,"workers":1}`
	const tracked = `,"tracked":{"route":"GET /cities/{city}/tariff-rollbacks/{operation}","attempts":3,"timeout":"1m","retain":"1h"}`
	const process = head + `
func Validate(input Input) error { return nil }
func Authorize(caller platform.Identity, input Input) error { return nil }
func Process(ctx context.Context, env factory.Env, input Input) error { return nil }
`
	for _, scenario := range []struct {
		name, field, tracking, want string
		rejected                    bool
	}{
		{"path", "Revision string `json:\"-\" path:\"revision\"`", tracked, "tracked processes cannot bind path or query fields", true},
		{"query", "Revision string `json:\"-\" query:\"revision\"`", tracked, "tracked processes cannot bind path or query fields", true},
		{"form", "Revision string `json:\"revision\" form:\"revision\"`", tracked, "tracked processes cannot use form or json:- fields", true},
		{"empty form", "Revision string `form:\"\"`", tracked, "tracked processes cannot use form or json:- fields", true},
		{"hidden", "Revision string `json:\"-\"`", tracked, "tracked processes cannot use form or json:- fields", true},
		{"quoted hidden", `Revision string "json:\"-\""`, tracked, "tracked processes cannot use form or json:- fields", true},
		{"body", "Revision string `json:\"revision\"`", tracked, "", false},
		{"untracked path", "Revision string `json:\"-\" path:\"revision\"`", "", "", false},
		{"untracked query", "Revision string `json:\"-\" query:\"revision\"`", "", "", false},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "rollback-city-tariffs", submit+scenario.tracking+"}", process+"type Input struct { "+scenario.field+" }\n")
			err := run(test, root)
			if scenario.rejected {
				expect(test, err, "Input.Revision: "+scenario.want)
			} else if err != nil {
				test.Fatal(err)
			}
		})
	}
}

func TestTrackedProcessContracts(test *testing.T) {
	const base = `{"route":"POST /work/{revision}","work":"process","capacity":{"waiting":2,"workers":1},"tracked":{"route":"GET /work/{operation}","attempts":2,"timeout":"1m","retain":"1h"},`
	const regional = `"tenant":{"from":"none"},"roles":["admin"],"fanout":"tenants"`
	const upload = `"request":{"format":"multipart","bucket":"results","maxBytes":1024}`
	const contracts = head + `
type Result []string
func Validate(input Input) error { return nil }
func Authorize(caller platform.Identity, input Input) error { return nil }
`
	const process = `func Process(ctx context.Context, env factory.Env, input Input) (Result,error) { return Result{},nil }
`
	const parse = `func Parse(file factory.File, input *Input) error { return nil }
`
	const prepared = `type Prepared struct{}
func Prepare(ctx context.Context, services app.Services, input Input) (Prepared, error) { return Prepared{}, nil }
func Process(ctx context.Context, env factory.Env, input Input, prepared Prepared) (Result,error) { return Result{},nil }
`
	for _, tc := range []struct {
		name, settings, field, work, problem string
		want                                 []string
	}{
		{"regional", regional + ",\"isolation\":\"serializable\"", "Revision string `path:\"revision\" json:\"revision\"`", prepared, "", []string{"factory.PrepareResult(services, Prepare, Process)", "FanoutTenants:", "factory.Text(request, \"revision\", \"\")", "platform.Serializable", "struct{}, Result]"}},
		{"upload", upload, "Revision int `form:\"revision\"`; Rows [][]string `json:\"-\"`", parse + process, "", []string{"factory.FormNumber(request, \"revision\")", "Bucket: \"results\"", "ProcessResult:", "struct{}, Result]"}},
		{"missing-bucket", strings.Replace(upload, `"bucket":"results",`, "", 1), "", parse + process, "tracked multipart requires request.bucket", nil},
		{"unknown-bucket", strings.Replace(upload, "results", "unknown", 1), "", parse + process, "must be declared with scope", nil},
		{"wrong-scope", regional + "," + upload, "", parse + process, "must be declared with scope", nil},
		{"bad-form", upload, "Revision bool `form:\"revision\"`", parse + process, "must be a string", nil},
		{"file-field", upload, "Revision string `form:\"file\"`", parse + process, "conflicts with the upload field", nil},
		{"city-fanout", `"fanout":"tenants"`, "", process, "regional tracked process", nil},
		{"missing-role", `"tenant":{"from":"none"},"fanout":"tenants"`, "", process, "requires a global role", nil},
		{"bad-result", regional, "", strings.Replace(process, "(Result,error)", "(string,error)", 1), "Process has the wrong signature", nil},
	} {
		test.Run(tc.name, func(test *testing.T) {
			root := test.TempDir()
			copyFixture(test, fixtureRoot+"/buckets.json", filepath.Join(root, "buckets.json"))
			feature(test, root, tc.name, base+tc.settings+"}", contracts+"type Input struct {"+tc.field+"}\n"+tc.work)
			err := run(test, root)
			if tc.problem != "" {
				expect(test, err, tc.problem)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			generated := string(readFixture(test, filepath.Join(root, "features", tc.name, "zz_generated.go")))
			for _, want := range tc.want {
				if !strings.Contains(generated, want) {
					test.Errorf("missing %q in %s", want, generated)
				}
			}
		})
	}
}
