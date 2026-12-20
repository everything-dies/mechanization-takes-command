package main

import (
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
