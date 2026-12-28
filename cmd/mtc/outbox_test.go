package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOutboxDeclarations(test *testing.T) {
	const push = `"tariffs":{"type":"push","handle":"tariffChanges","attempts":3,"workers":1,"timeout":"250ms","failures":2,"cooldown":"12s"}`
	const broker = `"rebalance":{"type":"broker","handle":"rebalance","attempts":4,"workers":2,"timeout":"3s","failures":4,"cooldown":"75s"}`
	const catalog = "{" + push + "," + broker + "}"
	const valid = `"tariff.changed":["tariffs","rebalance"]`
	for _, entry := range []struct {
		name, catalog, publish, want string
		secondFeature                bool
	}{
		{name: "valid catalogue", catalog: catalog, publish: valid},
		{name: "unknown sink", catalog: catalog, publish: `"tariff.changed":["missing"]`, want: "unknown sink"},
		{name: "wrong http handle", catalog: `{"audit":{"type":"http","handle":"missing","attempts":8,"workers":2}}`, want: "must name an HTTP services folder"},
		{name: "wrong push handle", catalog: `{"tariffs":{"type":"push","handle":"https://parking.example","attempts":3,"workers":1}}`, want: "must name a deployment topic"},
		{name: "wrong broker handle", catalog: `{"rebalance":{"type":"broker","handle":"projects/parking/topics/rebalance","attempts":4,"workers":2}}`, want: "must name a deployment topic"},
		{name: "incompatible handles", catalog: strings.Replace(catalog, `"handle":"rebalance"`, `"handle":"tariffChanges"`, 1), want: "already has type"},
		{name: "unknown type", catalog: strings.Replace(catalog, `"push"`, `"queue"`, 1), want: "invalid sink type"},
		{name: "duplicate catalogue sink", catalog: "{" + push + "," + push + "}", want: `duplicate JSON key "tariffs"`},
		{name: "duplicate destination", catalog: catalog, publish: `"tariff.changed":["tariffs","tariffs"]`, want: "more than once"},
		{name: "duplicate JSON event", catalog: catalog, publish: valid + "," + valid, want: `duplicate JSON key "tariff.changed"`},
		{name: "duplicate feature event", catalog: catalog, publish: valid, secondFeature: true, want: `duplicate event "tariff.changed"`},
		{name: "negative attempts", catalog: strings.Replace(catalog, `"attempts":3`, `"attempts":-1`, 1), want: "attempts and workers must be positive"},
		{name: "zero workers", catalog: strings.Replace(catalog, `"workers":1`, `"workers":0`, 1), want: "attempts and workers must be positive"},
		{name: "invalid event", catalog: catalog, publish: `"Bad Event":["tariffs"]`, want: "invalid event name"},
		{name: "empty destinations", catalog: catalog, publish: `"tariff.changed":[]`, want: "must name at least one sink"},
	} {
		test.Run(entry.name, func(test *testing.T) {
			root := test.TempDir()
			dir := filepath.Join(root, "outbox")
			if err := os.Mkdir(dir, 0o750); err != nil {
				test.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "sinks.json"), []byte(entry.catalog), 0o600); err != nil {
				test.Fatal(err)
			}
			if entry.publish != "" {
				feature(test, root, "change-tariff", `{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"2m","publish":{`+entry.publish+`}}`, "")
			}
			if entry.secondFeature {
				feature(test, root, "clear-tariff", `{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"2m","publish":{`+entry.publish+`}}`, "")
			}
			err := run(test, root)
			if entry.want != "" {
				expect(test, err, entry.want)
				return
			}
			if err != nil {
				test.Fatal(err)
			}
			source, err := os.ReadFile(filepath.Clean(filepath.Join(root, "service", "zz_generated.go")))
			if err != nil {
				test.Fatal(err)
			}
			if !strings.Contains(string(source), `service.OutboxRoutes["tariff.changed"] = []string{"tariffs", "rebalance"}`) {
				test.Errorf("generated service lacks the tariff destinations:\n%s", source)
			}
			for _, want := range []string{
				`func OutboxPolicies() map[string]factory.SinkPolicy`,
				`"tariffs": {Type: "push", Handle: "tariffChanges", Timeout: 250000000, Failures: 2, Cooldown: 12000000000}`,
				`"rebalance": {Type: "broker", Handle: "rebalance", Timeout: 3000000000, Failures: 4, Cooldown: 75000000000}`,
			} {
				if !strings.Contains(strings.Join(strings.Fields(string(source)), " "), want) {
					test.Errorf("generated service policy lacks %s:\n%s", want, source)
				}
			}
		})
	}
}

func TestPublishInternalEventWiring(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "expire-price-pilots", `{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"2m","publish":{"price-pilot.changed":null}}`, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	source := readFixture(test, filepath.Join(root, "features", "expire-price-pilots", "zz_generated.go"))
	for _, want := range []string{
		`service.FeatureEvents["expire-price-pilots"] = []string{"price-pilot.changed"}`,
		`service.OutboxRoutes["price-pilot.changed"] = nil`,
	} {
		if !strings.Contains(string(source), want) {
			test.Errorf("feature mount lacks %s", want)
		}
	}
}

func TestOutboxSinkPolicyValidation(test *testing.T) {
	const entry = `"tariffs":{"type":"push","handle":"tariffChanges","attempts":3,"workers":1`
	const policy = `,"timeout":"5s","failures":3,"cooldown":"30s"`
	const http = `"audit":{"type":"http","handle":"parking-audit","attempts":3,"workers":1`
	for _, scenario := range []struct {
		name, sink, want string
	}{
		{"missing timeout", entry + strings.Replace(policy, `,"timeout":"5s"`, "", 1), "requires positive"},
		{"missing failures", entry + strings.Replace(policy, `,"failures":3`, "", 1), "requires positive"},
		{"missing cooldown", entry + strings.Replace(policy, `,"cooldown":"30s"`, "", 1), "requires positive"},
		{"invalid timeout", entry + strings.Replace(policy, `"5s"`, `"soon"`, 1), "requires positive"},
		{"nonpositive failures", entry + strings.Replace(policy, `:3`, `:0`, 1), "requires positive"},
		{"invalid cooldown", entry + strings.Replace(policy, `"30s"`, `"-1s"`, 1), "requires positive"},
		{"HTTP timeout", http + `,"timeout":""`, "cannot set timeout, failures or cooldown"},
		{"HTTP failures", http + `,"failures":0`, "cannot set timeout, failures or cooldown"},
		{"HTTP cooldown", http + `,"cooldown":null`, "cannot set timeout, failures or cooldown"},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			root := test.TempDir()
			serviceDir := filepath.Join(root, "services", "parking-audit")
			if err := os.MkdirAll(filepath.Clean(serviceDir), 0o750); err != nil {
				test.Fatal(err)
			}
			if err := os.WriteFile(filepath.Clean(filepath.Join(serviceDir, "service.json")), []byte(`{"protocol":"http"}`), 0o600); err != nil {
				test.Fatal(err)
			}
			outboxDir := filepath.Join(root, "outbox")
			if err := os.Mkdir(outboxDir, 0o750); err != nil {
				test.Fatal(err)
			}
			if err := os.WriteFile(filepath.Clean(filepath.Join(outboxDir, "sinks.json")), []byte("{"+scenario.sink+"}}"), 0o600); err != nil {
				test.Fatal(err)
			}
			_, err := readSinkCatalog(root)
			expect(test, err, scenario.want)
		})
	}
}
