package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const flowDeclaration = `{
	"kind":"flow",
	"routes":{"submit":"POST /cities/{city}/price-pilots/{pilotId}/sample-size","status":"GET /cities/{city}/sample-size/{runId}"},
	"completion":{"mode":"poll"},"maxAge":"24h","retain":"720h","stateVersion":1,
	"dispatch":{"attempts":3,"timeout":"30s","workers":2},
	"tenant":{"from":"path","param":"city"},"permission":"write","audit":false
}`

const eventFlowDeclaration = `{
	"kind":"flow",
	"routes":{"submit":"POST /cities/{city}/price-pilots/{pilotId}/rebalance","status":"GET /cities/{city}/rebalances/{runId}"},
	"completion":{"mode":"event","topic":"zone-rebalance.completed"},"attempts":3,
	"maxAge":"24h","retain":"720h","stateVersion":1,
	"publish":{"zone-rebalance.requested":["zone-rebalance"]},
	"tenant":{"from":"path","param":"city"},"permission":"write","audit":false
}`

func eventFlowCatalog(test *testing.T, root string) {
	test.Helper()
	dir := filepath.Join(root, "outbox")
	if err := os.Mkdir(dir, 0o750); err != nil {
		test.Fatal(err)
	}
	const catalog = `{"zone-rebalance":{"type":"broker","handle":"rebalance","attempts":3,"workers":1,"timeout":"1s","failures":3,"cooldown":"5s"}}`
	if err := os.WriteFile(filepath.Join(dir, "sinks.json"), []byte(catalog), 0o600); err != nil {
		test.Fatal(err)
	}
}

func TestEventFlowDeclaration(test *testing.T) {
	for _, fixture := range []struct{ name, base, from, to, want string }{
		{"dispatch", eventFlowDeclaration, `"audit":false`, `"audit":false,"dispatch":{}`, "dispatch cannot be used with event completion"},
		{"calls", eventFlowDeclaration, `"audit":false`, `"audit":false,"calls":{}`, "calls cannot be used with event completion"},
		{"callback route", eventFlowDeclaration, `"routes":{`, `"routes":{"callback":"",`, "routes.callback requires callback completion"},
		{"callback auth", eventFlowDeclaration, `"audit":false`, `"audit":false,"callbackAuth":null`, "callbackAuth requires callback completion"},
		{"callback file", eventFlowDeclaration, `"audit":false`, `"audit":false,"callbackFile":null`, "callbackFile requires callback completion"},
		{"missing topic", eventFlowDeclaration, `,"topic":"zone-rebalance.completed"`, "", "requires completion.topic"},
		{"missing attempts", eventFlowDeclaration, `,"attempts":3`, "", "attempts must be at least 1"},
		{"fanout only", eventFlowDeclaration, `["zone-rebalance"]`, `["zone-rebalance","tariff-changes"]`, "publish event that names exactly one sink"},
		{"poll topic", flowDeclaration, `"mode":"poll"`, `"mode":"poll","topic":""`, "completion.topic requires event completion"},
		{"poll attempts", flowDeclaration, `"audit":false`, `"audit":false,"attempts":0`, "attempts requires event completion"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "rebalance", strings.Replace(fixture.base, fixture.from, fixture.to, 1), "")
			err := run(test, root)
			expect(test, err, fixture.want)
			if strings.Count(err.Error(), "\n  - ") != 1 || strings.Count(err.Error(), "feature.json:") != 1 {
				test.Errorf("generation errors = %v, want one diagnostic for %s", err, fixture.name)
			}
		})
	}
}

func TestEventFlowTopicCollision(test *testing.T) {
	for kind, other := range map[string]string{
		"consumer":   `{"kind":"consumer","topic":"zone-rebalance.completed"}`,
		"projection": `{"kind":"projection","topic":"zone-rebalance.completed","view":"rebalance-history"}`,
		"flow": strings.NewReplacer("/rebalances/", "/zone-prices/", "/rebalance\"", "/reprice\"",
			"zone-rebalance.requested", "zone-prices.requested").Replace(eventFlowDeclaration),
	} {
		test.Run(kind, func(test *testing.T) {
			root := test.TempDir()
			eventFlowCatalog(test, root)
			feature(test, root, "pilot-rebalance", eventFlowDeclaration, "")
			feature(test, root, "zone-rebalance", other, "")
			err := run(test, root)
			expect(test, err, "pilot-rebalance already consumes zone-rebalance.completed")
			if strings.Count(err.Error(), "feature.json:") != 1 {
				test.Errorf("generation errors = %v, want one topic conflict", err)
			}
		})
	}
}

func TestEventFlowWiring(test *testing.T) {
	root := test.TempDir()
	eventFlowCatalog(test, root)
	for _, name := range []string{"zz_tables.go", "zz_catalog.json", "zz_guards.json"} {
		copyFixture(test, filepath.Join(fixtureRoot, "store", "tables", name), filepath.Join(root, "store", "tables", name))
	}
	declaration := strings.NewReplacer(
		`"routes":{`, `"routes":{"apply":"POST /cities/{city}/rebalances/{runId}/apply","discard":"POST /cities/{city}/rebalances/{runId}/discard",`,
		`"audit":false`, `"audit":false,"review":{"maxAge":"1h"},"guard":{"row":"price-pilots","param":"pilotId","columns":["starts_at"]}`,
	).Replace(eventFlowDeclaration)
	feature(test, root, "rebalance", declaration, "")
	if err := run(test, root); err != nil {
		test.Fatalf("generate event flow with guard and review: %v", err)
	}
	dir := filepath.Join(root, "features", "rebalance")
	wiring := strings.Join(strings.Fields(string(readFixture(test, filepath.Join(dir, "zz_generated.go")))), " ")
	for _, want := range []string{`Topic: "zone-rebalance.completed"`, "Attempts: 3", "Event: factory.DecodeFlowEvent(Correlate, Complete)",
		`GuardRow: "price_pilots"`, "Apply: Apply"} {
		if !strings.Contains(wiring, want) {
			test.Errorf("wiring lacks %s: %s", want, wiring)
		}
	}
	stub := string(readFixture(test, filepath.Join(dir, "contracts.go")))
	for _, name := range []string{"Dispatch", "Poll", "Transient"} {
		if strings.Contains(wiring, name+":") || strings.Contains(stub, "func "+name+"(") {
			test.Errorf("event wiring or stub includes %s: %s\n%s", name, wiring, stub)
		}
		feature(test, root, "rebalance", declaration, stub+"\nfunc "+name+"() {}\n")
		expect(test, run(test, root), "unknown contract "+name)
	}
}

func TestFlowDeclarationValidation(test *testing.T) {
	for _, fixture := range []struct{ name, from, to, want string }{
		{"callback", `"poll"`, `"callback"`, `completion.mode "callback"`},
		{"event", `"poll"`, `"event"`, `completion.mode "event"`},
		{"guard", `"audit":false`, `"audit":false,"guard":{}`, "guard.row is required"},
		{"review without settings", `"audit":false`, `"audit":false,"review":{}`, "review.maxAge must be a positive duration"},
		{"read submit", `POST /cities`, `GET /cities`, `routes.submit must be a write route`},
		{"missing run ID", `/{runId}`, `/{id}`, `routes.status must be a GET route containing {runId}`},
		{"write status", `GET /cities`, `POST /cities`, `routes.status must be a GET route containing {runId}`},
		{"different status scope", `GET /cities/{city}`, `GET /cities`, `routes.status must use the same city path parameter`},
		{"unbound status parameter", `sample-size/{runId}`, `sample-size/{zone}/{runId}`, `parameter {zone} must also appear`},
		{"invalid max age", `"24h"`, `"tomorrow"`, `maxAge must be a positive duration`},
		{"invalid retention", `"720h"`, `"0s"`, `retain must be a positive duration`},
		{"invalid timeout", `"30s"`, `"-1s"`, `dispatch.timeout must be a positive duration`},
		{"equal timeout", `"30s"`, `"24h"`, `dispatch.timeout must be shorter than maxAge`},
		{"long timeout", `"30s"`, `"25h"`, `dispatch.timeout must be shorter than maxAge`},
		{"zero attempts", `"attempts":3`, `"attempts":0`, `dispatch.attempts must be at least 1`},
		{"zero workers", `"workers":2`, `"workers":0`, `dispatch.workers must be at least 1`},
		{"zero version", `"stateVersion":1`, `"stateVersion":0`, `stateVersion must be at least 1`},
		{"no tenant", `"from":"path","param":"city"`, `"from":"none"`, `tenant.from cannot be "none"`},
		{"read grant", `"permission":"write"`, `"permission":"read"`, `flow permission must be write`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			writeFeature(test, root, "sample-size", strings.Replace(flowDeclaration, fixture.from, fixture.to, 1), "")
			_, err := read(filepath.Join(root, "features", "sample-size", "feature.json"), nil)
			expect(test, err, fixture.want)
		})
	}
}

func TestFlowRouteCollisions(test *testing.T) {
	root := test.TempDir()
	writeFeature(test, root, "sample-size", flowDeclaration, "")
	flow, err := read(filepath.Join(root, "features", "sample-size", "feature.json"), nil)
	if err != nil {
		test.Fatal(err)
	}
	otherRoutes := &Feature{Kind: "flow", name: "other-sample-size", Routes: FlowRoutes{
		Submit: strings.Replace(flow.Routes.Submit, "{pilotId}", "{id}", 1),
		Status: strings.Replace(flow.Routes.Status, "{city}", "{otherCity}", 1),
	}}
	problems := checkRouteCollisions([]*Feature{flow, otherRoutes})
	if len(problems) != 2 || !strings.Contains(problems[0], otherRoutes.Routes.Submit) || !strings.Contains(problems[1], otherRoutes.Routes.Status) {
		test.Fatalf("collisions = %v, want conflicts for %s and %s", problems, otherRoutes.Routes.Submit, otherRoutes.Routes.Status)
	}
}

func TestFlowCallbackWithoutDispatch(test *testing.T) {
	const spec = `{
		"kind":"flow","routes":{"submit":"POST /cities/{city}/reviews","callback":"POST /reviews/complete",
			"apply":"POST /cities/{city}/reviews/{runId}/apply"},
		"completion":{"mode":"callback"},"callbackAuth":{"kind":"hmac","partner":"optimizer","maxSkew":"5m"},
		"review":{"maxAge":"1h"},"guard":{"row":"price-pilots","from":"contract","columns":["starts_at"]},
		"maxAge":"24h","retain":"720h","stateVersion":1,
		"tenant":{"from":"path","param":"city"},"permission":"write","audit":false
	}`
	root := test.TempDir()
	for _, name := range []string{"zz_tables.go", "zz_catalog.json", "zz_guards.json"} {
		copyFixture(test, filepath.Join(fixtureRoot, "store", "tables", name), filepath.Join(root, "store", "tables", name))
	}
	const name = "pilot-review"
	feature(test, root, name, spec, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	dir := filepath.Join(root, "features", name)
	stub := string(readFixture(test, filepath.Join(dir, "contracts.go")))
	const hook = "\nfunc OnTerminal(ctx context.Context, env factory.Env, run platform.FlowRunSummary, state State) error { return nil }\n"
	feature(test, root, name, spec, stub+hook)
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	wiring := strings.Join(strings.Fields(string(readFixture(test, filepath.Join(dir, "zz_generated.go")))), " ")
	for _, contract := range []string{"GuardKey", "CallbackRunID", "OnTerminal", "Apply"} {
		if !strings.Contains(wiring, contract+": "+contract) {
			test.Errorf("missing %s in %s", contract, wiring)
		}
	}
	for _, contract := range []string{"Dispatch", "Poll", "Transient", "Discard"} {
		if strings.Contains(wiring, contract+":") || strings.Contains(stub, "func "+contract+"(") {
			test.Errorf("unexpected %s in wiring or stub", contract)
		}
		feature(test, root, name, spec, stub+"\nfunc "+contract+"() {}\n")
		expect(test, run(test, root), "unknown contract "+contract)
	}
	for _, contract := range []string{"GuardKey", "CallbackRunID"} {
		feature(test, root, name, spec, strings.Replace(stub, "func "+contract, "func unused", 1))
		expect(test, run(test, root), contract+" is missing")
	}
	for _, contract := range []string{"GuardKey", "CallbackRunID", "OnTerminal"} {
		feature(test, root, name, spec, strings.Replace(stub+hook, "func "+contract+"(", "func "+contract+"(extra int, ", 1))
		expect(test, run(test, root), contract+" has the wrong signature")
	}
	for field, want := range map[string]string{
		`"dispatch":{}`:   "dispatch.attempts must be at least 1",
		`"dispatch":null`: "dispatch.timeout must be a positive duration",
		`"calls":{}`:      "calls requires dispatch",
	} {
		feature(test, root, name, strings.Replace(spec, `"audit":false`, field+`,"audit":false`, 1), stub)
		expect(test, run(test, root), want)
	}
}
