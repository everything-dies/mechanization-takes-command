package main

import (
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
