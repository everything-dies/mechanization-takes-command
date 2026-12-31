package main

import (
	"bytes"
	"encoding/json"
	"go/format"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const fixtureRoot = "../../internal/testconsumer"
const fixtureModule = coreModule + "/internal/testconsumer"

// feature writes one feature folder: feature.json and, when given, contracts.go.
func feature(test *testing.T, root string, name string, spec string, contracts string) {
	test.Helper()
	var declaration map[string]any
	if json.Unmarshal([]byte(spec), &declaration) == nil && declaration["route"] != nil && declaration["tenant"] == nil && declaration["permission"] == nil && name != "default-token-missing-permission" && !strings.Contains(spec, `"attempts":1,"attempts":2`) {
		permission := "write"
		if route, ok := declaration["route"].(string); ok && strings.HasPrefix(route, "GET ") {
			permission = "read"
		}
		declaration["permission"] = permission
		encoded, err := json.Marshal(declaration)
		if err != nil {
			test.Fatal(err)
		}
		spec = string(encoded)
	}
	var settings Feature
	if fields, err := declarationFields([]byte(spec)); err == nil && json.Unmarshal([]byte(spec), &settings) == nil {
		if settings.Kind == "" {
			settings.Kind = "http"
		}
		if settings.writes() && !slices.Contains(fields, "audit") {
			spec = strings.TrimSuffix(strings.TrimSpace(spec), "}") + `,"audit":false}`
		}
	}
	writeFeature(test, root, name, spec, contracts)
}

func writeFeature(test *testing.T, root, name, spec, contracts string) {
	test.Helper()
	dir := filepath.Join(root, "features", name)
	if err := os.MkdirAll(filepath.Clean(dir), 0o750); err != nil {
		test.Fatal(err)
	}
	dirRoot, err := os.OpenRoot(dir)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = dirRoot.Close() }()
	if err := dirRoot.WriteFile("feature.json", []byte(spec), 0o600); err != nil {
		test.Fatal(err)
	}
	if contracts != "" {
		if err := dirRoot.WriteFile("contracts.go", []byte(contracts), 0o600); err != nil {
			test.Fatal(err)
		}
	}
}

func run(test *testing.T, root string) error {
	test.Helper()
	// The service needs a go.mod above it to name the features' packages.
	if err := os.WriteFile(filepath.Clean(filepath.Join(root, "go.mod")), []byte("module example.com/checkout\n"), 0o600); err != nil {
		test.Fatal(err)
	}
	store := filepath.Join(root, "store")
	if err := os.MkdirAll(filepath.Clean(store), 0o750); err != nil {
		test.Fatal(err)
	}
	storeRoot, err := os.OpenRoot(store)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = storeRoot.Close() }()
	if _, statError := storeRoot.Stat("shared.json"); os.IsNotExist(statError) {
		source, err := os.ReadFile(filepath.Clean(fixtureRoot + "/store/shared.json"))
		if err != nil {
			test.Fatal(err)
		}
		if err := storeRoot.WriteFile("shared.json", source, 0o600); err != nil {
			test.Fatal(err)
		}
	}
	return generate(filepath.Join(root, "features"), filepath.Join(root, "service"))
}

func expect(test *testing.T, err error, wants ...string) {
	test.Helper()
	if err == nil {
		test.Fatal("the build passed")
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			test.Errorf("the message lacks %q:\n%s", want, err)
		}
	}
}

func TestFlowCallbackDeclaration(test *testing.T) {
	const route = `"callback":"POST /cities/{city}/sample-size/{runId}/complete",`
	const auth = `"callbackAuth":{"kind":"hmac","partner":"optimizer","maxSkew":"5m"},`
	const name = "sample-size"
	spec := strings.NewReplacer(`"routes":{`, auth+`"routes":{`+route, `"poll"`, `"callback"`).Replace(flowDeclaration)
	for _, fixture := range []struct{ name, from, to, want string }{
		{"zero skew", "5m", "0s", "callbackAuth.maxSkew must be a positive duration"},
		{"negative skew", "5m", "-5m", "callbackAuth.maxSkew must be a positive duration"},
		{"missing skew", `,"maxSkew":"5m"`, "", "callbackAuth.maxSkew must be a positive duration"},
		{"missing route", route, "", "requires routes.callback as a POST route"},
		{"wrong method", route, strings.Replace(route, "POST", "PUT", 1), "requires routes.callback as a POST route"},
		{"repeated run ID", "{runId}/complete", "{runId}/{runId}", "containing {runId} once"},
		{"unused parameter", "{runId}/complete", "{runId}/{pilotId}", "routes.callback parameter {pilotId} has no use"},
		{"missing auth", auth, "", "callbackAuth is required"},
		{"wrong auth kind", `"hmac"`, `"bearer"`, "callbackAuth.kind must be hmac"},
		{"missing partner", `"partner":"optimizer",`, "", "callbackAuth.partner is required"},
		{"auth on poll", `"mode":"callback"`, `"mode":"poll"`, "callbackAuth requires callback completion"},
		{"route on poll", `"mode":"callback"`, `"mode":"poll"`, "routes.callback requires callback completion"},
		{"unknown callback file field", auth, auth + `"callbackFile":{"unexpected":true},`, `unknown field "unexpected"`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, name, strings.Replace(spec, fixture.from, fixture.to, 1), "")
			expect(test, run(test, root), fixture.want)
		})
	}
	root := test.TempDir()
	feature(test, root, name, spec, "")
	if err := run(test, root); err != nil {
		test.Fatalf("valid callback declaration returned %v, want successful generation", err)
	}
	dir := filepath.Join(root, "features", name)
	stub := string(readFixture(test, filepath.Join(dir, "contracts.go")))
	if !strings.Contains(stub, "type Callback struct{}") ||
		!strings.Contains(stub, "func Complete(ctx context.Context, env factory.Env, state State, callback Callback) (Result, error)") ||
		strings.Contains(stub, "func Poll(") {
		test.Fatalf("callback stub = %s, want Callback and the Complete contract", stub)
	}
	wiring := string(readFixture(test, filepath.Join(dir, "zz_generated.go")))
	for _, want := range []string{
		`CallbackRoute: "POST /cities/{city}/sample-size/{runId}/complete"`,
		`CallbackAuth: factory.FlowCallbackAuth{Partner: "optimizer", MaxSkew: 300 * time.Second}`,
		`Complete: factory.DecodeFlowCallback(Complete)`,
	} {
		if !strings.Contains(strings.Join(strings.Fields(wiring), " "), want) {
			test.Errorf("callback wiring = %s, want %s", wiring, want)
		}
	}
	feature(test, root, name, spec, strings.Replace(stub, "func Complete(", "func complete(", 1))
	expect(test, run(test, root), "Complete is missing")
}

func TestFlowCallbackFileDeclaration(test *testing.T) {
	const file = `"callbackFile":{"bucket":"results","maxBytes":1024,"types":["text/csv"]},`
	const auth = `"callbackAuth":{"kind":"hmac","partner":"optimizer","maxSkew":"5m"},`
	const route = `"callback":"POST /cities/{city}/sample-size/{runId}/complete",`
	const name = "sample-size"
	spec := strings.NewReplacer(`"routes":{`, file+auth+`"routes":{`+route, `"poll"`, `"callback"`).Replace(flowDeclaration)
	root := test.TempDir()
	copyFixture(test, fixtureRoot+"/buckets.json", filepath.Join(root, "buckets.json"))
	for _, fixture := range []struct{ name, from, to, want string }{
		{"poll", `"mode":"callback"`, `"mode":"poll"`, "callbackFile requires callback completion"},
		{"event", `"mode":"callback"`, `"mode":"event"`, "callbackFile requires callback completion"},
		{"zero limit", "1024", "0", "callbackFile.maxBytes must be positive"},
		{"negative limit", "1024", "-1", "callbackFile.maxBytes must be positive"},
		{"empty types", `["text/csv"]`, `[]`, "callbackFile.types must list at least one media type"},
		{"invalid type", "text/csv", "csv", `callbackFile.types contains invalid media type "csv"`},
		{"wildcard type", "text/csv", "text/*", `callbackFile.types contains invalid media type "text/*"`},
		{"empty bucket", `"results"`, `""`, "callbackFile.bucket is required"},
		{"unknown bucket", "results", "unknown", `callbackFile.bucket "unknown" is not declared in buckets.json`},
		{"null declaration", file, `"callbackFile":null,`, "callbackFile must be an object"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			feature(test, root, name, strings.Replace(spec, fixture.from, fixture.to, 1), "")
			expect(test, run(test, root), fixture.want)
		})
	}
	test.Run("http", func(test *testing.T) {
		other := test.TempDir()
		feature(test, other, "show-payment", `{"route":"GET /payments/{id}",`+file+`"permission":"read"}`, "")
		expect(test, run(test, other), `field "callbackFile" does not apply to kind "http"`)
	})
	feature(test, root, name, spec, "")
	if err := run(test, root); err != nil {
		test.Fatalf("valid callbackFile declaration returned %v", err)
	}
	dir := filepath.Join(root, "features", name)
	stub := string(readFixture(test, filepath.Join(dir, "contracts.go")))
	if !strings.Contains(stub, "type Callback = factory.StoredFile") {
		test.Fatalf("file callback stub = %s, want a StoredFile alias", stub)
	}
	wiring := string(readFixture(test, filepath.Join(dir, "zz_generated.go")))
	if !strings.Contains(wiring, `&factory.FlowCallbackFile{Bucket: "results", MaxBytes: 1024, Types: []string{"text/csv"}}`) ||
		!strings.Contains(strings.Join(strings.Fields(wiring), " "), "CompleteFile: Complete") {
		test.Fatalf("file callback wiring = %s, want the bucket, limits and CompleteFile", wiring)
	}
	for _, other := range []string{"type Callback factory.StoredFile", "type Callback = factory.File"} {
		feature(test, root, name, spec, strings.Replace(stub, "type Callback = factory.StoredFile", other, 1))
		expect(test, run(test, root), "callbackFile requires type Callback = factory.StoredFile")
	}
}

func TestFlowCallbackRouteCollision(test *testing.T) {
	first := &Feature{Kind: "flow", name: "sample-size", Routes: FlowRoutes{Callback: "POST /sample-size/{runId}/complete"}}
	second := &Feature{Kind: "http", name: "parking-route", Route: "POST /sample-size/{id}/complete"}
	if problems := checkRouteCollisions([]*Feature{first, second}); !slices.Equal(problems, []string{"sample-size already answers " + second.Route}) {
		test.Errorf("callback collisions = %v, want a collision for %s", problems, second.Route)
	}
}

func TestFlowGuardDeclaration(test *testing.T) {
	const declaration = `"guard":{"row":"price-pilots","param":"pilotId","columns":["starts_at","ends_at"]}`
	const registered = `{"price_pilots":["starts_at","ends_at"]}`
	for _, kind := range []string{"http", "saga", "consumer", "projection", "schedule"} {
		test.Run(kind, func(test *testing.T) {
			root := test.TempDir()
			writeFeature(test, root, "sample-size", `{"kind":"`+kind+`",`+declaration+`}`, "")
			expect(test, run(test, root), `field "guard" does not apply to kind "`+kind+`"`)
		})
	}
	for _, fixture := range []struct{ name, from, to, guards, want string }{
		{"empty row", "price-pilots", "", registered, "guard.row is required"},
		{"unknown table", "price-pilots", "pilot-reviews", registered, `guard.row "pilot_reviews" does not name a table`},
		{"document table", "price-pilots", "documents", registered, `guard.row "documents" does not name a table`},
		{"shared table", "price-pilots", "service-settings", registered, `guard.row "service_settings" must be a city table`},
		{"both guard sources", `"param":"pilotId"`, `"param":"pilotId","from":"contract"`, registered, "guard.param and guard.from are mutually exclusive"},
		{"unknown guard source", `"param":"pilotId"`, `"from":"body"`, registered, `guard.from must be "contract"`},
		{"missing path parameter", `"param":"pilotId"`, `"param":"runId"`, registered, `guard.param "runId" must appear in routes.submit`},
		{"empty columns", `["starts_at","ends_at"]`, "[]", registered, "guard.columns must list at least one column"},
		{"duplicate column", "ends_at", "starts_at", registered, `guard.columns lists "starts_at" twice`},
		{"unknown column", "ends_at", "target_occupancy", registered, `guard.columns names unknown column "target_occupancy" on "price_pilots"`},
		{"unguarded table", "", "", "{}", `SELECT public.guard_columns('public.price_pilots', ARRAY['starts_at', 'ends_at']);`},
		{"partially guarded", `["starts_at","ends_at"]`, `["ends_at"]`, `{"price_pilots":["starts_at"]}`, `ends_at of "price_pilots" missing from the guard catalogue. Register the columns in a migration with SELECT public.guard_columns('public.price_pilots', ARRAY['starts_at', 'ends_at']);`},
		{"registered guard", "", "", registered, ""},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			for _, name := range []string{"zz_tables.go", "zz_catalog.json"} {
				copyFixture(test, filepath.Join(fixtureRoot, "store", "tables", name), filepath.Join(root, "store", "tables", name))
			}
			if err := os.WriteFile(filepath.Join(root, "store", "tables", "zz_guards.json"), []byte(fixture.guards), 0o600); err != nil {
				test.Fatal(err)
			}
			spec := strings.Replace(flowDeclaration, `"audit":false`, `"audit":false,`+strings.Replace(declaration, fixture.from, fixture.to, 1), 1)
			writeFeature(test, root, "sample-size", spec, "")
			err := run(test, root)
			if fixture.want != "" {
				expect(test, err, fixture.want)
			} else if err != nil {
				test.Fatalf("registered guard returned %v, want successful generation", err)
			} else if code := string(readFixture(test, filepath.Join(root, "features", "sample-size", "zz_generated.go"))); !strings.Contains(strings.Join(strings.Fields(code), " "), `GuardRow: "price_pilots", GuardParam: "pilotId",`) {
				test.Errorf("generated flow = %s, want the guard of the pilot", code)
			}
		})
	}
}

func TestFlowReviewDeclaration(test *testing.T) {
	const review = `"review":{"maxAge":"72h"},`
	const apply = `"apply":"POST /cities/{city}/sample-size/{runId}/apply",`
	const discard = `"discard":"POST /cities/{city}/sample-size/{runId}/discard",`
	withReview := strings.Replace(flowDeclaration, `"routes":{`, review+`"routes":{`+apply+discard, 1)
	for _, fixture := range []struct{ name, declaration, want string }{
		{"missing age", strings.Replace(withReview, `{"maxAge":"72h"}`, "{}", 1), "review.maxAge must be a positive duration"},
		{"zero age", strings.Replace(withReview, "72h", "0s", 1), "review.maxAge must be a positive duration"},
		{"negative age", strings.Replace(withReview, "72h", "-1s", 1), "review.maxAge must be a positive duration"},
		{"boolean review", strings.Replace(withReview, `{"maxAge":"72h"}`, "true", 1), "cannot unmarshal bool"},
		{"null review", strings.Replace(withReview, `{"maxAge":"72h"}`, "null", 1), "review must be an object"},
		{"missing apply route", strings.Replace(withReview, apply, "", 1), "routes.apply must be a POST route containing {runId}"},
		{"empty discard route", strings.Replace(withReview, discard, `"discard":"",`, 1), "routes.discard must be a POST route containing {runId}"},
		{"missing run ID", strings.Replace(withReview, "{runId}/apply", "{id}/apply", 1), "routes.apply must be a POST route containing {runId}"},
		{"wrong method", strings.Replace(withReview, discard, strings.Replace(discard, "POST", "PUT", 1), 1), "routes.discard must be a POST route containing {runId}"},
		{"missing city", strings.Replace(withReview, discard, strings.Replace(discard, "{city}/", "", 1), 1), "routes.discard must use the same city path parameter"},
		{"apply without review", strings.Replace(flowDeclaration, `"routes":{`, `"routes":{`+apply, 1), "routes.apply requires review"},
		{"discard without review", strings.Replace(flowDeclaration, `"routes":{`, `"routes":{`+discard, 1), "routes.discard requires review"},
		{"empty apply without review", strings.Replace(flowDeclaration, `"routes":{`, `"routes":{"apply":"",`, 1), "routes.apply requires review"},
		{"null discard without review", strings.Replace(flowDeclaration, `"routes":{`, `"routes":{"discard":null,`, 1), "routes.discard requires review"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			writeFeature(test, root, "sample-size", fixture.declaration, "")
			expect(test, run(test, root), fixture.want)
		})
	}

	root := test.TempDir()
	const name = "sample-size"
	writeFeature(test, root, name, withReview, "")
	if err := run(test, root); err != nil {
		test.Fatalf("review with Apply and no Discard returned %v, want successful generation", err)
	}
	stub := string(readFixture(test, filepath.Join(root, "features", name, "contracts.go")))
	withoutApply := strings.Replace(stub, "func Apply(", "func apply(", 1)
	withDiscard := "\nfunc Discard(ctx context.Context, env factory.Env, state State, result Result) error { return nil }\n"
	for _, fixture := range []struct{ name, declaration, contracts, want string }{
		{"missing Apply", withReview, withoutApply, "Apply is missing"},
		{"Apply without review", flowDeclaration, stub, "unknown contract Apply"},
		{"Discard without review", flowDeclaration, withoutApply + withDiscard, "unknown contract Discard"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			writeFeature(test, root, name, fixture.declaration, fixture.contracts)
			expect(test, run(test, root), fixture.want)
		})
	}
	for _, decision := range []string{"apply", "discard"} {
		root := test.TempDir()
		writeFeature(test, root, name, withReview, "")
		writeFeature(test, root, "parking-route", `{"route":"POST /cities/{id}/sample-size/{run}/`+decision+`","permission":"write","audit":false}`, "")
		expect(test, run(test, root), "already answers")
	}
	complete := test.TempDir()
	withControls := strings.Replace(withReview, `"maxAge":"72h"`, `"maxAge":"72h","distinctApprover":true,"denyAgents":true`, 1)
	withControls = strings.Replace(withControls, `"review":`, `"denyDelegated":true,"review":`, 1)
	writeFeature(test, complete, name, withControls, stub+withDiscard)
	if err := run(test, complete); err != nil {
		test.Fatalf("review with Discard returned %v, want successful generation", err)
	}
	code := string(readFixture(test, filepath.Join(complete, "features", name, "zz_generated.go")))
	for _, flag := range []string{"ReviewDistinctApprover: true", "ReviewDenyAgents: true", "DenyDelegated: true"} {
		if !strings.Contains(strings.Join(strings.Fields(code), " "), flag) {
			test.Errorf("generated flow missing %s", flag)
		}
	}
	if wiring := strings.Join(strings.Fields(code), " "); !strings.Contains(wiring, "Apply: Apply, Discard: Discard,") {
		test.Errorf("generated flow = %s, want Apply and Discard", code)
	}
}

const head = "package pay\n\nimport (\n\t\"context\"\n\n\t\"github.com/everything-dies/mechanization-takes-command/factory\"\n\t\"github.com/everything-dies/mechanization-takes-command/platform\"\n)\n\n"

const good = head + `type Input struct {
	ID string ` + "`json:\"-\" path:\"id\"`" + `
}
type Output struct{}
type Resource struct{}

func Validate(input Input) error { return nil }
func Authorize(caller platform.Identity, resource Resource, input Input) error { return nil }
func Steps(ctx context.Context, env factory.Env, resource Resource, input Input) (Output, error) { return Output{}, nil }
`

const spec = `{"route": "GET /payments/{id}", "resource": {"table": "payments", "param": "id"}}`

func TestAGoodFeatureIsWired(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "show-payment", spec, good)
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	wired, wiringError := os.ReadFile(filepath.Clean(filepath.Join(root, "features", "show-payment", "zz_generated.go")))
	if wiringError != nil {
		test.Fatal(wiringError)
	}
	for _, want := range []string{"DO NOT EDIT", `Resource:   &factory.Source{Table: "payments", Param: "id"}`, `input.ID = factory.Text(request, "id", "")`, "Steps:     Steps"} {
		if !strings.Contains(string(wired), want) {
			test.Errorf("the wiring lacks %q:\n%s", want, wired)
		}
	}
	service, serviceError := os.ReadFile(filepath.Clean(filepath.Join(root, "service", "zz_generated.go")))
	if serviceError != nil {
		test.Fatal(serviceError)
	}
	if !strings.Contains(string(service), `pay "example.com/checkout/features/show-payment"`) || !strings.Contains(string(service), "pay.Mount") {
		test.Errorf("the service:\n%s", service)
	}
}

func TestScheduleVocabularyAndSignatureError(test *testing.T) {
	valid := `{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"2m"}`
	correct := `package seedtarifftemplates
import (
"context"
"github.com/everything-dies/mechanization-takes-command/factory"
)
func Run(ctx context.Context, env factory.Env, tick factory.Tick) error { return nil }
`
	root := test.TempDir()
	feature(test, root, "seed-tariff-templates", valid, correct)
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	wrong := strings.Replace(correct, "tick factory.Tick", "tick factory.Env", 1)
	root = test.TempDir()
	feature(test, root, "seed-tariff-templates", valid, wrong)
	expect(test, run(test, root), "Run has the wrong signature.", "Declare it as: func Run(ctx context.Context, env factory.Env, tick factory.Tick) error")
}

func TestScheduleStubsIncludeRunAndEnsure(test *testing.T) {
	for _, fixture := range []struct{ name, spec, signature string }{
		{"seed-tariff-templates", `{"kind":"schedule","trigger":"startup","scope":"tenant","task":"run","deadline":"2m"}`, "func Run(ctx context.Context, env factory.Env, tick factory.Tick) error"},
		{"ensure-pilot-layers", `{"kind":"schedule","trigger":"startup","scope":"region","task":"ensure","deadline":"2m"}`, "func Ensure(ctx context.Context, services app.Services, tick factory.Tick) error"},
	} {
		root := test.TempDir()
		feature(test, root, fixture.name, fixture.spec, "")
		if err := run(test, root); err != nil {
			test.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Clean(filepath.Join(root, "features", fixture.name, "contracts.go")))
		if err != nil {
			test.Fatal(err)
		}
		if !strings.Contains(string(raw), fixture.signature) || !strings.Contains(string(raw), `return errors.New("not decided yet")`) {
			test.Errorf("stub for %s lacks its signature or decision body:\n%s", fixture.name, raw)
		}
	}
}

func TestSweepContracts(test *testing.T) {
	valid := Feature{Kind: "schedule", Trigger: "cron", Cron: "expire-price-pilots", Scope: "tenant", Task: "sweep", Deadline: "45s",
		Lock: &ScheduleLock{Min: "1s", Max: "55s"}, Source: &SweepSource{Row: "price-pilots"}, PageSize: 100, name: "expire-price-pilots"}
	_, contracts := valid.contracts()
	if len(contracts) != 2 || contracts[0].signature() != "func Select(tick factory.Tick) store.Filter[Item]" ||
		contracts[1].signature() != "func Reconcile(ctx context.Context, env factory.Env, item Item, tick factory.Tick) error" {
		test.Fatalf("sweep contracts = %#v", contracts)
	}
	if problems := valid.check(nil, nil); len(problems) != 0 {
		test.Fatalf("valid sweep: %v", problems)
	}
	invalid := valid
	invalid.PageSize = 0
	if problems := invalid.check(nil, nil); !slices.Contains(problems, "a sweep needs a recurring trigger, source table and positive pageSize") {
		test.Fatalf("page size validation = %v", problems)
	}
	invalid = valid
	invalid.Trigger = "startup"
	if problems := invalid.check(nil, nil); !slices.Contains(problems, "a sweep needs a recurring trigger, source table and positive pageSize") {
		test.Fatalf("startup sweep validation = %v", problems)
	}

	root := test.TempDir()
	path := filepath.Join(root, "store", "tables")
	if err := os.MkdirAll(path, 0o750); err != nil {
		test.Fatal(err)
	}
	generatedTables, readError := os.ReadFile(filepath.Clean(fixtureRoot + "/store/tables/zz_tables.go"))
	if readError != nil {
		test.Fatal(readError)
	}
	tablesRoot, openError := os.OpenRoot(path)
	if openError != nil {
		test.Fatal(openError)
	}
	defer func() { _ = tablesRoot.Close() }()
	if err := tablesRoot.WriteFile("zz_tables.go", generatedTables, 0o600); err != nil {
		test.Fatal(err)
	}
	const declaration = `{"kind":"schedule","trigger":"interval","interval":"review-tariffs","scope":"tenant","task":"sweep","source":{"row":"tariffs"},"pageSize":100,"age":"24h","lock":{"min":"1s","max":"55s"},"deadline":"45s"}`
	feature(test, root, "review-tariffs", declaration, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	folder := filepath.Join(root, "features", "review-tariffs")
	featureRoot, err := os.OpenRoot(folder)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = featureRoot.Close() }()
	stub, err := featureRoot.ReadFile("contracts.go")
	if err != nil || !strings.Contains(string(stub), "type Item = tables.Tariff") {
		test.Fatalf("sweep stub = %s, %v", stub, err)
	}
	wired, err := featureRoot.ReadFile("zz_generated.go")
	if err != nil || !strings.Contains(string(wired), "factory.RegisterSweep") || !strings.Contains(string(wired), "tables.Tariffs, 100,") {
		test.Fatalf("sweep wiring = %s, %v", wired, err)
	}
	manifest, err := slotsManifest([]string{folder})
	if err != nil || len(manifest) != 1 || len(manifest[0].Types) != 1 || manifest[0].Types[0].Name != "Item" || len(manifest[0].Slots) != 2 {
		test.Fatalf("sweep slots = %+v, %v", manifest, err)
	}
	feature(test, root, "review-tariffs", declaration, strings.ReplaceAll(string(stub), "store.Filter[Item]", "store.Filter[tables.Facility]"))
	expect(test, run(test, root), "Select has the wrong signature.")
	feature(test, root, "review-tariffs", declaration, strings.Replace(string(stub), "type Item = tables.Tariff", "type Item tables.Tariff", 1))
	expect(test, run(test, root), "Declare the sweep row as: type Item = tables.Tariff")
	for _, invalid := range []struct{ field, value, message string }{
		{`"pageSize":100`, `"pageSize":1001`, "pageSize must not exceed"},
		{`"scope":"tenant"`, `"scope":"region"`, "a sweep requires tenant scope"},
		{`"age":"24h"`, `"age":"0s"`, "age must be a positive duration"},
		{`"row":"tariffs"`, `"row":"schedule_state"`, `source.row "schedule_state" does not name a table in store/tables`},
		{`"task":"sweep"`, `"task":"run"`, "source, pageSize and age only apply to task sweep"},
	} {
		feature(test, root, "review-tariffs", strings.Replace(declaration, invalid.field, invalid.value, 1), string(stub))
		expect(test, run(test, root), invalid.message)
	}
}

func TestPollRequiresGenerationColumn(test *testing.T) {
	root := test.TempDir()
	path := filepath.Join(root, "store", "tables")
	if err := os.MkdirAll(path, 0o750); err != nil {
		test.Fatal(err)
	}
	tablesRoot, err := os.OpenRoot(path)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = tablesRoot.Close() }()
	for _, file := range []string{"zz_tables.go", "zz_catalog.json"} {
		data := readFixture(test, filepath.Join(fixtureRoot+"/store/tables", file))
		if writeErr := tablesRoot.WriteFile(file, data, 0o600); writeErr != nil {
			test.Fatal(writeErr)
		}
	}
	const declaration = `{"kind":"schedule","trigger":"cron","cron":"check-driver-groups","scope":"tenant","task":"poll","source":{"row":"driver-groups"},"pageSize":100,"lock":{"min":"5s","max":"4m"},"deadline":"3m"}`
	feature(test, root, "check-driver-groups", strings.Replace(declaration, `"row":"driver-groups"`, `"row":"tariffs"`, 1), "")
	expect(test, run(test, root), `source.row "tariffs" requires a generation column for poll`)
	feature(test, root, "check-driver-groups", declaration, "")
	if buildErr := run(test, root); buildErr != nil {
		test.Fatal(buildErr)
	}
}

func TestRefreshPageLimitValidation(test *testing.T) {
	feature := Feature{Kind: "schedule", Trigger: "cron", Cron: "refresh-driver-groups", Scope: "tenant", Task: "refresh", Deadline: "3m",
		Lock: &ScheduleLock{Min: "5s", Max: "4m"}, Source: &SweepSource{Row: "driver-groups"}, PageSize: 1001}
	if problems := feature.check(nil, nil); !slices.Contains(problems, "pageSize must not exceed 1000") {
		test.Fatalf("refresh page size validation = %v", problems)
	}
}

func TestRefreshRejectsSourceDeclaration(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "refresh-driver-groups", `{"kind":"schedule","trigger":"cron","cron":"refresh-driver-groups","scope":"tenant","task":"refresh","source":{"row":"driver-groups"},"pageSize":100,"lock":{"min":"5s","max":"4m"},"deadline":"3m"}`, "")
	expect(test, run(test, root), "source only applies to task sweep or poll")
}

func TestAMissingContractNamesItsDecisionAndItsSignature(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "show-payment", spec, strings.Replace(good, "func Validate(input Input) error { return nil }\n", "", 1))
	expect(test, run(test, root), "Validate is missing", "the first wrong argument", "Declare it as: func Validate(input Input) error")
}

func TestAWrongSignatureNamesTheRightOne(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "show-payment", spec, strings.Replace(good,
		"func Authorize(caller platform.Identity, resource Resource, input Input) error", "func Authorize(caller platform.Identity, input Input) error", 1))
	expect(test, run(test, root), "Authorize has the wrong signature", "func Authorize(caller platform.Identity, resource Resource, input Input) error")
}

func TestAMissingTypeAndABadParameterAreNamed(test *testing.T) {
	root := test.TempDir()
	contracts := strings.Replace(good, "type Resource struct{}\n", "", 1)
	contracts = strings.Replace(contracts, `path:\"id\"`, `path:\"payment\"`, 1)
	contracts = strings.Replace(contracts, "`json:\"-\" path:\"id\"`", "`json:\"-\" path:\"payment\"`", 1)
	feature(test, root, "show-payment", spec, contracts)
	expect(test, run(test, root), "type Resource is missing", `Input.ID: "payment" is not a parameter of the route`)
}

func TestEveryMistakeInFeatureJSONIsListedAtOnce(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "bad-one", `{"route": "FETCH /x", "work": "apply", "calls": {"bank": {"base": "soon"}}, "topic": "t"}`, "")
	expect(test, run(test, root), "route must be a method and a path", `work "apply" changes a resource`, `calls names "bank"`, `"soon" is not a duration`, "topic, view and attempts are for consumers")
	root = test.TempDir()
	feature(test, root, "bad-two", `{"route": "GET /x", "colour": "red"}`, "")
	expect(test, run(test, root), `unknown field "colour"`)
	root = test.TempDir()
	feature(test, root, "bad-saga", `{"kind": "saga", "route": "POST /o", "steps": [{"name": "pay", "after": ["ship"]}]}`, "")
	expect(test, run(test, root), "a saga needs a deadline", `step "pay" comes after "ship", which is not a step`)
}

func TestTwoFeaturesCannotShareARouteOrATopic(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "one", spec, good)
	feature(test, root, "two", spec, strings.Replace(good, "package pay", "package two", 1))
	expect(test, run(test, root), "one already answers GET /payments/{id}")
	root = test.TempDir()
	feature(test, root, "one", `{"kind": "consumer", "topic": "t"}`, "")
	feature(test, root, "two", `{"kind": "consumer", "topic": "t"}`, "")
	expect(test, run(test, root), "one already consumes t")
}

func TestANewFeatureGetsAStubOfEveryContract(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "place-order", `{"kind": "saga", "route": "POST /orders", "deadline": "5s", "steps": [{"name": "authorize", "undo": true}]}`, "")
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	stub, readError := os.ReadFile(filepath.Clean(filepath.Join(root, "features", "place-order", "contracts.go")))
	if readError != nil {
		test.Fatal(readError)
	}
	for _, want := range []string{"package placeorder", "type State struct{}", "func Authorize(caller platform.Identity, input Input) error",
		"func StepAuthorize(ctx context.Context, services app.Services, key string, state *State) error",
		"func UndoAuthorize(ctx context.Context, services app.Services, key string, state State) error", "func Finish("} {
		if !strings.Contains(string(stub), want) {
			test.Errorf("the stub lacks %q", want)
		}
	}
	if strings.Contains(string(stub), "func Transient") {
		test.Error("the stub holds an optional contract")
	}
	manifest, err := slotsManifest([]string{filepath.Join(root, "features")})
	if err != nil {
		test.Fatal(err)
	}
	for _, slot := range manifest[0].Slots {
		if slot.Optional {
			continue
		}
		function, err := format.Source([]byte("package x\n" + slot.Signature + " {\n" + slot.Stub + "\n}\n"))
		if err != nil {
			test.Fatal(err)
		}
		if !bytes.Contains(stub, bytes.TrimPrefix(function, []byte("package x\n\n"))) {
			test.Errorf("generated %s differs from its manifest body", slot.Name)
		}
	}
}

func TestATypeNamedLikeAContractIsNamed(test *testing.T) {
	root := test.TempDir()
	feature(test, root, "show-payment", spec, good+"\ntype Steps struct{}\n")
	expect(test, run(test, root), "type Steps has the name of the contract Steps")
}

func TestFeatureFilesUseTheRuntimeClock(test *testing.T) {
	for _, scenario := range []struct{ name, code, function string }{
		{"ordinary", "import \"time\"; func helper() { _ = time.Now() }", "Now"},
		{"aliased", "import wall \"time\"; func helper() { wall.Sleep(0) }", "Sleep"},
		{"dot import", "import . \"time\"; func helper() { _ = Now() }", "Now"},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "show-tariff", spec, good)
			filename := filepath.Join(root, "features", "show-tariff", "clock.go")
			if err := os.WriteFile(filepath.Clean(filename), []byte("package pay; "+scenario.code), 0o600); err != nil {
				test.Fatal(err)
			}
			expect(test, run(test, root), "clock.go", "runtime clock", "time."+scenario.function)
		})
	}
}

func TestLibraryFilesUseTheRuntimeClock(test *testing.T) {
	for _, directory := range []string{"lib/allocation", "services/parking"} {
		test.Run(directory, func(test *testing.T) {
			root := test.TempDir()
			feature(test, root, "show-tariff", spec, good)
			filename := filepath.Join(root, directory, "clock.go")
			if err := os.MkdirAll(filepath.Dir(filename), 0o750); err != nil {
				test.Fatal(err)
			}
			if err := os.WriteFile(filepath.Clean(filename), []byte("package helper; import \"time\"; func Assign() { _ = time.Now() }"), 0o600); err != nil {
				test.Fatal(err)
			}
			expect(test, run(test, root), filepath.Base(directory), "clock.go", "runtime clock", "time.Now")
		})
	}
}

func TestReservedDocumentsCannotBeDeclaredAsResourcesOrProjections(test *testing.T) {
	for _, declaration := range []string{
		`{"route":"GET /tariffs/{id}","resource":{"table":"runtime/idempotency","param":"id"}}`,
		`{"route":"GET /pilots/{id}","resource":{"view":"runtime/handled","param":"id"}}`,
		`{"kind":"projection","topic":"pilot.history","view":"runtime/sagas"}`,
	} {
		root := test.TempDir()
		feature(test, root, "pilot-history", declaration, "")
		expect(test, run(test, root), "feature.json", "reserved for the runtime")
	}
}

func TestAuthFreshnessGeneration(test *testing.T) {
	for _, fixture := range []struct{ name, declaration string }{
		{"http", spec},
		{"flow", flowDeclaration},
		{"ask", `{"route":"GET /ask","work":"ask","permission":"read"}`},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			root := test.TempDir()
			declaration := strings.Replace(fixture.declaration, "{", `{"requireMFA":true,"maxAuthAge":"5m",`, 1)
			feature(test, root, "sample-size", declaration, "")
			if err := run(test, root); err != nil {
				test.Fatal(err)
			}
			code := strings.Join(strings.Fields(string(readFixture(test, filepath.Join(root, "features", "sample-size", "zz_generated.go")))), " ")
			for _, want := range []string{"RequireMFA: true", "MaxAuthAge: 300 * time.Second"} {
				if !strings.Contains(code, want) {
					test.Errorf("generated code missing %q", want)
				}
			}
		})
	}
	for _, age := range []string{"bad", "0s", "-1s"} {
		f := Feature{Kind: "http", MaxAuthAge: age, name: "example"}
		if !strings.Contains(strings.Join(f.check(nil, nil), "\n"), "maxAuthAge must be a positive duration") {
			test.Errorf("duration %q was accepted", age)
		}
	}
	f := Feature{Kind: "consumer", RequireMFA: true, MaxAuthAge: "1m", name: "example"}
	problems := strings.Join(f.check(nil, nil), "\n")
	for _, want := range []string{"requireMFA requires an http or flow feature", "maxAuthAge requires an http or flow feature"} {
		if !strings.Contains(problems, want) {
			test.Errorf("missing validation %q", want)
		}
	}
}
