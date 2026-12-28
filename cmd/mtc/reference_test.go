package main

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// TestTheReferenceHoldsEveryContractWithItsSignature checks that REFERENCE.md describes every type and gives
// the exact signature of every contract the build checks.
func TestTheReferenceHoldsEveryContractWithItsSignature(test *testing.T) {
	raw, err := os.ReadFile(filepath.Clean("../../REFERENCE.md"))
	if err != nil {
		test.Fatal(err)
	}
	reference := string(raw)
	if !strings.Contains(reference, "| `Tick` |") {
		test.Error("REFERENCE.md does not describe factory.Tick")
	}
	seen := map[string]bool{}
	for _, feature := range referenceFeatures {
		kinds, contracts := feature.contracts()
		for _, each := range contracts {
			signature := each.signature()
			if seen[signature] {
				continue
			}
			seen[signature] = true
			if !strings.Contains(reference, signature) {
				test.Errorf("REFERENCE.md lacks the signature: %s", signature)
			}
		}
		for _, each := range kinds {
			if !strings.Contains(reference, "| `"+each.name+"` |") {
				test.Errorf("REFERENCE.md does not describe the type %s", each.name)
			}
		}
	}
	for _, field := range []string{"ingress.kind", "ingress.route", "ingress.protocol"} {
		if !strings.Contains(reference, "`"+field+"`") {
			test.Errorf("REFERENCE.md does not describe %q", field)
		}
	}
	for _, field := range []string{"route", "roles", "status", "resource", "work", "idempotent", "optional", "allowance", "capacity", "tracked", "calls", "deadline", "topic", "ingress", "attempts", "view", "trigger", "cron", "interval", "scope", "task", "lock", "source", "pageSize", "age", "publish", "audit"} {
		if !strings.Contains(reference, `"`+field+`"`) {
			test.Errorf("REFERENCE.md does not show the feature.json field %q", field)
		}
	}
}

func TestPublishDeclarationIsDocumented(test *testing.T) {
	reference := readFixture(test, filepath.Join("..", "..", "REFERENCE.md"))
	for _, phrase := range []string{internalPublishExample, "only the events named", "whose names are unclaimed"} {
		if !strings.Contains(string(reference), phrase) {
			test.Errorf("REFERENCE.md lacks publish entry %q", phrase)
		}
	}
}

func TestStatusEnvelopeIsDocumented(test *testing.T) {
	raw, err := os.ReadFile(filepath.Clean("../../REFERENCE.md"))
	if err != nil {
		test.Fatal(err)
	}
	reference := string(raw)
	for _, entry := range []string{"| `Status` |", "| `StatusError` |", "func WriteStatus(writer http.ResponseWriter, status Status)"} {
		if !strings.Contains(reference, entry) {
			test.Errorf("REFERENCE.md lacks %q", entry)
		}
	}
}

func TestTrackedProcessWorkerIsDocumented(test *testing.T) {
	raw, err := os.ReadFile(filepath.Clean("../../REFERENCE.md"))
	if err != nil {
		test.Fatal(err)
	}
	for _, entry := range []string{"func OperationID(ctx context.Context) string", "succeeded", "refused", "discarded", "cancelled"} {
		if !strings.Contains(string(raw), "`"+entry+"`") {
			test.Errorf("REFERENCE.md lacks tracked worker entry %q", entry)
		}
	}
}

var referenceFeatures = []*Feature{
	{Kind: "http", Work: "process", Tracked: &Tracked{}, prepare: true},
	{Kind: "consumer", prepare: true},
	{Kind: "http", Work: "steps"},
	{Kind: "http", Work: "steps", fileBuckets: []string{"reports"}},
	{Kind: "saga", beginRead: true},
	{Kind: "http", Work: "apply", Resource: &Resource{Row: "tariffs", Param: "id"}, Restrict: true},
	{Kind: "http", Work: "steps", Resource: &Resource{Table: "t", Param: "id"}, Idempotent: true},
	{Kind: "http", Work: "steps", Optional: true},
	{Kind: "http", Work: "steps", Optional: true, Resource: &Resource{Table: "t", Param: "id"}},
	{Kind: "http", Work: "apply", Resource: &Resource{Table: "t", Param: "id"}},
	{Kind: "http", Work: "claim", Resource: &Resource{Table: "t", Param: "id"}},
	{Kind: "http", Work: "process"},
	{Kind: "http", Work: "process", Idempotent: true, Tracked: &Tracked{Route: "GET /cities/{city}/work/{operation}", Attempts: 3, Timeout: "10m", Retain: "720h"}},
	{Kind: "http", Work: "ask"},
	{Kind: "http", Work: "list", List: &List{Row: "facilities"}},
	{Kind: "http", Work: "steps", Request: &RequestSettings{Format: "multipart", MaxBytes: 1024}},
	{Kind: "http", Work: "steps", Response: &ResponseSettings{Format: "file", MaxBytes: 1024}},
	{Kind: "saga", Steps: []SagaStep{{Name: "reserve", Undo: true}}},
	{Kind: "flow", Completion: FlowCompletion{Mode: "poll"}, Routes: FlowRoutes{Discard: "POST /runs/{runId}/discard"}, Guard: &Guard{From: "contract"}, Review: &FlowReview{MaxAge: "72h"}, Audit: AuditDeclaration{Action: "pilot.sample-size"}},
	{Kind: "flow", Completion: FlowCompletion{Mode: "callback"}},
	{Kind: "flow", Completion: FlowCompletion{Mode: "event"}, Review: &FlowReview{MaxAge: "72h"}},
	{Kind: "flow", Completion: FlowCompletion{Mode: "callback"}, CallbackFile: &FlowCallbackFile{Bucket: "results", MaxBytes: 1024, Types: []string{"application/json"}}},
	{Kind: "consumer", Tenant: &TenantSource{From: "payload"}},
	{Kind: "consumer"},
	{Kind: "consumer", File: &FileImport{}},
	{Kind: "consumer", Mode: "latest"},
	{Kind: "projection"},
	{Kind: "projection", Tenant: &TenantSource{From: "payload"}},
	{Kind: "schedule", Trigger: "cron", Cron: "refresh-tariff-summary", Scope: "tenant", Task: "run", Deadline: "3m", Lock: &ScheduleLock{Min: "10s", Max: "4m"}},
	{Kind: "schedule", Trigger: "startup", Scope: "tenant", Task: "run", Deadline: "2m"},
	{Kind: "schedule", Trigger: "startup", Scope: "region", Task: "ensure", Deadline: "2m"},
	{Kind: "schedule", Trigger: "cron", Cron: "review-tariffs", Scope: "tenant", Task: "sweep", Age: "24h", Deadline: "45s", Lock: &ScheduleLock{Min: "1s", Max: "55s"}, Source: &SweepSource{Row: "tariffs"}, PageSize: 100},
	{Kind: "schedule", Trigger: "cron", Cron: "check-driver-groups", Scope: "tenant", Task: "poll", Deadline: "3m", Lock: &ScheduleLock{Min: "5s", Max: "4m"}, Source: &SweepSource{Row: "driver-groups"}, PageSize: 100},
	{Kind: "schedule", Trigger: "cron", Cron: "refresh-driver-groups", Scope: "tenant", Task: "refresh", Deadline: "3m", Lock: &ScheduleLock{Min: "5s", Max: "4m"}, PageSize: 100},
	{Kind: "http", Work: "steps", Audit: AuditDeclaration{Action: "tariff.created"}},
	{Kind: "saga", Audit: AuditDeclaration{Action: "promotion.activated"}},
	{Kind: "consumer", Audit: AuditDeclaration{Action: "promotion.joined"}},
	{Kind: "schedule", Task: "run", Audit: AuditDeclaration{Action: "tariff-summary.refreshed"}},
	{Kind: "schedule", Task: "sweep", Audit: AuditDeclaration{Action: "price-pilot.transitioned"}},
	{Kind: "schedule", Task: "poll", Audit: AuditDeclaration{Action: "driver-group.checked"}},
	{Kind: "schedule", Task: "refresh", Audit: AuditDeclaration{Action: "driver-group.refreshed"}},
}

func TestScheduleVocabulary(test *testing.T) {
	for _, fixture := range []struct {
		feature   Feature
		signature string
	}{
		{Feature{Kind: "schedule", Task: "run"}, "func Run(ctx context.Context, env factory.Env, tick factory.Tick) error"},
		{Feature{Kind: "schedule", Task: "ensure"}, "func Ensure(ctx context.Context, services app.Services, tick factory.Tick) error"},
		{Feature{Kind: "schedule", Task: "poll"}, "func Observe(ctx context.Context, services app.Services, item Item, tick factory.Tick) (Observation, error)"},
		{Feature{Kind: "schedule", Task: "refresh"}, "func Fetch(ctx context.Context, services app.Services, tick factory.Tick, page factory.PageRequest) (factory.Page[Observation], error)"},
	} {
		_, contracts := fixture.feature.contracts()
		found := false
		for _, each := range contracts {
			found = found || each.signature() == fixture.signature && each.required
		}
		if !found {
			test.Errorf("schedule task %q contracts = %#v, want required %s", fixture.feature.Task, contracts, fixture.signature)
		}
	}
}

func TestEveryContractAndFieldHasReferenceCoverage(test *testing.T) {
	filename := filepath.Join("..", "..", "REFERENCE.md")
	raw, err := os.ReadFile(filepath.Clean(filename))
	if err != nil {
		test.Fatal(err)
	}
	reference := string(raw)
	if missing := missingReferenceEntries(reference); len(missing) != 0 {
		test.Fatalf("REFERENCE.md lacks %s", strings.Join(missing, ", "))
	}
	for _, fixture := range []struct{ removed, diagnostic string }{
		{"func Stamp(event Event) (string, time.Time)", "signature func Stamp(event Event) (string, time.Time)"},
		{"| `mode` |", "field mode"},
		{"| `concurrency` |", "field concurrency"},
		{"| `file.maxBytes` |", "field file.maxBytes"},
		{"| `files.<bucket>.mode` |", "field files.<bucket>.mode"},
		{"| `exclusive` |", "field exclusive"},
		{"func Handle(ctx context.Context, env factory.Env, event Event, rows [][]string) error", "signature func Handle(ctx context.Context, env factory.Env, event Event, rows [][]string) error"},
		{"func Order(event Event) (string, int64)", "signature func Order(event Event) (string, int64)"},
		{"| `Input` |", "type Input"},
		{"func Restrict(flags factory.Flags, input Input) error", "signature func Restrict(flags factory.Flags, input Input) error"},
		{"| `resource.row` |", "field resource.row"},
		{"| `readonly` |", "field readonly"},
		{"| `scan` |", "field scan"},
		{"| `flags` |", "field flags"},
		{"| `restrict` |", "field restrict"},
		{"| `calls.<service>.timeout` |", "field calls.<service>.timeout"},
		{"| `tenant` |", "field tenant"},
		{"| `tenant.from` |", "field tenant.from"},
		{"| `auth` |", "field auth"},
		{"| `auth.kind` |", "field auth.kind"},
		{"| `auth.maxSkew` |", "field auth.maxSkew"},
		{"| `tenant.param` |", "field tenant.param"},
		{"| `permission` |", "field permission"},
		{"func Tenant(event Event) (string, error)", "signature func Tenant(event Event) (string, error)"},
		{"| `shared` |", "field shared"},
		{"| `environments` |", "field environments"},
		{"| `regionSwitch` |", "field regionSwitch"},
		{"| `skipMissingQueue` |", "field skipMissingQueue"},
		{"| `" + pullQueueRun + "` |", "pull queue contract " + pullQueueRun},
		{"func Filter(caller platform.Identity, input Input) store.Filter[Row]", "signature func Filter(caller platform.Identity, input Input) store.Filter[Row]"},
		{"func Show(row Row) Output", "signature func Show(row Row) Output"},
		{"| `Row` |", "type Row"},
		{"| `list.sorts` |", "field list.sorts"},
		{"| `list.count` |", "field list.count"},
		{"| `isolation` |", "field isolation"},
		{"| `retries` |", "field retries"},
		{"| `trigger` |", "field trigger"},
		{"| `cron` |", "field cron"},
		{"| `interval` |", "field interval"},
		{"| `scope` |", "field scope"},
		{"| `task` |", "field task"},
		{"| `lock.min` |", "field lock.min"},
		{"| `lock.max` |", "field lock.max"},
		{"| `source.row` |", "field source.row"},
		{"| `pageSize` |", "field pageSize"},
		{"| `age` |", "field age"},
		{"| `tracked` |", "field tracked"},
		{"| `tracked.route` |", "field tracked.route"},
		{"| `tracked.attempts` |", "field tracked.attempts"},
		{"| `tracked.timeout` |", "field tracked.timeout"},
		{"| `tracked.retain` |", "field tracked.retain"},
		{"| `audit` |", "field audit"},
		{"| `audit.action` |", "field audit.action"},
		{"| `audit.hide` |", "field audit.hide"},
		{"func Audit(input Input, output Output) factory.Change", "signature func Audit(input Input, output Output) factory.Change"},
		{publishSignature, "signature " + publishSignature},
		{replaySignature, "signature " + replaySignature},
		{"| `replay` |", "field replay"},
		{"| `replay.sink` |", "field replay.sink"},
		{"| `replay.maxItems` |", "field replay.maxItems"},
		{"| `ReplayTx` |", "replay contract ReplayTx"},
		{"| `" + outboxOperation + "` |", "operation " + outboxOperation},
		{"| `" + outboxWorkersField + "` |", "relay contract " + outboxWorkersField},
		{"| `RelayJobs` |", "relay contract RelayJobs"},
		{"| `RelayTx` |", "relay contract RelayTx"},
		{"| `outbox_deliveries.error_code` |", "relay contract outbox_deliveries.error_code"},
		{"| `outbox_deliveries.attempts` |", "relay contract outbox_deliveries.attempts"},
		{"| `outbox_deliveries.updated_at` |", "relay contract outbox_deliveries.updated_at"},
		{"| `Deliveries.Status` |", "relay contract Deliveries.Status"},
		{"| `Flows.ListExpired` |", "flow store contract Flows.ListExpired"},
		{"| `OutboxPolicies` |", "host contract OutboxPolicies"},
		{"| `SC_SHUTDOWN_TIMEOUT` |", "host contract SC_SHUTDOWN_TIMEOUT"},
		{"| `flow_runs.state_version` |", "flow store contract flow_runs.state_version"},
		{"| `flow_runs.completion_hash` |", "flow store contract flow_runs.completion_hash"},
		{"| `routes.callback` |", "field routes.callback"},
		{"| `callbackAuth` |", "field callbackAuth"},
		{"| `callbackAuth.kind` |", "field callbackAuth.kind"},
		{"| `callbackAuth.partner` |", "field callbackAuth.partner"},
		{"| `callbackAuth.maxSkew` |", "field callbackAuth.maxSkew"},
		{"| `callbackFile` |", "field callbackFile"},
		{"| `callbackFile.bucket` |", "field callbackFile.bucket"},
		{"| `callbackFile.maxBytes` |", "field callbackFile.maxBytes"},
		{"| `callbackFile.types` |", "field callbackFile.types"},
		{"| `StoredFile` |", "type factory.StoredFile"},
		{"| `Callback` |", "type Callback"},
		{"func Complete(ctx context.Context, env factory.Env, state State, callback Callback) (Result, error)", "signature func Complete(ctx context.Context, env factory.Env, state State, callback Callback) (Result, error)"},
		{"| `ErrNewerStateVersion` |", "flow state contract ErrNewerStateVersion"},
		{"| `ErrDeferJob` |", "flow state contract ErrDeferJob"},
		{"| `platform.ErrGuarded` |", "flow guard contract platform.ErrGuarded"},
		{"| `Flows.LockGuardRow` |", "flow guard contract Flows.LockGuardRow"},
		{"| `public.guard_columns` |", "flow guard contract public.guard_columns"},
		{"| `public.enforce_guarded_columns` |", "flow guard contract public.enforce_guarded_columns"},
		{"| `store/tables/zz_guards.json` |", "flow guard contract store/tables/zz_guards.json"},
		{"| `guard` |", "field guard"},
		{"| `guard.row` |", "field guard.row"},
		{"| `guard.param` |", "field guard.param"},
		{"| `guard.columns` |", "field guard.columns"},
		{"| `routes.apply` |", "field routes.apply"},
		{"| `routes.discard` |", "field routes.discard"},
		{"| `review` |", "field review"},
		{"| `review.maxAge` |", "field review.maxAge"},
		{"func Apply(ctx context.Context, env factory.Env, state State, result Result) error", "signature func Apply(ctx context.Context, env factory.Env, state State, result Result) error"},
		{"func Discard(ctx context.Context, env factory.Env, state State, result Result) error", "signature func Discard(ctx context.Context, env factory.Env, state State, result Result) error"},
		{"| `schedule_ticks_total` |", "schedule outcome contract schedule_ticks_total"},
		{"| `ScheduleTicks.Ran` |", "schedule outcome contract ScheduleTicks.Ran"},
		{"| `schedule_state.failed_total` |", "schedule outcome contract schedule_state.failed_total"},
		{"| `Item` |", "type Item"},
		{"func Select(tick factory.Tick) store.Filter[Item]", "signature func Select(tick factory.Tick) store.Filter[Item]"},
		{"func Reconcile(ctx context.Context, env factory.Env, item Item, tick factory.Tick) error", "signature func Reconcile(ctx context.Context, env factory.Env, item Item, tick factory.Tick) error"},
		{"func Run(ctx context.Context, env factory.Env, tick factory.Tick) error", "signature func Run(ctx context.Context, env factory.Env, tick factory.Tick) error"},
		{"func Ensure(ctx context.Context, services app.Services, tick factory.Tick) error", "signature func Ensure(ctx context.Context, services app.Services, tick factory.Tick) error"},
		{ensureSignature, "signature " + ensureSignature},
		{"| `platform.EnsureIntentStore` |", "ensure audit contract platform.EnsureIntentStore"},
		{"| `audit.detail.outcome` |", "ensure audit contract audit.detail.outcome"},
	} {
		test.Run(fixture.diagnostic, func(test *testing.T) {
			lines := strings.Split(reference, "\n")
			lines = slices.DeleteFunc(lines, func(line string) bool { return strings.HasPrefix(line, fixture.removed) })
			missing := missingReferenceEntries(strings.Join(lines, "\n"))
			if !slices.Equal(missing, []string{fixture.diagnostic}) {
				test.Errorf("REFERENCE.md lacks %v, want %q", missing, fixture.diagnostic)
			}
		})
	}
}

func missingReferenceEntries(reference string) []string {
	signatures, rows := map[string]bool{}, map[string]bool{}
	for line := range strings.SplitSeq(reference, "\n") {
		if strings.HasPrefix(line, "func ") {
			signature, _, _ := strings.Cut(line, "//")
			signatures[strings.TrimSpace(signature)] = true
		}
		if _, value, ok := strings.Cut(line, "| `"); ok && strings.HasPrefix(line, "| `") {
			name, _, found := strings.Cut(value, "` |")
			rows[name] = found
		}
	}
	var missing []string
	if !signatures[regionSignature] {
		missing = append(missing, "signature "+regionSignature)
	}
	if !rows[pullQueueRun] {
		missing = append(missing, "pull queue contract "+pullQueueRun)
	}
	if !signatures[publishSignature] {
		missing = append(missing, "signature "+publishSignature)
	}
	if !signatures[ensureSignature] {
		missing = append(missing, "signature "+ensureSignature)
	}
	for _, contract := range ensureAuditContracts {
		if !rows[contract] {
			missing = append(missing, "ensure audit contract "+contract)
		}
	}
	if !signatures[replaySignature] {
		missing = append(missing, "signature "+replaySignature)
	}
	if !rows["ReplayTx"] {
		missing = append(missing, "replay contract ReplayTx")
	}
	if !rows[outboxOperation] {
		missing = append(missing, "operation "+outboxOperation)
	}
	for _, contract := range append([]string{outboxWorkersField}, relayContracts...) {
		if !rows[contract] {
			missing = append(missing, "relay contract "+contract)
		}
	}
	for _, contract := range outboxUpkeepContracts {
		if !rows[contract] {
			missing = append(missing, "outbox upkeep contract "+contract)
		}
	}
	for _, contract := range flowStoreContracts {
		if !rows[contract] {
			missing = append(missing, "flow store contract "+contract)
		}
	}
	for _, contract := range flowStateContracts {
		if !rows[contract] {
			missing = append(missing, "flow state contract "+contract)
		}
	}
	for _, contract := range flowGuardContracts {
		if !rows[contract] {
			missing = append(missing, "flow guard contract "+contract)
		}
	}
	if !rows["StoredFile"] {
		missing = append(missing, "type factory.StoredFile")
	}
	for _, contract := range scheduleOutcomeContracts {
		if !rows[contract] {
			missing = append(missing, "schedule outcome contract "+contract)
		}
	}
	for _, field := range sinkPolicyFields {
		if !rows[field] {
			missing = append(missing, "field "+field)
		}
	}
	for _, contract := range hostContracts {
		if !rows[contract] {
			missing = append(missing, "host contract "+contract)
		}
	}
	for _, field := range cacheFields {
		if !rows[field] {
			missing = append(missing, "field "+field)
		}
	}
	if !rows[clearAnswerCache] {
		missing = append(missing, "cache contract "+clearAnswerCache)
	}
	for _, feature := range referenceFeatures {
		kinds, contracts := feature.contracts()
		for _, each := range contracts {
			if signature := each.signature(); !signatures[signature] {
				missing = append(missing, "signature "+signature)
			}
		}
		for _, each := range kinds {
			if !rows[each.name] {
				missing = append(missing, "type "+each.name)
			}
		}
	}
	for _, field := range declarationSettingPaths(reflect.TypeFor[Feature](), "") {
		if !rows[field] {
			missing = append(missing, "field "+field)
		}
	}
	slices.Sort(missing)
	return slices.Compact(missing)
}

func declarationSettingPaths(structure reflect.Type, prefix string) []string {
	var paths []string
	for index := range structure.NumField() {
		field := structure.Field(index)
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		setting := prefix + name
		paths = append(paths, setting)
		switch field.Type.Kind() {
		case reflect.Struct:
			paths = append(paths, declarationSettingPaths(field.Type, setting+".")...)
		case reflect.Pointer:
			if field.Type.Elem().Kind() == reflect.Struct {
				paths = append(paths, declarationSettingPaths(field.Type.Elem(), setting+".")...)
			}
		case reflect.Map:
			if field.Type.Elem().Kind() == reflect.Struct {
				key := "<service>"
				if field.Type.Elem() == reflect.TypeFor[FileGrant]() {
					key = "<bucket>"
				}
				paths = append(paths, declarationSettingPaths(field.Type.Elem(), setting+"."+key+".")...)
			}
		case reflect.Slice:
			if field.Type.Elem().Kind() == reflect.Struct {
				paths = append(paths, declarationSettingPaths(field.Type.Elem(), setting+"[].")...)
			}
		}
	}
	return paths
}
