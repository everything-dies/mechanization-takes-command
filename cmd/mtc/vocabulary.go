package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The vocabulary: every contract the build can ask for. One table feeds the checks, the stubs and the reference.

// Resource selects the stored value and its path key.
type Resource struct {
	Row   string `json:"row"`
	Table string `json:"table"`
	View  string `json:"view"`
	Param string `json:"param"`
}

// List selects the relation, allowed orders, page sizes and optional count.
type List struct {
	Row   string              `json:"row"`
	Sorts map[string][]string `json:"sorts"`
	Sort  string              `json:"sort"`
	Size  int                 `json:"size"`
	Max   int                 `json:"max"`
	Count bool                `json:"count"`
}

// Cache bounds the reuse of a read answer.
type Cache struct {
	Scope   string `json:"-"`
	TTL     string `json:"ttl"`
	Entries int    `json:"entries"`
}

func (cache *Cache) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		if err := json.Unmarshal(data, &cache.Scope); err != nil {
			return err
		}
		if cache.Scope != "shared" {
			return errors.New("cache must be an object or shared")
		}
		return nil
	}
	type cacheObject Cache
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	return decoder.Decode((*cacheObject)(cache))
}

var cacheFields = []string{"cache", "cache.ttl", "cache.entries"}

const clearAnswerCache = "Runtime.Caches.Clear(feature)"

// SweepSource selects the city row read by a sweep or poll.
// A poll requires a generation column to distinguish rows that reuse the same ID.
type SweepSource struct {
	Row string `json:"row"`
}

// Guard names the city row and columns protected while a flow is open.
type Guard struct {
	From    string   `json:"from"`
	Row     string   `json:"row"`
	Param   string   `json:"param"`
	Columns []string `json:"columns"`
}

func (guard Guard) name() string { return strings.ReplaceAll(guard.Row, "-", "_") }

// Replay selects the destination and batch limit for a resend.
type Replay struct {
	Sink     string  `json:"sink"`
	MaxItems int     `json:"maxItems"`
	MaxAge   *string `json:"maxAge"`
}

func (resource Resource) describe() string {
	if resource.Row != "" {
		return "row of " + resource.Row
	}
	if resource.View != "" {
		return "view " + resource.View
	}
	return "row of " + resource.Table
}

type param struct {
	name string
	typ  string
}

type contract struct {
	name     string
	params   []param
	results  []string
	required bool
	doc      string // the decision, for the stub and the error messages
	stub     string // the body of the stub
}

// signature is how the contract must be declared.
func (contract contract) signature() string {
	var text strings.Builder
	text.WriteString("func " + contract.name + "(")
	for index, each := range contract.params {
		if index > 0 {
			text.WriteString(", ")
		}
		text.WriteString(each.name + " " + each.typ)
	}
	text.WriteByte(')')
	switch len(contract.results) {
	case 0:
	case 1:
		text.WriteString(" " + contract.results[0])
	default:
		text.WriteString(" (" + strings.Join(contract.results, ", ") + ")")
	}
	return text.String()
}

// kind is a type the contracts declare.
type kind struct {
	name string
	doc  string
}

func p(name string, typ string) param { return param{name, typ} }

var (
	ctxParam      = p("ctx", "context.Context")
	envParam      = p("env", "factory.Env")
	servicesParam = p("services", "app.Services")
	callerParam   = p("caller", "platform.Identity")
	inputParam    = p("input", "Input")
	resourceParam = p("resource", "Resource")
)

const undecided = `return errors.New("not decided yet")`

const regionSignature = "func (env Env) Region() string"

const pullQueueRun = "pubsubqueue.Queue.Run"

// An event entry with a null sink list declares internal publication.
const internalPublishExample = `"publish": {"price-pilot.changed": null}`

const publishSignature = "func (env Env) Publish(topic string, body any) error"

const ensureSignature = "func Ensure[T any](ctx context.Context, desired T, create func(context.Context, T) error, read func(context.Context, T) (T, error), same func(T, T) bool) error"

var ensureAuditContracts = []string{"platform.EnsureIntentStore", "audit.detail.outcome"}

const replaySignature = "func (env Env) Replay(deliveryIDs []string) error"

// outboxOperation is the OpenAPI operation a service folder exposes as a sink.
const outboxOperation = "PublishEvent"

const outboxWorkersField = "OutboxWorkers"

var sinkPolicyFields = []string{"sinks.timeout", "sinks.failures", "sinks.cooldown"}

var hostContracts = []string{
	"SinkPolicy", "OutboxPolicies", "ConfiguredServices", "host.Main", "host.Run", "host.Settings", "host.FromEnv",
	"SlogLogger", "WallClock", "FeatureSwitches", "PartnerDirectory", "ParsePartners", "host.JWTSettings", "GET /readyz",
	"SC_HOST_NAME", "SC_LISTEN_ADDR", "SC_DATABASE_URL", "SC_REGION", "SC_ENVIRONMENT", "SC_FEATURES", "SC_SERVICES",
	"SC_CLIENT_ID", "SC_CLIENT_SECRET", "SC_TOKEN_URL", "SC_CLIENT_SCOPES", "SC_JWKS_URL", "SC_JWT_ISSUER", "SC_JWT_AUDIENCE",
	"SC_PUSH_JWKS_URL", "SC_PUSH_ISSUER", "SC_PUSH_AUDIENCE", "SC_PUSH_ORIGINS", "SC_BUCKETS", "SC_PUBSUB_PROJECT",
	"SC_DEAD_LETTER_TOPIC", "SC_KAFKA_BROKERS", "SC_TOPICS", "SC_PARTNERS", "SC_CRON", "SC_INTERVALS",
	"SC_JOB_TIMEOUT", "SC_SHUTDOWN_TIMEOUT",
}

var relayContracts = []string{
	"RelayJobs", "RelayTx", "outbox_deliveries.error_code", "outbox_deliveries.attempts", "outbox_deliveries.updated_at", "Deliveries.Status",
}

var outboxUpkeepContracts = []string{
	"OutboxUpkeepJobs", "OutboxUpkeepStore", "OutboxAlert", "retainSent", "alertAfter", "alertEvery",
	"outbox_deliveries.created_at", "outbox_deliveries.alerted_at", "outbox.stalled", "outbox_stalled_deliveries_total",
}

var flowStoreContracts = []string{
	"FlowRun", "FlowRunSummary", "FlowRunFilter", "FlowHistory.List", "FlowHistory.Retire", "FlowGuard", "Dependencies.Flows", "flow_runs.state_version", "flow_runs.completion_hash",
	"Flows.Insert", "Flows.Lookup", "Flows.Lock", "Flows.LockByDelivery", "Flows.Save", "Flows.FindTenant",
	"Flows.InsertGuard", "Flows.GuardRun", "Flows.RemoveGuard", "Flows.ListOpen", "Flows.ListExpired", "Flows.PruneEnded",
}

var flowStateContracts = []string{
	"ErrNewerStateVersion", "ErrDeferJob", "invalid_state_data", "flow_transitions_total",
	"<flow>.poll", "<flow>.sweep", "Jobs.RetainDiscarded",
}

var flowGuardContracts = []string{"platform.ErrGuarded", "Flows.LockGuardRow", "public.guard_columns", "public.enforce_guarded_columns", "store/tables/zz_guards.json"}

var scheduleOutcomeContracts = []string{
	"schedule_ticks_total", "ScheduleTicks.Ran", "ScheduleTicks.Idle", "ScheduleTicks.Skipped", "ScheduleTicks.Failed",
	"schedule_state.ran_total", "schedule_state.idle_total", "schedule_state.skipped_total", "schedule_state.failed_total",
}

func transient() contract {
	return contract{name: "Transient", params: []param{p("err", "error")}, results: []string{"bool"},
		doc:  "Transient decides which failures of another service may be retried. Without it, only platform.ErrUnavailable and platform.ErrTimeout are.",
		stub: "return errors.Is(err, platform.ErrUnavailable) || errors.Is(err, platform.ErrTimeout)"}
}

func poison() contract {
	return contract{name: "Poison", params: []param{p("err", "error")}, results: []string{"bool"},
		doc:  "Poison decides which failures will never succeed, so the message goes to the dead letter queue at once. Without it: malformed messages, invalid fields, refusals and 4xx errors.",
		stub: "return errors.Is(err, platform.ErrRejected)"}
}

func (feature *Feature) withTenant(contracts ...contract) []contract {
	if feature.Tenant != nil && feature.Tenant.From == "payload" {
		return append(contracts, contract{name: "Tenant", params: []param{p("event", "Event")}, results: []string{"string", "error"}, required: true,
			doc: "Tenant returns the city that owns the decoded event. An empty city or a FieldError sends the event to dead letters.", stub: `return "", nil`})
	}
	return contracts
}

// contracts returns the types and the contracts a feature needs.
func (feature *Feature) contracts() ([]kind, []contract) {
	kinds, contracts := feature.workContracts()
	if feature.Kind == "http" && feature.Work == "process" && feature.Tracked != nil ||
		feature.Kind == "consumer" && feature.File == nil {
		for i, work := range contracts {
			if work.name != "Process" && work.name != "Handle" {
				continue
			}
			prepare := contract{name: "Prepare", params: []param{ctxParam, servicesParam, work.params[2]},
				results: []string{"Prepared", "error"}, doc: "Prepare runs before the transaction and must be safe to repeat. Declare Prepared and pass it as the last argument to " + work.name + ".",
				stub: "return Prepared{}, errors.New(\"not decided yet\")"}
			if feature.prepare {
				kinds = append(kinds, kind{"Prepared", "Prepared holds the result of Prepare for this attempt."})
				contracts[i].params = append(contracts[i].params, p("prepared", "Prepared"))
			}
			contracts = slices.Insert(contracts, i, prepare)
			break
		}
	}
	if feature.Audit.Action == "" || feature.automaticAudit() || feature.Kind == "schedule" && feature.Task == "ensure" {
		return kinds, contracts
	}
	params := []param{inputParam, p("output", "Output")}
	switch feature.Kind {
	case "http":
		if feature.processResult {
			params = []param{inputParam, p("result", "Result")}
		} else if feature.Work == "process" {
			kinds = append(kinds, kind{"Output", "Output is the empty result of a process."})
		}
	case "saga":
		params = []param{p("state", "State"), p("output", "Output")}
	case "flow":
		params = []param{p("state", "State"), p("result", "Result")}
	case "consumer":
		params = []param{p("event", "Event")}
	case "projection":
		params = []param{p("event", "Event")}
	case "schedule":
		tick := p("tick", "factory.Tick")
		params = []param{tick}
		switch feature.Task {
		case "sweep":
			params = []param{p("item", "Item"), tick}
		case "poll":
			params = []param{p("item", "Item"), p("observation", "Observation"), tick}
		case "refresh":
			params = []param{p("observation", "Observation"), tick}
		}
	}
	return kinds, append(contracts, contract{name: "Audit", params: params, results: []string{"factory.Change"}, required: true,
		doc: "Audit describes the change from the values already available to the work.", stub: "return factory.Change{}"})
}

func (feature *Feature) workContracts() ([]kind, []contract) {
	switch feature.Kind {
	case "flow":
		kinds := []kind{{"Input", "Input is the flow submission."}, {"State", "State is the saved data of the flow."},
			{"Result", "Result is the public result of the flow."}}
		contracts := []contract{
			{name: "Validate", params: []param{inputParam}, results: []string{"error"}, required: true,
				doc: "Validate checks the submitted input.", stub: "return nil"},
			{name: "Authorize", params: []param{callerParam, inputParam}, results: []string{"error"}, required: true,
				doc: "Authorize may impose a narrower rule than the city's write grant.", stub: "return nil"},
			{name: "Same", params: []param{inputParam}, results: []string{"any"}, required: true,
				doc: "Same identifies equivalent submissions for the same idempotency key.", stub: "return input"},
			{name: "OnTerminal", params: []param{ctxParam, envParam, p("run", "platform.FlowRunSummary"), p("state", "State")}, results: []string{"error"},
				doc: "OnTerminal handles failed and timed-out runs in the transition transaction."},
			{name: "CheckAccess", params: []param{ctxParam, p("env", "factory.ReadEnv"), callerParam, p("req", "factory.AccessRequest")}, results: []string{"factory.AccessDecision", "error"}, required: feature.Access == "contextual",
				doc: "CheckAccess evaluates live contextual authorization against current database state.", stub: "return factory.AccessDecision{Allowed: true}, nil"},
			{name: "Begin", params: []param{ctxParam, envParam, p("id", "string"), inputParam}, results: []string{"State", "error"}, required: true,
				doc: "Begin creates the initial state inside the submission transaction.", stub: "return State{}, errors.New(\"not decided yet\")"},
		}
		if feature.Guard != nil && feature.Guard.From == "contract" {
			contracts = append(contracts, contract{name: "GuardKey", params: []param{inputParam}, results: []string{"string"}, required: true,
				doc: "GuardKey returns the row ID to guard from the validated submission.", stub: `return ""`})
		}
		if feature.hasDispatch() {
			contracts = append(contracts,
				contract{name: "Dispatch", params: []param{ctxParam, servicesParam, p("key", "string"), p("state", "*State")}, results: []string{"error"}, required: true,
					doc: "Dispatch sends the request to the outside service using the supplied key.", stub: undecided},
				contract{name: "Revalidate", params: []param{ctxParam, p("env", "factory.ReadEnv"), p("state", "State")}, results: []string{"factory.AccessDecision", "error"},
					doc: "Revalidate rechecks live authority immediately before deferred dispatch.", stub: "return factory.AccessDecision{Allowed: true}, nil"},
			)
		}
		switch feature.Completion.Mode {
		case "event":
			kinds = append(kinds, kind{"Event", "Event is the completion message."})
			contracts = append(contracts,
				contract{name: "Correlate", params: []param{p("event", "Event")}, results: []string{"string"}, required: true,
					doc: "Correlate returns the run ID from the completion event.", stub: `return ""`},
				contract{name: "Complete", params: []param{ctxParam, envParam, p("state", "State"), p("event", "Event")}, results: []string{"Result", "error"}, required: true,
					doc: "Complete handles the event and produces the result inside the city transaction.", stub: "return Result{}, errors.New(\"not decided yet\")"})
		case "callback":
			if !strings.Contains(feature.Routes.Callback, "{runId}") {
				contracts = append(contracts, contract{name: "CallbackRunID", params: []param{p("body", "[]byte")}, results: []string{"string", "error"}, required: true,
					doc: "CallbackRunID extracts the run ID from the authenticated body.", stub: `return "", errors.New("not decided yet")`})
			}
			callback := "Callback is the partner's signed JSON body."
			if feature.CallbackFile != nil {
				callback = "Callback is a reference to the partner's stored file."
			}
			kinds = append(kinds, kind{"Callback", callback})
			contracts = append(contracts, contract{name: "Complete", params: []param{ctxParam, envParam, p("state", "State"), p("callback", "Callback")}, results: []string{"Result", "error"}, required: true,
				doc: "Complete handles the callback and produces the result inside the city transaction.", stub: "return Result{}, errors.New(\"not decided yet\")"})
		default:
			contracts = append(contracts,
				contract{name: "Poll", params: []param{ctxParam, servicesParam, p("state", "State")}, results: []string{"factory.PollOutcome[Result]", "error"}, required: true,
					doc: "Poll observes the outside work and returns its outcome.", stub: "return factory.PollOutcome[Result]{}, errors.New(\"not decided yet\")"},
				contract{name: "OnPollDone", params: []param{ctxParam, envParam, p("state", "State"), p("result", "Result")}, results: []string{"error"},
					doc: "OnPollDone commits domain updates atomically when Poll returns PollDone.", stub: "return nil"},
			)
		}
		if feature.hasDispatch() {
			contracts = append(contracts, transient())
		}
		if feature.Review != nil {
			params := []param{ctxParam, envParam, p("state", "State"), p("result", "Result")}
			contracts = append(contracts, contract{name: "Apply", params: params, results: []string{"error"}, required: true,
				doc: "Apply commits the reviewed result in the city transaction.", stub: undecided})
			if feature.Routes.Discard != "" {
				contracts = append(contracts, contract{name: "Discard", params: params, results: []string{"error"},
					doc: "Discard handles a rejected result in the city transaction.", stub: "return nil"})
			}
		}
		return kinds, contracts
	case "schedule":
		var task contract
		switch feature.Task {
		case "run":
			task = contract{name: "Run", params: []param{ctxParam, envParam, p("tick", "factory.Tick")}, results: []string{"error"}, required: true,
				doc: "Run makes the scheduled change for one city or region inside its scoped transaction.", stub: undecided}
		case "ensure":
			task = contract{name: "Ensure", params: []param{ctxParam, servicesParam, p("tick", "factory.Tick")}, results: []string{"error"}, required: true,
				doc: "Ensure calls factory.Ensure to create or verify the outside definition. Its read receives the definition being checked, including during audit recovery.", stub: undecided}
		case "sweep":
			return []kind{{"Item", "Item is the current row selected for reconciliation."}}, []contract{
				{name: "Select", params: []param{p("tick", "factory.Tick")}, results: []string{"store.Filter[Item]"}, required: true,
					doc: "Select returns the typed candidate predicate for this sweep invocation.", stub: "return store.Filter[Item]{}"},
				{name: "Reconcile", params: []param{ctxParam, envParam, p("item", "Item"), p("tick", "factory.Tick")}, results: []string{"error"}, required: true,
					doc: "Reconcile changes one current, locked item in its own transaction.", stub: undecided},
			}
		case "poll":
			return []kind{{"Item", "Item is the selected local row."}, {"Observation", "Observation is the outside service's answer for one selected row."}}, []contract{
				{name: "Select", params: []param{p("tick", "factory.Tick")}, results: []string{"store.Filter[Item]"}, required: true,
					doc: "Select returns the typed candidate predicate for this poll invocation.", stub: "return store.Filter[Item]{}"},
				{name: "Observe", params: []param{ctxParam, servicesParam, p("item", "Item"), p("tick", "factory.Tick")}, results: []string{"Observation", "error"}, required: true,
					doc: "Observe reads the selected item's current state from an outside service, without holding a database transaction.", stub: "return Observation{}, errors.New(\"not decided yet\")"},
				{name: "Reconcile", params: []param{ctxParam, envParam, p("item", "Item"), p("observation", "Observation"), p("tick", "factory.Tick")}, results: []string{"error"}, required: true,
					doc: "Reconcile applies an observation only when the selected row's generation and version are still current.", stub: undecided},
				transient(),
			}
		case "refresh":
			return []kind{{"Observation", "Observation is one item from an outside source page."}}, []contract{
				{name: "Fetch", params: []param{ctxParam, servicesParam, p("tick", "factory.Tick"), p("page", "factory.PageRequest")}, results: []string{"factory.Page[Observation]", "error"}, required: true,
					doc: "Fetch reads one bounded page from an outside source and returns its continuation cursor.", stub: "return factory.Page[Observation]{}, errors.New(\"not decided yet\")"},
				{name: "Reconcile", params: []param{ctxParam, envParam, p("observation", "Observation"), p("tick", "factory.Tick")}, results: []string{"error"}, required: true,
					doc: "Reconcile applies one outside item in its own scoped transaction.", stub: undecided},
				transient(),
			}
		}
		if len(feature.Calls) != 0 {
			return nil, []contract{task, transient()}
		}
		return nil, []contract{task}
	case "consumer":
		identity := contract{name: "Identify", params: []param{p("event", "Event")}, results: []string{"string"}, required: true,
			doc: "Identify returns the id that recognises a message delivered again, so each message is handled once.", stub: `return ""`}
		if feature.Mode == "latest" {
			identity = contract{name: "Stamp", params: []param{p("event", "Event")}, results: []string{"string", "time.Time"}, required: true,
				doc: "Stamp returns the entity key and producer timestamp. Only strictly newer timestamps reach Handle.", stub: `return "", time.Time{}`}
		}
		handle := contract{name: "Handle", params: []param{ctxParam, envParam, p("event", "Event")}, results: []string{"error"}, required: true,
			doc: "Handle makes the change one message asks for, inside the transaction of the message's tenant. The message is acknowledged when the change commits.", stub: undecided}
		if feature.File != nil {
			handle.params = append(handle.params, p("rows", "[][]string"))
			handle.doc = "Handle imports the decoded CSV rows in the tenant's write transaction."
		}
		return []kind{{"Event", "Event is the body of one message."}}, feature.withTenant(identity, handle, poison(), transient())
	case "projection":
		return []kind{{"Event", "Event is the body of one message."}, {"View", "View is the read model of one key."}}, feature.withTenant(
			contract{name: "Order", params: []param{p("event", "Event")}, results: []string{"string", "int64"}, required: true,
				doc: "Order returns the key of the view the event changes, and the event's sequence for that key, from 1.", stub: `return "", 0`},
			contract{name: "Project", params: []param{p("view", "View"), p("event", "Event")}, results: []string{"View", "error"}, required: true,
				doc: "Project returns the view after one event. The build applies each event once, in order of its sequence.", stub: "return view, nil"},
			poison(),
		)
	case "saga":
		kinds := []kind{{"Input", "Input is the request: its JSON body, and its path and query parameters (tags path:\"name\" and query:\"name\")."},
			{"State", "State is what the saga's steps know and remember. It is stored after each step."}, {"Output", "Output is the answer."}}
		begin := contract{name: "Begin", params: []param{callerParam, inputParam}, results: []string{"State"}, required: true,
			doc: "Begin returns the saga's first state.", stub: "return State{}"}
		if feature.beginRead {
			begin = contract{name: "Begin", params: []param{ctxParam, envParam, inputParam}, results: []string{"State", "error"}, required: true,
				doc: "Begin loads the first state in a read-only transaction for a new saga.", stub: "return State{}, errors.New(\"not decided yet\")"}
		}
		list := []contract{
			{name: "Validate", params: []param{inputParam}, results: []string{"error"}, required: true,
				doc: "Validate returns a platform.FieldError for the first wrong argument. The build answers 400.", stub: "return nil"},
			{name: "Authorize", params: []param{callerParam, inputParam}, results: []string{"error"}, required: true,
				doc: "Authorize returns factory.Forbidden when the caller may not do this. The build answers 403.", stub: "return nil"},
			{name: "Same", params: []param{inputParam}, results: []string{"any"}, required: true,
				doc: "Same identifies equivalent requests from the same principal. An equivalent repeat returns the stored answer. A different request gets 422, and a different principal gets 409.", stub: "return input"},
			begin,
		}
		for _, step := range feature.Steps {
			name := "Step" + pascal(step.Name)
			list = append(list, contract{name: name, params: []param{ctxParam, servicesParam, p("key", "string"), p("state", "*State")}, results: []string{"error"}, required: true,
				doc: fmt.Sprintf("%s is the step %q. Give key to the other service as the call's idempotency key. Write what later steps need into state.", name, step.Name), stub: undecided})
			if step.Undo {
				list = append(list, contract{name: "Undo" + pascal(step.Name), params: []param{ctxParam, servicesParam, p("key", "string"), p("state", "State")}, results: []string{"error"}, required: true,
					doc: fmt.Sprintf("Undo%s undoes the step %q when a later step fails. key is the step's key.", pascal(step.Name), step.Name), stub: undecided})
			}
		}
		list = append(list,
			contract{name: "Finish", params: []param{ctxParam, envParam, p("id", "string"), p("state", "State")}, results: []string{"Output", "error"}, required: true,
				doc: "Finish writes the result after the last step, in one transaction, and returns the answer. id is the saga's id. An error undoes every step.", stub: "return Output{}, errors.New(\"not decided yet\")"},
			transient())
		return kinds, list
	}
	// HTTP.
	kinds := []kind{{"Input", "Input is the request: its JSON body, and its path and query parameters (tags path:\"name\" and query:\"name\")."}}
	if feature.Work == "list" {
		kinds = append(kinds, kind{"Output", "Output is one item in the page."})
	} else if feature.Work != "process" {
		kinds = append(kinds, kind{"Output", "Output is the answer."})
	}
	authorize := contract{name: "Authorize", params: []param{callerParam, inputParam}, results: []string{"error"}, required: true,
		doc: "Authorize returns factory.Forbidden when the caller may not do this. The build answers 403.", stub: "return nil"}
	if feature.Resource != nil {
		kinds = append(kinds, kind{"Resource", "Resource is the stored " + feature.Resource.describe() + " the request acts on."})
		authorize = contract{name: "Authorize", params: []param{callerParam, resourceParam, inputParam}, results: []string{"error"}, required: true,
			doc: "Authorize returns factory.Forbidden when the caller may not do this to this resource. The build answers 403. Another tenant's resource is never found: 404.", stub: "return nil"}
	}
	list := []contract{
		{name: "Validate", params: []param{inputParam}, results: []string{"error"}, required: true,
			doc: "Validate returns a platform.FieldError for the first wrong argument. The build answers 400.", stub: "return nil"},
	}
	if feature.Restrict {
		list = append(list, contract{name: "Restrict", params: []param{p("flags", "factory.Flags"), inputParam}, results: []string{"error"}, required: true,
			doc: "Restrict returns a platform.FieldError for an argument disallowed by the city's flags. The build answers 400.", stub: "return nil"})
	}
	list = append(list, authorize, contract{
		name: "CheckAccess", params: []param{ctxParam, p("env", "factory.ReadEnv"), callerParam, p("req", "factory.AccessRequest")},
		results: []string{"factory.AccessDecision", "error"}, required: feature.Access == "contextual",
		doc: "CheckAccess evaluates live contextual authorization against current database state.", stub: "return factory.AccessDecision{Allowed: true}, nil",
	})
	if feature.Request != nil && feature.Request.Format != "json" {
		list = append(list, contract{name: "Parse", params: []param{p("file", "factory.File"), p("input", "*Input")}, results: []string{"error"}, required: true,
			doc: "Parse turns the bounded upload into input fields before Validate and outside the transaction.", stub: "return nil"})
	}
	if feature.Response != nil && feature.Response.Format == "file" {
		list = append(list, contract{name: "Format", params: []param{p("output", "Output")}, results: []string{"factory.Download", "error"}, required: true,
			doc: "Format turns Output into a bounded downloadable file after the transaction commits.", stub: "return factory.Download{}, nil"})
	}
	if feature.Idempotent {
		list = append(list, contract{name: "Same", params: []param{inputParam}, results: []string{"any"}, required: true,
			doc: "Same identifies equivalent requests from the same principal. An equivalent repeat returns the stored answer. A different request gets 422, and a different principal gets 409.", stub: "return input"})
	}
	withResource := func(params ...param) []param {
		if feature.Resource == nil {
			return params
		}
		return append([]param{params[0], params[1], resourceParam}, params[2:]...)
	}
	switch feature.Work {
	case "list":
		kinds = append(kinds, kind{"Row", "Row is the model of the table selected by list.row."})
		list = append(list,
			contract{name: "Filter", params: []param{callerParam, inputParam}, results: []string{"store.Filter[Row]"}, required: true,
				doc: "Filter selects the rows for the caller's request within the city.", stub: "return store.All[Row]()"},
			contract{name: "Show", params: []param{p("row", "Row")}, results: []string{"Output"}, required: true,
				doc: "Show returns the public fields of one row.", stub: "return Output{}"})
	case "apply":
		list = append(list, contract{name: "Apply", params: []param{ctxParam, envParam, resourceParam, inputParam}, results: []string{"Resource", "Output", "error"}, required: true,
			doc: "Apply returns the resource after the change, and the answer. The build checks If-Match first (412 when stale) and writes the resource with its version.", stub: "return resource, Output{}, errors.New(\"not decided yet\")"})
	case "claim":
		list = append(list, contract{name: "Claim", params: []param{ctxParam, envParam, resourceParam, inputParam}, results: []string{"Resource", "Output", "error"}, required: true,
			doc: "Claim takes what one request may take from the shared resource, and returns the resource after it, and the answer. The build holds the resource's lock, so two requests never take the same thing.", stub: "return resource, Output{}, errors.New(\"not decided yet\")"})
	case "process":
		doc := "Process does one accepted item of work in the background, in one transaction. The build answers 202 when it accepts the item, and 503 when the buffer is full."
		if feature.Tracked != nil {
			doc = "Process commits its effects, succeeded status and River job completion in one transaction. Use factory.OperationID(ctx) for the stable identity."
		}
		if feature.Fanout == "tenants" {
			doc = "Process runs once per enabled city in a separate city transaction."
		}
		results := []string{"error"}
		if feature.processResult {
			kinds = append(kinds, kind{"Result", "Result is the public JSON payload of a succeeded operation."})
			results = []string{"Result", "error"}
		}
		list = append(list, contract{name: "Process", params: []param{ctxParam, envParam, inputParam}, results: results, required: true,
			doc: doc, stub: undecided})
	case "ask":
		list = append(list, contract{name: "Ask", params: []param{ctxParam, servicesParam, inputParam}, results: []string{"Output", "error"}, required: true,
			doc: "Ask forwards the request to an outside service without opening a transaction.", stub: "return Output{}, errors.New(\"not decided yet\")"})
	default:
		list = append(list, contract{name: "Steps", params: withResource(ctxParam, envParam, inputParam), results: []string{"Output", "error"}, required: true,
			doc: "Steps does the work in one transaction, and returns the answer. Everything it writes commits together, or none of it.", stub: "return Output{}, errors.New(\"not decided yet\")"})
	}
	if len(feature.fileBuckets) != 0 {
		list = append(list, contract{name: "ReadFiles", params: []param{ctxParam, p("files", "platform.ReadFiles"), inputParam, p("output", "*Output")}, results: []string{"error"}, required: true,
			doc: "ReadFiles completes the answer using the declared buckets after Steps commits.", stub: undecided})
	}
	if feature.Optional {
		list = append(list, contract{name: "Optional", params: withResource(ctxParam, servicesParam, inputParam, p("output", "*Output")), results: []string{"error"}, required: true,
			doc: "Optional adds the parts of the answer the feature can live without. When it fails, the build answers without them, with \"degraded\": true.", stub: "return nil"})
	}
	list = append(list, transient())
	return kinds, list
}

// Ingress selects queue or push delivery for a consumer or projection.
type Ingress struct {
	Kind     string `json:"kind"`
	Route    string `json:"route"`
	Protocol string `json:"protocol"`
}

// fieldsByKind lists the settings a declaration may supply, even when their values are empty.
var fieldsByKind = map[string][]string{
	"http":       {"kind", "route", "roles", "status", "resource", "readonly", "scan", "flags", "restrict", "work", "list", "cache", "isolation", "retries", "idempotent", "optional", "allowance", "capacity", "tracked", "fanout", "calls", "auth", "tenant", "permission", "shared", "environments", "regionSwitch", "request", "response", "files", "publish", "audit", "replay", "replay.sink", "replay.maxItems", "replay.maxAge"},
	"saga":       {"kind", "route", "roles", "status", "idempotent", "allowance", "deadline", "steps", "calls", "auth", "tenant", "permission", "shared", "environments", "regionSwitch", "publish", "audit"},
	"consumer":   {"kind", "topic", "ingress", "flags", "attempts", "mode", "concurrency", "calls", "tenant", "shared", "regionSwitch", "skipMissingQueue", "publish", "audit", "files", "file", "exclusive"},
	"projection": {"kind", "topic", "ingress", "attempts", "concurrency", "view", "tenant", "shared", "regionSwitch", "skipMissingQueue", "publish", "audit"},
	"schedule":   {"kind", "trigger", "cron", "interval", "scope", "task", "lock", "deadline", "calls", "flags", "shared", "regionSwitch", "source", "pageSize", "age", "publish", "audit"},
	"flow":       {"kind", "routes", "routes.submit", "routes.status", "routes.callback", "routes.apply", "routes.discard", "completion", "completion.mode", "completion.topic", "attempts", "callbackAuth", "callbackAuth.kind", "callbackAuth.partner", "callbackAuth.maxSkew", "callbackFile", "callbackFile.bucket", "callbackFile.maxBytes", "callbackFile.types", "maxAge", "dispatch", "retain", "stateVersion", "guard", "guard.row", "guard.param", "guard.from", "guard.columns", "review", "review.maxAge", "review.distinctApprover", "review.denyAgents", "roles", "allowance", "calls", "auth", "tenant", "permission", "shared", "environments", "regionSwitch", "flags", "publish", "audit"},
}
