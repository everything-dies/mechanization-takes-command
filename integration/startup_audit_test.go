package integration

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	seedtarifftemplates "github.com/fernandocamargo/contracts-experiment/service-contracts/features/seed-tariff-templates"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	experimentation "github.com/fernandocamargo/contracts-experiment/service-contracts/services/experimentation/client"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

const startupEnsureFeature = "ensure-pilot-layers"
const startupEnsureAction = "pilot-layer.ensured"

type startupAuditConfig bool

func (enabled startupAuditConfig) FeatureEnabled(string) bool { return bool(enabled) }

type pilotLayerOutside struct {
	mutex                  sync.Mutex
	layers                 map[string]experimentation.PilotLayer
	created, read          []string
	createError, readError error
	beforeCreate           func(context.Context) error
}

func (outside *pilotLayerOutside) create(ctx context.Context, layer experimentation.PilotLayer) error {
	if outside.beforeCreate != nil {
		if err := outside.beforeCreate(ctx); err != nil {
			return err
		}
	}
	outside.mutex.Lock()
	defer outside.mutex.Unlock()
	outside.created = append(outside.created, layer.ID)
	if outside.createError != nil {
		return outside.createError
	}
	if _, exists := outside.layers[layer.ID]; exists {
		return platform.ErrConflict
	}
	outside.layers[layer.ID] = layer
	return nil
}

func (outside *pilotLayerOutside) lookup(_ context.Context, wanted experimentation.PilotLayer) (experimentation.PilotLayer, error) {
	outside.mutex.Lock()
	defer outside.mutex.Unlock()
	outside.read = append(outside.read, wanted.ID)
	if outside.readError != nil {
		return experimentation.PilotLayer{}, outside.readError
	}
	if layer, exists := outside.layers[wanted.ID]; exists {
		return layer, nil
	}
	return experimentation.PilotLayer{}, platform.ErrNotFound
}

func (outside *pilotLayerOutside) mount(wanted experimentation.PilotLayer, required ...string) app.Mount {
	return func(runtime *factory.Runtime, service *factory.Service, _ app.Services) error {
		return factory.RegisterSchedule(runtime, service, factory.ScheduleTask{
			Name: startupEnsureFeature, Task: "ensure", Trigger: "startup", Scope: "region", Deadline: 10 * time.Second,
			RegionSwitch: true, Requires: required, AuditSettings: factory.AuditSettings{Action: startupEnsureAction},
			Ensure: func(ctx context.Context, _ factory.Tick) error {
				return factory.Ensure(ctx, wanted, outside.create, outside.lookup, func(actual, desired experimentation.PilotLayer) bool {
					return actual == desired
				})
			},
		})
	}
}

func startupAuditDependencies(pool *pgxpool.Pool) platform.Dependencies {
	deployment := platform.Deployment{Region: "west"}
	return platform.Dependencies{Deployment: deployment, Clock: fake.NewClock(), Config: startupAuditConfig(true),
		Store: postgres.New(pool), Tenants: postgres.NewTenants(pool, deployment), Logger: &fake.Logger{}}
}

func buildStartupAudit(test *testing.T, deps platform.Dependencies, mounts ...app.Mount) factory.Service {
	test.Helper()
	service, err := factory.BuildWithServices(deps, app.Services{}, mounts...)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	return service
}

func expectStartupResult(test *testing.T, service factory.Service, want error) {
	test.Helper()
	if err := service.Start(test.Context()); !errors.Is(err, want) {
		test.Fatalf("startup error = %v, want %v", err, want)
	}
}

type startupAuditOutcome struct {
	hash, outcome string
}

func expectStartupAudit(test *testing.T, pool *pgxpool.Pool, want ...startupAuditOutcome) {
	test.Helper()
	rows, err := storetest.Admin(test, pool).Query(test.Context(), `
		SELECT intent.definition_hash, intent.outcome, intent.state, intent.closed_at IS NOT NULL,
		       intent.region, message.region, message.body->>'action', message.body->'detail'->>'outcome'
		FROM public.ensure_intents AS intent FULL JOIN
		     (SELECT region, body FROM public.outbox_messages WHERE topic = 'audit' AND body->>'feature' = $1) AS message
		ON message.body->>'subject' = intent.definition_hash AND message.region = intent.region
		ORDER BY intent.outcome`, startupEnsureFeature)
	if err != nil {
		test.Fatal(err)
	}
	defer rows.Close()
	slices.SortFunc(want, func(left, right startupAuditOutcome) int {
		return strings.Compare(left.outcome, right.outcome)
	})
	var got []startupAuditOutcome
	for rows.Next() {
		var result startupAuditOutcome
		var state, region, messageRegion, action, detail string
		var closed bool
		if err := rows.Scan(&result.hash, &result.outcome, &state, &closed, &region, &messageRegion, &action, &detail); err != nil {
			test.Fatalf("unpaired intent or audit record: %v", err)
		}
		if len(result.hash) != 64 || state != "closed" || !closed || region != "west" || messageRegion != region ||
			action != startupEnsureAction || detail != result.outcome {
			test.Errorf("intent/audit = %+v state=%q closed=%t region=%q/%q action=%q detail=%q",
				result, state, closed, region, messageRegion, action, detail)
		}
		got = append(got, result)
	}
	if err := rows.Err(); err != nil {
		test.Fatal(err)
	}
	for index := range want {
		if want[index].hash == "" && index < len(got) {
			want[index].hash = got[index].hash
		}
	}
	if !slices.Equal(got, want) {
		test.Fatalf("intent/audit outcomes = %+v, want %+v", got, want)
	}
}

func expectOpenStartupIntent(test *testing.T, store platform.Store) platform.EnsureIntent {
	test.Helper()
	intents, err := store.(platform.EnsureIntentStore).OpenEnsureIntents(test.Context(), "west")
	if err != nil || len(intents) != 1 {
		test.Fatalf("open west intents = %+v, error %v, want one intent", intents, err)
	}
	return intents[0]
}

type startupTransactionStore struct {
	*postgres.Store
	beforeCommit func(context.Context, platform.TxOptions) error
}

type startupBeforeCallStore struct {
	*postgres.Store
	crash error
}

func (store startupBeforeCallStore) SaveEnsureIntent(ctx context.Context, intent platform.EnsureIntent) error {
	if err := store.Store.SaveEnsureIntent(ctx, intent); err != nil {
		return err
	}
	return store.crash
}

func (store startupTransactionStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		if err := work(tx); err != nil {
			return err
		}
		return store.beforeCommit(ctx, options)
	})
}

func TestStartupReconcilesAfterAuditRollback(test *testing.T) {
	pool := storetest.New(test)
	deps := startupAuditDependencies(pool)
	database := deps.Store.(*postgres.Store)
	crash := errors.New("stop before audit commit")
	deps.Store = startupTransactionStore{database, func(context.Context, platform.TxOptions) error { return crash }}
	outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}}
	wanted := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1", Name: "Central pilot"}
	mount := outside.mount(wanted)
	expectStartupResult(test, buildStartupAudit(test, deps, mount), crash)
	intent := expectOpenStartupIntent(test, database)
	hash := factory.Fingerprint(struct {
		Feature string
		Desired any
	}{startupEnsureFeature, map[string]any{"id": wanted.ID, "revision": wanted.Revision, "name": wanted.Name}})
	if intent.DefinitionHash != hash {
		test.Fatalf("definition hash = %s, want %s from the feature and the sorted definition", intent.DefinitionHash, hash)
	}
	expectFlowAuditCount(test, storetest.Admin(test, pool), 0)
	if got := outside.layers[wanted.ID]; got != wanted {
		test.Fatalf("outside definition after rollback = %+v, want %+v", got, wanted)
	}

	deps.Store = database
	expectStartupResult(test, buildStartupAudit(test, deps, mount), nil)
	expectStartupAudit(test, pool, startupAuditOutcome{intent.DefinitionHash, "reconciled"})
	if !slices.Equal(outside.created, []string{wanted.ID, wanted.ID}) || !slices.Equal(outside.read, []string{wanted.ID, wanted.ID}) {
		test.Fatalf("outside create/read calls = %v/%v, want two creates and two reads for %s", outside.created, outside.read, wanted.ID)
	}
}

func TestStartupEnsureRecoversIdenticalCityDefinitions(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.tenants (id, name, region)
		VALUES ('lisbon', 'Lisbon', 'west'), ('porto', 'Porto', 'west')`)
	deps := startupAuditDependencies(pool)
	database := deps.Store.(*postgres.Store)
	crash := errors.New("stop before Porto audit commit")
	deps.Store = startupTransactionStore{database, func(_ context.Context, options platform.TxOptions) error {
		if options.Tenant == "porto" {
			return crash
		}
		return nil
	}}
	cities := map[string]*pilotLayerOutside{
		"lisbon": {layers: map[string]experimentation.PilotLayer{}},
		"porto":  {layers: map[string]experimentation.PilotLayer{}},
	}
	wanted := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1"}
	mount := func(runtime *factory.Runtime, service *factory.Service, _ app.Services) error {
		return factory.RegisterSchedule(runtime, service, factory.ScheduleTask{
			Name: startupEnsureFeature, Task: "ensure", Trigger: "startup", Scope: "tenant", Deadline: 10 * time.Second,
			RegionSwitch: true, AuditSettings: factory.AuditSettings{Action: startupEnsureAction},
			Ensure: func(ctx context.Context, tick factory.Tick) error {
				outside := cities[tick.Tenant]
				if outside == nil {
					return errors.New("missing city on ensure tick")
				}
				return factory.Ensure(ctx, wanted, outside.create, outside.lookup, func(a, b experimentation.PilotLayer) bool { return a == b })
			},
		})
	}
	expectStartupResult(test, buildStartupAudit(test, deps, mount), crash)
	intent := expectOpenStartupIntent(test, database)
	if intent.Tenant != "porto" {
		test.Fatalf("open intent tenant = %q, want porto", intent.Tenant)
	}
	deps.Store, deps.Config = database, startupAuditConfig(false)
	expectStartupResult(test, buildStartupAudit(test, deps, mount), nil)
	if len(cities["lisbon"].read) != 0 || !slices.Equal(cities["porto"].read, []string{wanted.ID}) {
		test.Fatal("only Porto should have been read during recovery")
	}
	admin := storetest.Admin(test, pool)
	expectFlowAuditCount(test, admin, 2)
	for city, outcome := range map[string]string{"lisbon": "accepted", "porto": "reconciled"} {
		var count int
		err := admin.QueryRow(test.Context(), `SELECT count(*) FROM public.ensure_intents i
			JOIN public.outbox_messages m ON m.tenant = i.tenant AND m.region = i.region
			WHERE i.tenant = $1 AND i.definition_hash = $2 AND i.state = 'closed' AND i.outcome = $3
			AND m.topic = 'audit' AND m.body->>'tenant' = i.tenant AND m.body->>'subject' = i.definition_hash
			AND m.body->'detail'->>'outcome' = i.outcome`, city, intent.DefinitionHash, outcome).Scan(&count)
		if err != nil || count != 1 {
			test.Fatalf("%s intent and audit count = %d, error %v, want one %s", city, count, err, outcome)
		}
	}
}

func TestStartupEnsureReopensNegativeOutcome(test *testing.T) {
	for _, scenario := range []struct{ prior, next string }{
		{"refused", "accepted"}, {"unconfirmed", "same"},
		{"refused", "reconciled"}, {"unconfirmed", "reconciled"},
	} {
		test.Run(scenario.prior+"-to-"+scenario.next, func(test *testing.T) {
			pool := storetest.New(test)
			admin := storetest.Admin(test, pool)
			deps := startupAuditDependencies(pool)
			database := deps.Store.(*postgres.Store)
			wanted := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1"}
			outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}}
			mount := outside.mount(wanted)
			if scenario.prior == "refused" {
				outside.createError = platform.ErrRejected
				expectStartupResult(test, buildStartupAudit(test, deps, mount), platform.ErrRejected)
			} else {
				outside.createError = platform.ErrTimeout
				expectStartupResult(test, buildStartupAudit(test, deps, mount), platform.ErrTimeout)
				outside.layers[wanted.ID] = experimentation.PilotLayer{ID: wanted.ID, Revision: "other"}
				deps.Config = startupAuditConfig(false)
				expectStartupResult(test, buildStartupAudit(test, deps, mount), nil)
			}
			expectStartupAudit(test, pool, startupAuditOutcome{outcome: scenario.prior})
			delete(outside.layers, wanted.ID)
			if scenario.next == "same" {
				outside.layers[wanted.ID] = wanted
			}
			outside.createError = nil
			outside.beforeCreate = func(context.Context) error {
				expectOpenStartupIntent(test, database)
				return nil
			}
			deps.Config = startupAuditConfig(true)
			if scenario.next == "reconciled" {
				crash := errors.New("stop after outside acceptance")
				deps.Store = startupTransactionStore{database, func(context.Context, platform.TxOptions) error { return crash }}
				expectStartupResult(test, buildStartupAudit(test, deps, mount), crash)
				expectOpenStartupIntent(test, database)
				expectFlowAuditCount(test, admin, 1)
				deps.Store, deps.Config = database, startupAuditConfig(false)
			}
			expectStartupResult(test, buildStartupAudit(test, deps, mount), nil)
			expectStartupAuditTransition(test, admin, scenario.prior, scenario.next)
		})
	}
}

func expectStartupAuditTransition(test *testing.T, admin *pgxpool.Pool, prior, next string) {
	test.Helper()
	expectFlowAuditCount(test, admin, 2)
	var previous, fresh int
	err := admin.QueryRow(test.Context(), `SELECT
		count(*) FILTER (WHERE m.body->'detail'->>'outcome' = $1),
		count(*) FILTER (WHERE m.body->'detail'->>'outcome' = $2)
		FROM public.ensure_intents i JOIN public.outbox_messages m ON m.body->>'subject' = i.definition_hash
		WHERE i.state = 'closed' AND i.outcome = $2 AND i.tenant = '' AND m.topic = 'audit'`,
		prior, next).Scan(&previous, &fresh)
	if err != nil || previous != 1 || fresh != 1 {
		test.Fatalf("%s audits = %d, %s audits = %d, error %v, want one of each", prior, previous, next, fresh, err)
	}
}

func TestStartupReplacesMissingIntent(test *testing.T) {
	for _, changed := range []bool{false, true} {
		name := "same definition"
		if changed {
			name = "new definition"
		}
		test.Run(name, func(test *testing.T) {
			pool := storetest.New(test)
			deps := startupAuditDependencies(pool)
			old := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1", Name: "Central pilot"}
			wanted := old
			if changed {
				wanted = experimentation.PilotLayer{ID: "riverside-pilot", Revision: "v2", Name: "Riverside pilot"}
			}
			outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}}
			database := deps.Store.(*postgres.Store)
			crash := errors.New("stop before outside call")
			deps.Store = startupBeforeCallStore{database, crash}
			expectStartupResult(test, buildStartupAudit(test, deps, outside.mount(old)), crash)
			intent := expectOpenStartupIntent(test, deps.Store)
			if len(outside.created) != 0 {
				test.Fatalf("create calls before restart = %v, want none", outside.created)
			}

			delivery := make(chan platform.Outbound, 1)
			deps.Store, deps.Deliveries = database, database
			deps.Intervals = map[string]time.Duration{"retainSent": 24 * time.Hour, "alertAfter": time.Hour, "alertEvery": time.Hour}
			deps.Jobs = postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
			deps.Sinks = resendSinks{"audit": relaySink(func(ctx context.Context, message platform.Outbound, _ platform.Delivery) error {
				select {
				case delivery <- message:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})}
			expectStartupResult(test, buildStartupAudit(test, deps, outside.mount(wanted), func(_ *factory.Runtime, service *factory.Service, _ app.Services) error {
				mountFlowAuditSink(service)
				return nil
			}), nil)
			ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
			defer cancel()
			got := waitRelayEvent(test, ctx, delivery)
			if got.Topic != "audit" || got.Region != "west" {
				test.Fatalf("delivered audit = %+v, want west audit", got)
			}
			hash := intent.DefinitionHash
			if changed {
				hash = ""
			}
			expectStartupAudit(test, pool, startupAuditOutcome{hash, "accepted"})
			if !maps.Equal(outside.layers, map[string]experimentation.PilotLayer{wanted.ID: wanted}) ||
				!slices.Equal(outside.read, []string{old.ID}) || !slices.Equal(outside.created, []string{wanted.ID}) {
				test.Fatalf("outside definitions/reads/creates = %v/%v/%v, want only %+v, read %s and create %s",
					outside.layers, outside.read, outside.created, wanted, old.ID, wanted.ID)
			}
		})
	}
}

func TestStartupReconcilesWithSwitchOff(test *testing.T) {
	for _, scenario := range []string{"reconciled", "new definition", "unconfirmed", "unavailable", "missing handle"} {
		test.Run(scenario, func(test *testing.T) {
			pool := storetest.New(test)
			deps := startupAuditDependencies(pool)
			wanted := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1", Name: "Central pilot"}
			failure := platform.ErrUnavailable
			if scenario == "unavailable" {
				failure = platform.ErrTimeout
			}
			outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}, createError: failure}
			expectStartupResult(test, buildStartupAudit(test, deps, outside.mount(wanted)), failure)
			intent := expectOpenStartupIntent(test, deps.Store)
			outside.layers[wanted.ID] = wanted
			outside.createError = nil
			outside.created = nil
			deps.Config = startupAuditConfig(false)
			mount := outside.mount(wanted)
			switch scenario {
			case "new definition":
				mount = outside.mount(experimentation.PilotLayer{ID: "riverside-pilot", Revision: "v2", Name: "Riverside pilot"})
			case "unconfirmed":
				outside.layers[wanted.ID] = experimentation.PilotLayer{ID: wanted.ID, Revision: "operator-edit", Name: wanted.Name}
			case "unavailable":
				outside.readError = platform.ErrUnavailable
			case "missing handle":
				mount = outside.mount(wanted, "experimentation")
			}
			expectStartupResult(test, buildStartupAudit(test, deps, mount), nil)
			if len(outside.created) != 0 {
				test.Fatalf("disabled startup wrote pilot layers %v", outside.created)
			}
			switch scenario {
			case "reconciled", "unconfirmed":
				expectStartupAudit(test, pool, startupAuditOutcome{intent.DefinitionHash, scenario})
				return
			case "new definition":
				expectStartupAudit(test, pool, startupAuditOutcome{intent.DefinitionHash, "reconciled"})
				return
			}
			stillOpen := expectOpenStartupIntent(test, deps.Store)
			if stillOpen.DefinitionHash != intent.DefinitionHash {
				test.Fatalf("open hash = %s, want %s", stillOpen.DefinitionHash, intent.DefinitionHash)
			}
			expectFlowAuditCount(test, storetest.Admin(test, pool), 0)
			logs := deps.Logger.(*fake.Logger).Lines
			if !slices.ContainsFunc(logs, func(line fake.Line) bool {
				return line.Event == "schedule.ensure.reconcile" && line.Fields["feature"] == startupEnsureFeature && line.Fields["error"] != ""
			}) {
				test.Fatalf("logs = %+v, want reconciliation error", logs)
			}
		})
	}
}

func TestStartupEnsureAuditRequiresRegion(test *testing.T) {
	deps := startupAuditDependencies(storetest.New(test))
	deps.Region = ""
	outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}}
	err := buildStartupAudit(test, deps, outside.mount(experimentation.PilotLayer{ID: "central-pilot"})).Start(test.Context())
	if err == nil || !strings.Contains(err.Error(), "requires a region and ensure intent store") || len(outside.created) != 0 {
		test.Fatalf("start without a region = %v with outside writes %v, want the missing region and no write", err, outside.created)
	}
}

func TestStartupEnsureAuditsDistinctDefinitions(test *testing.T) {
	pool := storetest.New(test)
	deps := startupAuditDependencies(pool)
	first := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1", Name: "Central pilot"}
	second := experimentation.PilotLayer{ID: "riverside-pilot", Revision: "v2", Name: "Riverside pilot"}
	outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{second.ID: second}}
	for _, wanted := range []experimentation.PilotLayer{first, first, second} {
		expectStartupResult(test, buildStartupAudit(test, deps, outside.mount(wanted)), nil)
	}
	expectStartupAudit(test, pool, startupAuditOutcome{outcome: "accepted"}, startupAuditOutcome{outcome: "same"})
	drift := second
	drift.Revision = "v3"
	expectStartupResult(test, buildStartupAudit(test, deps, outside.mount(drift)), platform.ErrConflict)
	refused := experimentation.PilotLayer{ID: "market-pilot", Revision: "v1", Name: "Market pilot"}
	outside.createError = platform.ErrRejected
	expectStartupResult(test, buildStartupAudit(test, deps, outside.mount(refused)), platform.ErrRejected)
	expectStartupAudit(test, pool, startupAuditOutcome{outcome: "accepted"}, startupAuditOutcome{outcome: "same"},
		startupAuditOutcome{outcome: "refused"}, startupAuditOutcome{outcome: "refused"})
	if !slices.Equal(outside.created, []string{first.ID, first.ID, second.ID, drift.ID, refused.ID}) {
		test.Fatalf("outside create calls = %v, want one call per start", outside.created)
	}
}

func pauseStartupCreate(entered chan<- struct{}, release <-chan struct{}) func(context.Context) error {
	return func(ctx context.Context) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func TestConcurrentStartupEnsurePublishesOnce(test *testing.T) {
	pool := storetest.New(test)
	deps := startupAuditDependencies(pool)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}, beforeCreate: pauseStartupCreate(entered, release)}
	wanted := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1", Name: "Central pilot"}
	ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for range 2 {
		service := buildStartupAudit(test, deps, outside.mount(wanted))
		go func() { results <- service.Start(ctx) }()
		waitRelayEvent(test, ctx, entered)
	}
	close(release)
	for range 2 {
		if err := waitRelayEvent(test, ctx, results); err != nil {
			test.Fatalf("concurrent startup = %v, want success", err)
		}
	}
	var outcome string
	err := storetest.Admin(test, pool).QueryRow(ctx, "SELECT outcome FROM public.ensure_intents").Scan(&outcome)
	if err != nil || (outcome != "accepted" && outcome != "same") {
		test.Fatalf("concurrent ensure outcome = %q, error %v, want accepted or same", outcome, err)
	}
	expectStartupAudit(test, pool, startupAuditOutcome{outcome: outcome})
}

func TestConcurrentStartupEnsureRefusalAndAcceptance(test *testing.T) {
	crash := errors.New("stop before acceptance audit commit")
	for _, scenario := range []struct {
		name       string
		auditError error
		refuseLast bool
	}{
		{"commit", nil, false},
		{"rollback after refusal", crash, false},
		{"rollback before refusal", crash, true},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			pool := storetest.New(test)
			deps := startupAuditDependencies(pool)
			wanted := experimentation.PilotLayer{ID: "central-pilot", Revision: "v1"}
			refusing := &pilotLayerOutside{createError: platform.ErrRejected}
			expectStartupResult(test, buildStartupAudit(test, deps, refusing.mount(wanted)), platform.ErrRejected)
			expectStartupAudit(test, pool, startupAuditOutcome{outcome: "refused"})

			accepting := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}}
			writer := deps
			if scenario.auditError != nil {
				writer.Store = startupTransactionStore{deps.Store.(*postgres.Store), func(context.Context, platform.TxOptions) error {
					return scenario.auditError
				}}
			}
			ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
			defer cancel()
			start := func(host platform.Dependencies, outside *pilotLayerOutside, want error) func() {
				test.Helper()
				entered, release := make(chan struct{}, 1), make(chan struct{})
				outside.beforeCreate = pauseStartupCreate(entered, release)
				service := buildStartupAudit(test, host, outside.mount(wanted))
				result := make(chan error, 1)
				go func() { result <- service.Start(ctx) }()
				waitRelayEvent(test, ctx, entered)
				return func() {
					test.Helper()
					close(release)
					if err := waitRelayEvent(test, ctx, result); !errors.Is(err, want) {
						test.Fatalf("startup = %v, want %v", err, want)
					}
				}
			}
			refuse := start(deps, refusing, platform.ErrRejected)
			accept := start(writer, accepting, scenario.auditError)
			if scenario.refuseLast {
				accept()
				refuse()
			} else {
				refuse()
				accept()
			}

			outcome := "accepted"
			if scenario.auditError != nil {
				expectOpenStartupIntent(test, deps.Store)
				deps.Config = startupAuditConfig(false)
				expectStartupResult(test, buildStartupAudit(test, deps, accepting.mount(wanted)), nil)
				outcome = "reconciled"
			}
			expectStartupAuditTransition(test, storetest.Admin(test, pool), "refused", outcome)
		})
	}
}

// A recovery during the outside call of another host must not delete the intent of that call.
func TestStartupRecoveryWaitsForAnOpenCall(test *testing.T) {
	pool := storetest.New(test)
	deps := startupAuditDependencies(pool)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	outside := &pilotLayerOutside{layers: map[string]experimentation.PilotLayer{}, beforeCreate: pauseStartupCreate(entered, release)}
	mount := outside.mount(experimentation.PilotLayer{ID: "central-pilot", Revision: "v1", Name: "Central pilot"})
	ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	first, result := buildStartupAudit(test, deps, mount), make(chan error, 1)
	go func() { result <- first.Start(ctx) }()
	waitRelayEvent(test, ctx, entered)
	deps.Config = startupAuditConfig(false)
	expectStartupResult(test, buildStartupAudit(test, deps, mount), nil)
	close(release)
	if err := waitRelayEvent(test, ctx, result); err != nil {
		test.Fatalf("first startup = %v, want success", err)
	}
	expectStartupAudit(test, pool, startupAuditOutcome{outcome: "accepted"})
}

func TestEnsureIntentsBelongToOneRegion(test *testing.T) {
	database := postgres.New(storetest.New(test))
	west := platform.EnsureIntent{Region: "west", Feature: startupEnsureFeature, Action: startupEnsureAction,
		DefinitionHash: factory.Fingerprint("central-pilot"), Desired: []byte(`{"id":"central-pilot"}`)}
	east := west
	east.Region = "east"
	for _, intent := range []platform.EnsureIntent{west, east} {
		if err := database.SaveEnsureIntent(test.Context(), intent); err != nil {
			test.Fatal(err)
		}
	}
	expectOpenStartupIntent(test, database)
	err := database.Transaction(test.Context(), platform.TxOptions{Tenant: platform.RegionalTenant}, func(tx platform.Tx) error {
		_, err := database.CloseEnsureIntent(test.Context(), tx, east, "same")
		return err
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := database.DeleteEnsureIntent(test.Context(), east); err != nil {
		test.Fatal(err)
	}
	expectOpenStartupIntent(test, database)
	if open, err := database.OpenEnsureIntents(test.Context(), "east"); err != nil || len(open) != 0 {
		test.Fatalf("open east intents = %+v, error %v, want none", open, err)
	}
}

func TestConcurrentStartupRunRetriesConflict(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'west')`)
	deps := startupAuditDependencies(pool)
	staged, release := make(chan struct{}), make(chan struct{})
	var first sync.Once
	deps.Store = startupTransactionStore{deps.Store.(*postgres.Store), func(ctx context.Context, _ platform.TxOptions) error {
		var err error
		first.Do(func() {
			close(staged)
			select {
			case <-release:
			case <-ctx.Done():
				err = ctx.Err()
			}
		})
		return err
	}}
	ctx, cancel := context.WithTimeout(test.Context(), 10*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for range 2 {
		service := buildStartupAudit(test, deps, seedtarifftemplates.Mount)
		go func() { results <- service.Start(ctx) }()
		waitRelayEvent(test, ctx, staged)
	}
	admin := storetest.Admin(test, pool)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event = 'transactionid')`).Scan(&waiting)
		if err != nil {
			test.Fatalf("second startup waiting on tariff insert: %v", err)
		}
		if waiting {
			break
		}
		waitRelayEvent(test, ctx, ticker.C)
	}
	close(release)
	for range 2 {
		if err := waitRelayEvent(test, ctx, results); err != nil {
			test.Fatalf("concurrent tariff startup = %v, want success", err)
		}
	}
	var tariffs int
	err := admin.QueryRow(ctx, "SELECT count(*) FROM public.tariffs WHERE tenant = 'lisbon' AND id = 'standard-template'").Scan(&tariffs)
	if err != nil || tariffs != 1 {
		test.Fatalf("seeded tariffs = %d, error %v, want 1", tariffs, err)
	}
	expectFlowAuditCount(test, admin, 1)

	for failure, want := range map[error]int{platform.ErrConflict: 3, platform.ErrRejected: 1} {
		var runs int
		service := buildStartupAudit(test, deps, func(runtime *factory.Runtime, service *factory.Service, _ app.Services) error {
			return factory.RegisterSchedule(runtime, service, factory.ScheduleTask{
				Name: "seed-tariff-templates", Task: "run", Trigger: "startup", Scope: "region", Deadline: time.Second,
				Run: func(context.Context, factory.Env, factory.Tick) error {
					runs++
					return failure
				},
			})
		})
		expectStartupResult(test, service, failure)
		if runs != want {
			test.Fatalf("startup with %v ran %d times, want %d", failure, runs, want)
		}
	}
}
