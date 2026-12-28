package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// placement is the state of the order saga in these tests.
type placement struct {
	SKU           string     `json:"sku"`
	Quantity      int        `json:"quantity"`
	Price         orderPrice `json:"price"`
	Score         int        `json:"score"`
	Reservation   string     `json:"reservation,omitempty"`
	Authorization string     `json:"authorization,omitempty"`
	Label         string     `json:"label,omitempty"`
}

type orderPrice struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

// hooks run inside a step: "before:<step>" before its call, "after:<step>" after it, "undo:<step>" after its undo.
// A hook that panics is a crash at that point.
type hooks struct {
	mutex sync.Mutex
	at    map[string]func()
	order []string // undos, in the order they ran
}

func (hooks *hooks) run(point string) {
	hooks.mutex.Lock()
	hook := hooks.at[point]
	if strings.HasPrefix(point, "undo:") {
		hooks.order = append(hooks.order, strings.TrimPrefix(point, "undo:"))
	}
	hooks.mutex.Unlock()
	if hook != nil {
		hook()
	}
}

func (hooks *hooks) set(point string, hook func()) {
	hooks.mutex.Lock()
	defer hooks.mutex.Unlock()
	hooks.at[point] = hook
}

func (hooks *hooks) undone() []string {
	hooks.mutex.Lock()
	defer hooks.mutex.Unlock()
	return slices.Clone(hooks.order)
}

var quick = Policy{Dependency: "", Attempts: 3, Base: 100 * time.Millisecond, Max: time.Second, Failures: 50, Cooldown: time.Minute}

func policy(dependency string) Policy {
	copied := quick
	copied.Dependency = dependency
	return copied
}

// orderSaga: price, fraud and reserve run in parallel; authorize waits for all three; label waits for authorize.
func orderSaga(scripts *sagaScripts, hooks *hooks, finish func(_ context.Context, tx platform.Tx, id string, state placement) (int, any, error)) Saga[placement] {
	if finish == nil {
		finish = func(_ context.Context, tx platform.Tx, id string, state placement) (int, any, error) {
			return finishOrder(tx, id, state)
		}
	}
	return Saga[placement]{
		Name:     "place-order",
		Deadline: 10 * time.Second,
		Finish:   finish,
		Steps: []Step[placement]{
			{Name: "price", Policy: policy("catalogue"), Do: func(ctx context.Context, state *placement) error {
				hooks.run("before:price")
				err := scripts.price.call(ctx, "price", state.SKU)
				state.Price = orderPrice{Amount: 1999, Currency: "EUR"}
				hooks.run("after:price")
				return err
			}},
			{Name: "fraud", Policy: policy("fraud"), Do: func(ctx context.Context, state *placement) error {
				hooks.run("before:fraud")
				err := scripts.fraud.call(ctx, "score", StepKey(ctx))
				state.Score = 10
				hooks.run("after:fraud")
				return err
			}},
			{Name: "reserve", Policy: policy("inventory"),
				Do: func(ctx context.Context, state *placement) error {
					hooks.run("before:reserve")
					key := StepKey(ctx)
					err := scripts.inventory.call(ctx, "reserve", key)
					state.Reservation = "res-" + key + "-" + state.SKU
					hooks.run("after:reserve")
					return err
				},
				Undo: func(ctx context.Context, state placement) error {
					err := scripts.inventory.call(ctx, "release", state.Reservation)
					if err == nil {
						hooks.run("undo:reserve")
					}
					return err
				}},
			{Name: "authorize", After: []string{"price", "fraud", "reserve"}, Policy: policy("provider"),
				Do: func(ctx context.Context, state *placement) error {
					hooks.run("before:authorize")
					key := StepKey(ctx)
					err := scripts.payment.call(ctx, "authorize", key)
					state.Authorization = "auth-" + key
					hooks.run("after:authorize")
					return err
				},
				Undo: func(ctx context.Context, state placement) error {
					err := scripts.payment.call(ctx, "void", state.Authorization)
					if err == nil {
						hooks.run("undo:authorize")
					}
					return err
				}},
			{Name: "label", After: []string{"authorize"}, Policy: policy("carrier"),
				Do: func(ctx context.Context, state *placement) error {
					hooks.run("before:label")
					key := StepKey(ctx)
					err := scripts.shipping.call(ctx, "label", key)
					state.Label = "lbl-" + key
					hooks.run("after:label")
					return err
				},
				Undo: func(ctx context.Context, state placement) error {
					err := scripts.shipping.call(ctx, "cancel", state.Label)
					if err == nil {
						hooks.run("undo:label")
					}
					return err
				}},
		},
	}
}

func finishOrder(tx platform.Tx, id string, state placement) (int, any, error) {
	if _, err := tx.Put("orders", id, state, platform.Absent); err != nil {
		return 0, nil, err
	}
	if err := tx.Publish("order.placed", platform.Message{ID: id}); err != nil {
		return 0, nil, err
	}
	return http.StatusCreated, map[string]string{"id": id, "label": state.Label}, nil
}

type stepCall struct {
	operation string
	key       string
	traceID   string
}

type stepScript struct {
	queued  []error
	failure error
	calls   []stepCall
}

func (script *stepScript) call(ctx context.Context, operation string, key string) error {
	script.calls = append(script.calls, stepCall{operation, key, platform.TraceID(ctx)})
	if len(script.queued) > 0 {
		err := script.queued[0]
		script.queued = script.queued[1:]
		return err
	}
	return script.failure
}

func (script *stepScript) count(operation string) int {
	count := 0
	for _, call := range script.calls {
		if call.operation == operation {
			count++
		}
	}
	return count
}

type sagaScripts struct {
	price, fraud, payment, inventory, shipping stepScript
}

type fixture struct {
	test         *testing.T
	pool         *pgxpool.Pool
	dependencies platform.Dependencies
	clock        *fake.Clock
	scripts      *sagaScripts
	runtime      *Runtime
	hooks        *hooks
	runner       *Runner[placement]
}

func newFixture(test *testing.T, finish func(context.Context, platform.Tx, string, placement) (int, any, error)) fixture {
	test.Helper()
	pool := storetest.New(test)
	clock := fake.NewClock()
	dependencies := platform.Dependencies{Store: postgres.New(pool), Clock: clock, Logger: &fake.Logger{}}
	runtime := New(dependencies)
	runtime.featureEvents = map[string][]string{"place-order": {"order.placed"}}
	scripts := &sagaScripts{}
	hooks := &hooks{at: map[string]func(){}}
	runner, err := Register(runtime, orderSaga(scripts, hooks, finish))
	if err != nil {
		test.Fatal(err)
	}
	runner.scope.name = runner.saga.Name
	return fixture{test, pool, dependencies, clock, scripts, runtime, hooks, runner}
}

// restart is a new process on the same store: a new runtime, the saga registered again, then Recover.
func (fixture *fixture) restart(test *testing.T) error {
	test.Helper()
	events := fixture.runtime.featureEvents
	fixture.runtime = New(fixture.dependencies)
	fixture.runtime.featureEvents = events
	runner, err := Register(fixture.runtime, orderSaga(fixture.scripts, fixture.hooks, nil))
	if err != nil {
		test.Fatal(err)
	}
	runner.scope.name = runner.saga.Name
	fixture.runner = runner
	return fixture.runtime.Recover(context.Background())
}

const fixtureKey = "k1"

func (fixture *fixture) run(ctx context.Context, tenant string) (int, string, error) {
	status, body, err := fixture.runner.Run(ctx, tenant, fixtureKey, "fingerprint", placement{SKU: "sku-1", Quantity: 2})
	return status, string(body), err
}

func crashes(work func()) (crashed bool) {
	defer func() { crashed = recover() != nil }()
	work()
	return false
}

func (fixture *fixture) status(tenant string) sagaRecord {
	var record sagaRecord
	fixture.test.Helper()
	if !readDocument(fixture.test, fixture.dependencies.Store, tenant, sagaTable, "place-order/"+fixtureKey, &record) {
		fixture.test.Fatalf("missing saga record for %s", tenant)
	}
	return record
}

func TestSagaEndpointPreservesJSONAnswerBytesOnReplay(test *testing.T) {
	dependencies := platform.Dependencies{
		Store: newPostgresStore(test), Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"token-ana": {UserID: "ana", Tenant: "acme", Roles: []string{"customer"}}},
	}
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return ServeSaga(runtime, service, SagaEndpoint[struct{}, struct{}, json.RawMessage]{
			Name:     "answer",
			Route:    "POST /answer",
			Deadline: time.Second,
			Validate: func(struct{}) error { return nil },
			Authorize: func(platform.Identity, struct{}) error {
				return nil
			},
			Begin: func(platform.Identity, struct{}) struct{} { return struct{}{} },
			Steps: []Step[struct{}]{{Name: "prepare", Do: func(context.Context, *struct{}) error { return nil }}},
			Finish: func(context.Context, Env, string, struct{}) (json.RawMessage, error) {
				return json.RawMessage(" { \"text\" : \"<>&\u2028\u2029\", \"number\" : 1e+02 } "), nil
			},
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	const expected = `{"text":"\u003c\u003e\u0026\u2028\u2029","number":1e+02}` + "\n"
	for range 2 {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/answer", nil)
		request.Header.Set("Authorization", "Bearer token-ana")
		request.Header.Set("Idempotency-Key", fixtureKey)
		reply := httptest.NewRecorder()
		service.HTTP.ServeHTTP(reply, request)
		if reply.Code != http.StatusCreated || reply.Header().Get("Content-Type") != "application/json" || reply.Body.String() != expected {
			test.Fatalf("status %d, headers %v, body %q", reply.Code, reply.Header(), reply.Body.String())
		}
	}
}

// ---- The graph --------------------------------------------------------------------------------------------------

func TestRegisterRejectsABrokenGraph(test *testing.T) {
	do := func(context.Context, *struct{}) error { return nil }
	finish := func(context.Context, platform.Tx, string, struct{}) (int, any, error) { return 200, nil, nil }
	cases := map[string][]Step[struct{}]{
		"not a step": {{Name: "a", Do: do}, {Name: "b", After: []string{"c"}, Do: do}},
		"wait for":   {{Name: "a", After: []string{"c"}, Do: do}, {Name: "b", After: []string{"a"}, Do: do}, {Name: "c", After: []string{"b"}, Do: do}},
		"called a":   {{Name: "a", Do: do}, {Name: "a", Do: do}},
		"needs a":    {{Name: "a"}},
	}
	for want, steps := range cases {
		_, err := Register(New(platform.Dependencies{}), Saga[struct{}]{Name: "s", Deadline: time.Second, Steps: steps, Finish: finish})
		if err == nil || !strings.Contains(err.Error(), want) {
			test.Errorf("%q: got %v", want, err)
		}
	}
	_, err := Register(New(platform.Dependencies{}), Saga[int]{Name: "s", Deadline: time.Second,
		Steps: []Step[int]{{Name: "a", Do: func(context.Context, *int) error { return nil }}}, Finish: func(context.Context, platform.Tx, string, int) (int, any, error) { return 200, nil, nil }})
	if err == nil {
		test.Error("a state that is not a struct was accepted")
	}
}

// ---- The happy path ---------------------------------------------------------------------------------------------

func TestTheSagaCompletesAndRunsIndependentStepsInParallel(test *testing.T) {
	fixture := newFixture(test, nil)
	// price, fraud and reserve each wait until all three have started: they finish only if they run in parallel.
	var started sync.WaitGroup
	started.Add(3)
	all := make(chan struct{})
	go func() { started.Wait(); close(all) }()
	for _, step := range []string{"price", "fraud", "reserve"} {
		fixture.hooks.set("before:"+step, func() {
			started.Done()
			select {
			case <-all:
			case <-time.After(2 * time.Second):
				panic("the independent steps did not run in parallel")
			}
		})
	}
	ctx := platform.WithTrace(context.Background(), "trace-1")
	status, body, err := fixture.run(ctx, "acme")
	if err != nil || status != http.StatusCreated {
		test.Fatalf("got %d %s %v", status, body, err)
	}
	record := fixture.status("acme")
	if record.Status != sagaCompleted || len(record.Done) != 5 || record.Done[3] != "authorize" || record.Done[4] != "label" {
		test.Fatalf("record: %+v", record)
	}
	var order placement
	if found := readDocument(test, fixture.dependencies.Store, "acme", "orders", record.ID, &order); !found || order.Label == "" || order.Price.Amount != 1999 {
		test.Fatalf("the order was not written with the state: %+v", order)
	}
	if len(outboxMessages(test, fixture.pool, "order.placed")) != 1 {
		test.Fatal("the event was not published")
	}
	for _, call := range fixture.scripts.payment.calls {
		if call.traceID != "trace-1" {
			test.Fatalf("a call lost the trace id: %+v", call)
		}
	}
}

func TestTheSameKeyRunsTheSagaOnce(test *testing.T) {
	fixture := newFixture(test, nil)
	var group sync.WaitGroup
	bodies := make([]string, 20)
	for index := range bodies {
		group.Add(1)
		go func() {
			defer group.Done()
			_, body, err := fixture.run(context.Background(), "acme")
			if err != nil {
				test.Error(err)
			}
			bodies[index] = body
		}()
	}
	group.Wait()
	if fixture.scripts.payment.count("authorize") != 1 || fixture.scripts.inventory.count("reserve") != 1 {
		test.Fatalf("the saga ran more than once: %d authorisations", fixture.scripts.payment.count("authorize"))
	}
	for _, body := range bodies {
		if body != bodies[0] {
			test.Fatalf("different answers: %s and %s", body, bodies[0])
		}
	}
	_, _, err := fixture.runner.Run(context.Background(), "acme", fixtureKey, "another", placement{SKU: "sku-9"})
	if !errors.Is(err, ErrDifferentRequest) {
		test.Fatalf("a different request with the same key: %v", err)
	}
}

func TestTheSameKeyInTwoTenantsIsTwoSagasWithTheirOwnStepKeys(test *testing.T) {
	fixture := newFixture(test, nil)
	for _, tenant := range []string{"acme", "globex"} {
		if _, _, err := fixture.run(context.Background(), tenant); err != nil {
			test.Fatal(err)
		}
	}
	keys := map[string]bool{}
	for _, call := range fixture.scripts.payment.calls {
		keys[call.key] = true
	}
	if len(keys) != 2 || fixture.status("acme").ID == fixture.status("globex").ID {
		test.Fatalf("the tenants share a saga or a payment key: %v", keys)
	}
}

// ---- Failures at each node --------------------------------------------------------------------------------------

func TestAFailureAtEachStepUndoesTheDoneStepsInReverseOnce(test *testing.T) {
	cases := []struct {
		step   string
		fail   func(scripts *sagaScripts)
		undone []string // in order
	}{
		{"price", func(scripts *sagaScripts) { scripts.price.failure = platform.ErrRejected }, []string{"reserve"}},
		{"fraud", func(scripts *sagaScripts) { scripts.fraud.failure = platform.ErrRejected }, []string{"reserve"}},
		{"reserve", func(scripts *sagaScripts) { scripts.inventory.failure = platform.ErrRejected }, nil},
		{"authorize", func(scripts *sagaScripts) { scripts.payment.failure = platform.ErrRejected }, []string{"reserve"}},
		{"label", func(scripts *sagaScripts) { scripts.shipping.failure = platform.ErrRejected }, []string{"authorize", "reserve"}},
	}
	for _, each := range cases {
		test.Run(each.step, func(test *testing.T) {
			fixture := newFixture(test, nil)
			each.fail(fixture.scripts)
			_, _, err := fixture.run(context.Background(), "acme")
			if status, _ := Answer(err); status != http.StatusUnprocessableEntity {
				test.Fatalf("got %v", err)
			}
			if got := fixture.hooks.undone(); !slices.Equal(got, each.undone) {
				test.Fatalf("undone %v, want %v", got, each.undone)
			}
			record := fixture.status("acme")
			if record.Status != sagaCompensated || documentCount(test, fixture.dependencies.Store, platform.EveryTenant, "orders") != 0 || len(outboxMessages(test, fixture.pool, "order.placed")) != 0 {
				test.Fatalf("record %+v", record)
			}
			// A repeat gives the same failure, and runs nothing again.
			calls := len(fixture.scripts.payment.calls) + len(fixture.scripts.inventory.calls)
			_, _, again := fixture.run(context.Background(), "acme")
			if again == nil || again.Error() != err.Error() || len(fixture.scripts.payment.calls)+len(fixture.scripts.inventory.calls) != calls {
				test.Fatalf("the repeat: %v", again)
			}
			if fixture.restart(test) != nil || len(fixture.hooks.undone()) != len(each.undone) {
				test.Fatal("recovery touched a finished saga")
			}
		})
	}
}

func TestAFailedFinishUndoesEveryStep(test *testing.T) {
	fixture := newFixture(test, func(_ context.Context, tx platform.Tx, id string, state placement) (int, any, error) {
		if err := tx.Publish("order.placed", platform.Message{ID: id}); err != nil {
			return 0, nil, err
		}
		if _, err := tx.Put("orders", id, state, platform.Absent); err != nil {
			return 0, nil, err
		}
		// The second insert conflicts with the first in the same PostgreSQL transaction.
		return finishOrder(tx, id, state)
	})
	_, _, err := fixture.run(context.Background(), "acme")
	if err == nil {
		test.Fatal("the saga succeeded without its order")
	}
	if got := fixture.hooks.undone(); !slices.Equal(got, []string{"label", "authorize", "reserve"}) {
		test.Fatalf("undone %v", got)
	}
	if len(outboxMessages(test, fixture.pool, "order.placed")) != 0 {
		test.Fatal("the event was published for a rolled-back order")
	}
}

func TestATransientFailureIsRetriedInsideTheStep(test *testing.T) {
	fixture := newFixture(test, nil)
	fixture.scripts.payment.queued = []error{platform.ErrUnavailable, platform.ErrTimeout}
	if _, _, err := fixture.run(context.Background(), "acme"); err != nil {
		test.Fatal(err)
	}
	if count := fixture.scripts.payment.count("authorize"); count != 3 || len(fixture.hooks.undone()) != 0 {
		test.Fatalf("%d attempts", count)
	}
	keys := map[string]bool{}
	for _, call := range fixture.scripts.payment.calls {
		keys[call.key] = true
	}
	if len(keys) != 1 {
		test.Fatalf("the retries used different payment keys: %v", keys)
	}
}

// ---- One deadline (rule 26) -------------------------------------------------------------------------------------

func TestTheDeadlineStopsTheSagaAndUndoesIt(test *testing.T) {
	fixture := newFixture(test, nil)
	fixture.hooks.set("after:authorize", func() { fixture.clock.Advance(11 * time.Second) })
	_, _, err := fixture.run(context.Background(), "acme")
	if status, _ := Answer(err); status != http.StatusServiceUnavailable {
		test.Fatalf("got %v", err)
	}
	if fixture.scripts.shipping.count("label") != 0 {
		test.Fatal("a step started after the deadline")
	}
	if got := fixture.hooks.undone(); !slices.Equal(got, []string{"authorize", "reserve"}) {
		test.Fatalf("undone %v", got)
	}
}

func TestAStepThatSucceedsAfterTheDeadlineIsCompensated(test *testing.T) {
	fixture := newFixture(test, nil)
	var undos atomic.Int32
	saga := Saga[placement]{Name: "late-step", Deadline: 20 * time.Millisecond,
		Steps: []Step[placement]{
			{Name: "outside", Policy: policy("outside"), Do: func(_ context.Context, state *placement) error {
				state.Reservation = "created"
				time.Sleep(40 * time.Millisecond)
				return nil
			}, Undo: func(_ context.Context, state placement) error {
				if state.Reservation != "created" {
					test.Errorf("undo received state %+v", state)
				}
				undos.Add(1)
				return nil
			}},
			{Name: "after", After: []string{"outside"}, Policy: policy("after"), Do: func(context.Context, *placement) error { return nil }},
		},
		Finish: func(context.Context, platform.Tx, string, placement) (int, any, error) {
			return http.StatusCreated, nil, nil
		},
	}
	runner, err := Register(fixture.runtime, saga)
	if err != nil {
		test.Fatal(err)
	}
	_, _, err = runner.Run(context.Background(), "acme", fixtureKey, "late", placement{})
	if status, _ := Answer(err); status != http.StatusServiceUnavailable || undos.Load() != 1 {
		test.Fatalf("late step error=%v, undo calls=%d", err, undos.Load())
	}
	var record sagaRecord
	if !readDocument(test, fixture.dependencies.Store, "acme", sagaTable, "late-step/"+fixtureKey, &record) {
		test.Fatal("missing late-step record")
	}
	if !slices.Equal(record.Done, []string{"outside"}) || !slices.Equal(record.Undone, []string{"outside"}) {
		test.Fatalf("late step record: %+v", record)
	}
}

func TestLateFinalStepFailsBeforeFinishAndIsCompensated(test *testing.T) {
	fixture := newFixture(test, nil)
	var undos atomic.Int32
	var finished atomic.Bool
	saga := Saga[placement]{Name: "late-final-step", Deadline: time.Second,
		Steps: []Step[placement]{{Name: "reserve", Policy: policy("reserve"), Do: func(_ context.Context, state *placement) error {
			state.Reservation = "created"
			fixture.clock.Advance(2 * time.Second)
			return nil
		}, Undo: func(_ context.Context, state placement) error {
			if state.Reservation != "created" {
				test.Errorf("undo received state %+v", state)
			}
			undos.Add(1)
			return nil
		}}},
		Finish: func(context.Context, platform.Tx, string, placement) (int, any, error) {
			finished.Store(true)
			return http.StatusCreated, nil, nil
		},
	}
	runner, err := Register(fixture.runtime, saga)
	if err != nil {
		test.Fatal(err)
	}
	_, _, err = runner.Run(context.Background(), "acme", fixtureKey, "late-final", placement{})
	if status, _ := Answer(err); status != http.StatusServiceUnavailable || finished.Load() || undos.Load() != 1 {
		test.Fatalf("late final step error=%v, Finish called=%t, undo calls=%d", err, finished.Load(), undos.Load())
	}
	var record sagaRecord
	if !readDocument(test, fixture.dependencies.Store, "acme", sagaTable, "late-final-step/"+fixtureKey, &record) {
		test.Fatal("missing late-final-step record")
	}
	if !slices.Equal(record.Done, []string{"reserve"}) || !slices.Equal(record.Undone, []string{"reserve"}) {
		test.Fatalf("late final step record: %+v", record)
	}
}

func TestRetriesStopAtTheSagaDeadline(test *testing.T) {
	fixture := newFixture(test, nil)
	fixture.runtime = New(fixture.dependencies)
	saga := orderSaga(fixture.scripts, fixture.hooks, nil)
	saga.Name, saga.Deadline = "slow", 3*time.Second
	saga.Steps[3].Policy = Policy{Dependency: "provider", Attempts: 50, Base: time.Second, Max: time.Second, Failures: 100, Cooldown: time.Minute}
	runner, err := Register(fixture.runtime, saga)
	if err != nil {
		test.Fatal(err)
	}
	fixture.scripts.payment.failure = platform.ErrUnavailable
	start := fixture.clock.Now()
	_, _, err = runner.Run(context.Background(), "acme", fixtureKey, "f", placement{SKU: "sku-1", Quantity: 1})
	if status, _ := Answer(err); status != http.StatusServiceUnavailable {
		test.Fatalf("got %v", err)
	}
	if elapsed := fixture.clock.Now().Sub(start); elapsed > 3*time.Second {
		test.Fatalf("the retries waited %v, past the saga's 3s", elapsed)
	}
	if count := fixture.scripts.payment.count("authorize"); count >= 50 || count < 2 {
		test.Fatalf("%d attempts", count)
	}
	// The undos run after the deadline: their context is not the saga's.
	if got := fixture.hooks.undone(); !slices.Equal(got, []string{"reserve"}) {
		test.Fatalf("undone %v", got)
	}
}

// ---- Crashes (rule 27) ------------------------------------------------------------------------------------------

func TestACrashAtEachPointIsFinishedByRecoverWithoutASecondEffect(test *testing.T) {
	for _, step := range []string{"price", "fraud", "reserve", "authorize", "label"} {
		for _, when := range []string{"before", "after"} {
			test.Run(when+" "+step, func(test *testing.T) {
				fixture := newFixture(test, nil)
				var once atomic.Bool
				fixture.hooks.set(when+":"+step, func() {
					if once.CompareAndSwap(false, true) {
						panic("crash")
					}
				})
				ctx := platform.WithTrace(context.Background(), "trace-crash")
				if !crashes(func() {
					// This test checks for a panic from the crash hook.
					_, _, _ = fixture.run(ctx, "acme")
				}) {
					test.Fatal("no crash")
				}
				if fixture.status("acme").Status != sagaRunning {
					test.Fatalf("after the crash: %+v", fixture.status("acme"))
				}
				if err := fixture.restart(test); err != nil {
					test.Fatal(err)
				}
				record := fixture.status("acme")
				if record.Status != sagaCompleted || documentCount(test, fixture.dependencies.Store, platform.EveryTenant, "orders") != 1 || len(outboxMessages(test, fixture.pool, "order.placed")) != 1 {
					test.Fatalf("after recovery: %+v", record)
				}
				// A step may run twice after a crash, but always with the same key: the provider charges once.
				for _, client := range []*stepScript{&fixture.scripts.payment, &fixture.scripts.inventory, &fixture.scripts.shipping} {
					keys := map[string]bool{}
					for _, call := range client.calls {
						keys[call.key] = true
						if call.traceID != "trace-crash" {
							test.Fatalf("a call after recovery lost the trace id: %+v", call)
						}
					}
					if len(keys) != 1 {
						test.Fatalf("calls with different keys: %v", keys)
					}
				}
				// The client sees the stored answer.
				status, _, err := fixture.run(context.Background(), "acme")
				if err != nil || status != http.StatusCreated || fixture.scripts.payment.count("authorize") > 2 {
					test.Fatalf("the repeat after recovery: %d %v", status, err)
				}
			})
		}
	}
}

func TestACrashDuringTheUndosIsFinishedByRecoverWithEachUndoOnce(test *testing.T) {
	fixture := newFixture(test, nil)
	fixture.scripts.shipping.failure = platform.ErrRejected
	var once atomic.Bool
	fixture.hooks.set("undo:authorize", func() {
		if once.CompareAndSwap(false, true) {
			panic("crash")
		}
	})
	if !crashes(func() {
		// This test checks for a panic from the crash hook.
		_, _, _ = fixture.run(context.Background(), "acme")
	}) {
		test.Fatal("no crash")
	}
	if fixture.status("acme").Status != sagaCompensating {
		test.Fatalf("after the crash: %+v", fixture.status("acme"))
	}
	if err := fixture.restart(test); err != nil {
		test.Fatal(err)
	}
	// The void ran before the crash, but was not yet stored as done: it runs again, with the same authorisation.
	if fixture.scripts.inventory.count("release") != 1 {
		test.Fatalf("the reservation was released %d times", fixture.scripts.inventory.count("release"))
	}
	voids := map[string]bool{}
	for _, call := range fixture.scripts.payment.calls {
		if call.operation == "void" {
			voids[call.key] = true
		}
	}
	if len(voids) != 1 || fixture.status("acme").Status != sagaCompensated {
		test.Fatalf("voids %v, record %+v", voids, fixture.status("acme"))
	}
}

func TestRecoverUndoesARunWhoseDeadlinePassedDuringTheCrash(test *testing.T) {
	fixture := newFixture(test, nil)
	fixture.hooks.set("before:label", func() { panic("crash") })
	if !crashes(func() {
		// This test checks for a panic from the crash hook.
		_, _, _ = fixture.run(context.Background(), "acme")
	}) {
		test.Fatal("no crash")
	}
	fixture.hooks.set("before:label", nil)
	fixture.clock.Advance(time.Minute)
	if err := fixture.restart(test); err != nil {
		test.Fatal(err)
	}
	if fixture.scripts.shipping.count("label") != 0 || fixture.status("acme").Status != sagaCompensated {
		test.Fatalf("record %+v", fixture.status("acme"))
	}
	if got := fixture.hooks.undone(); !slices.Equal(got, []string{"authorize", "reserve"}) {
		test.Fatalf("undone %v", got)
	}
}

func TestAnUndoThatKeepsFailingIsRetriedByRecoverAndDoneUndosDoNotRunAgain(test *testing.T) {
	fixture := newFixture(test, nil)
	fixture.scripts.shipping.failure = platform.ErrRejected
	fixture.scripts.inventory.queued = []error{nil, platform.ErrUnavailable, platform.ErrUnavailable, platform.ErrUnavailable} // the reservation, then three failed releases
	_, _, err := fixture.run(context.Background(), "acme")
	if status, _ := Answer(err); status != http.StatusUnprocessableEntity {
		test.Fatalf("the client's answer is the saga's failure, not the undo's: %v", err)
	}
	if fixture.status("acme").Status != sagaCompensating || fixture.scripts.payment.count("void") != 1 {
		test.Fatalf("record %+v", fixture.status("acme"))
	}
	if err := fixture.restart(test); err != nil {
		test.Fatal(err)
	}
	// The void was stored as done before the release failed: recovery runs the release only.
	if fixture.status("acme").Status != sagaCompensated || fixture.scripts.payment.count("void") != 1 || fixture.scripts.inventory.count("release") != 4 {
		test.Fatalf("voids %d, releases %d, record %+v", fixture.scripts.payment.count("void"), fixture.scripts.inventory.count("release"), fixture.status("acme"))
	}
	if err := fixture.restart(test); err != nil || fixture.scripts.inventory.count("release") != 4 {
		test.Fatal("a second recovery undid again")
	}
}

func TestTheUndosFinishWhenTheClientGoesAway(test *testing.T) {
	fixture := newFixture(test, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fixture.hooks.set("after:authorize", cancel)
	_, _, err := fixture.run(ctx, "acme")
	if err == nil {
		test.Fatal("the saga went on after its request ended")
	}
	if got := fixture.hooks.undone(); !slices.Equal(got, []string{"authorize", "reserve"}) || fixture.status("acme").Status != sagaCompensated {
		test.Fatalf("undone %v, record %+v", got, fixture.status("acme"))
	}
}

func TestRecoverUndoesARunThatCrashedInFinishAfterItsDeadline(test *testing.T) {
	fixture := newFixture(test, func(context.Context, platform.Tx, string, placement) (int, any, error) { panic("crash") })
	if !crashes(func() {
		// This test checks for a panic from the crash hook.
		_, _, _ = fixture.run(context.Background(), "acme")
	}) {
		test.Fatal("no crash")
	}
	fixture.clock.Advance(time.Minute)
	if err := fixture.restart(test); err != nil {
		test.Fatal(err)
	}
	if fixture.status("acme").Status != sagaCompensated || documentCount(test, fixture.dependencies.Store, platform.EveryTenant, "orders") != 0 {
		test.Fatalf("record %+v", fixture.status("acme"))
	}
	if got := fixture.hooks.undone(); !slices.Equal(got, []string{"label", "authorize", "reserve"}) {
		test.Fatalf("undone %v", got)
	}
}

func TestNoStepStartsAfterAFailure(test *testing.T) {
	logger := &fake.Logger{}
	runtime := New(platform.Dependencies{Store: newPostgresStore(test), Clock: fake.NewClock(), Logger: logger})
	failed := make(chan struct{})
	var later atomic.Int32
	runner, err := Register(runtime, Saga[placement]{Name: "stop", Deadline: time.Second,
		Steps: []Step[placement]{
			{Name: "a", Do: func(context.Context, *placement) error { defer close(failed); return platform.ErrRejected }},
			{Name: "b", Do: func(context.Context, *placement) error { <-failed; time.Sleep(10 * time.Millisecond); return nil }},
			{Name: "c", After: []string{"b"}, Do: func(context.Context, *placement) error { later.Add(1); return nil }},
		},
		Finish: func(context.Context, platform.Tx, string, placement) (int, any, error) { return 200, nil, nil }})
	if err != nil {
		test.Fatal(err)
	}
	if _, _, err := runner.Run(context.Background(), "acme", "k", "f", placement{}); err == nil {
		test.Fatal("the saga succeeded")
	}
	if later.Load() != 0 {
		test.Fatal("a step started after another step failed")
	}
}

func TestRecoverFindsRunsInEveryTenantAndKeepsThemApart(test *testing.T) {
	fixture := newFixture(test, nil)
	var crashing atomic.Bool
	crashing.Store(true)
	fixture.hooks.set("before:label", func() {
		if crashing.Load() {
			panic("crash")
		}
	})
	for _, tenant := range []string{"acme", "globex"} {
		if !crashes(func() {
			// This test checks for a panic from the crash hook.
			_, _, _ = fixture.run(context.Background(), tenant)
		}) {
			test.Fatal("no crash")
		}
	}
	crashing.Store(false)
	if err := fixture.restart(test); err != nil {
		test.Fatal(err)
	}
	for _, tenant := range []string{"acme", "globex"} {
		record := fixture.status(tenant)
		var order placement
		if found := readDocument(test, fixture.dependencies.Store, tenant, "orders", record.ID, &order); record.Status != sagaCompleted || record.Tenant != tenant || !found {
			test.Fatalf("%s: %+v", tenant, record)
		}
	}
	for _, message := range outboxMessages(test, fixture.pool, "order.placed") {
		if message.Tenant == "" {
			test.Fatal("an event lost its tenant")
		}
	}
}

// ---- The contract's own mistakes ----------------------------------------------------------------------------------

func TestTwoParallelStepsThatChangeTheSameFieldFail(test *testing.T) {
	logger := &fake.Logger{}
	runtime := New(platform.Dependencies{Store: newPostgresStore(test), Clock: fake.NewClock(), Logger: logger})
	var started sync.WaitGroup
	started.Add(2)
	write := func(value int) func(context.Context, *placement) error {
		return func(_ context.Context, state *placement) error {
			started.Done()
			started.Wait()
			state.Score = value
			return nil
		}
	}
	runner, err := Register(runtime, Saga[placement]{Name: "clash", Deadline: time.Second,
		Steps:  []Step[placement]{{Name: "a", Do: write(1)}, {Name: "b", Do: write(2)}},
		Finish: func(context.Context, platform.Tx, string, placement) (int, any, error) { return 200, nil, nil }})
	if err != nil {
		test.Fatal(err)
	}
	_, _, err = runner.Run(context.Background(), "acme", "k", "f", placement{})
	if status, _ := Answer(err); status != http.StatusInternalServerError {
		test.Fatalf("got %v", err)
	}
	found := false
	for _, line := range logger.Lines {
		if line.Event == "saga.failed" && strings.Contains(fmt.Sprint(line.Fields["cause"]), "500") {
			found = true
		}
	}
	if !found {
		test.Fatal("the failure was not logged")
	}
}

func TestSagaReadOnlyBeginReplayAndRecovery(test *testing.T) {
	ctx := test.Context()
	pool := storetest.New(test)
	database := postgres.New(pool)
	var version string
	if err := pool.QueryRow(ctx, "SHOW server_version").Scan(&version); err != nil {
		test.Fatal(err)
	}
	test.Logf("PostgreSQL %s", version)
	const city = "lisbon"
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: city}, func(tx platform.Tx) error {
		_, err := tx.Put("rates", "central", 10, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	var calls, undos atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pool.Stat().AcquiredConns() != 0 {
			test.Error("saga held a connection during the outside call")
		}
		if r.URL.Path == "/undo" {
			undos.Add(1)
		} else {
			calls.Add(1)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	call := func(ctx context.Context, path string) error {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, nil)
		if err != nil {
			return err
		}
		response, err := server.Client().Do(request)
		if err != nil {
			return err
		}
		return response.Body.Close()
	}

	type input struct{ Rate int }
	type state struct{ Old, New int }
	deps := platform.Dependencies{Store: database, Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"reader": {UserID: "ana", Tenant: city}, "other": {UserID: "ana", Tenant: "porto"}}}
	var runtime *Runtime
	var loads int
	var crash bool
	service, err := Build(deps, func(rt *Runtime, service *Service) error {
		runtime = rt
		return ServeSaga(rt, service, SagaEndpoint[input, state, state]{
			Name: "change-rate", Route: "POST /rate", Deadline: time.Minute,
			Validate: func(input) error { return nil }, Authorize: func(platform.Identity, input) error { return nil },
			BeginRead: func(_ context.Context, env Env, in input) (state, error) {
				loads++
				var old int
				if _, err := env.Tx.Get("rates", "central", &old); err != nil {
					return state{}, err
				}
				if in.Rate == -1 {
					_, err := env.Tx.Put("rates", "central", -1, platform.Any)
					var pgErr *pgconn.PgError
					if !errors.As(err, &pgErr) || pgErr.Code != "25006" {
						test.Errorf("expected a PostgreSQL read-only violation, got %v", err)
					}
					return state{}, err
				}
				return state{Old: old, New: in.Rate}, nil
			},
			Steps: []Step[state]{{Name: "notify", Do: func(ctx context.Context, change *state) error {
				if crash {
					panic("interrupted")
				}
				if change.Old == change.New {
					return nil
				}
				return call(ctx, "/notify")
			}, Undo: func(ctx context.Context, change state) error {
				if change.Old == change.New {
					return nil
				}
				return call(ctx, "/undo")
			}}},
			Finish: func(_ context.Context, env Env, _ string, change state) (state, error) {
				expected := platform.Any
				if change.New == 12 {
					expected = platform.Absent
				}
				_, err := env.Tx.Put("rates", "central", change.New, expected)
				return change, err
			},
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	post := func(token, key string, rate, want int) string {
		test.Helper()
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/rate", strings.NewReader(fmt.Sprintf(`{"Rate":%d}`, rate)))
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Idempotency-Key", key)
		reply := httptest.NewRecorder()
		service.HTTP.ServeHTTP(reply, request)
		if reply.Code != want {
			test.Fatalf("%s: %d %s", key, reply.Code, reply.Body.String())
		}
		return reply.Body.String()
	}
	post("other", "same", 10, http.StatusNotFound)
	post("reader", "same", -1, http.StatusUnprocessableEntity)
	if documentCount(test, database, city, sagaTable) != 0 {
		test.Fatal("failed lookup created a saga")
	}
	post("reader", "same", 10, http.StatusCreated)
	if calls.Load() != 0 || undos.Load() != 0 {
		test.Fatal("unchanged rate made an outside call")
	}
	success := post("reader", "changed", 11, http.StatusCreated)
	failed := post("reader", "conflict", 12, http.StatusConflict)
	if post("reader", "changed", 11, http.StatusCreated) != success || post("reader", "conflict", 12, http.StatusConflict) != failed {
		test.Fatal("replay changed the saved response")
	}
	post("reader", "changed", 13, http.StatusUnprocessableEntity)
	if loads != 5 || calls.Load() != 2 || undos.Load() != 1 {
		test.Fatalf("loads=%d calls=%d undos=%d", loads, calls.Load(), undos.Load())
	}
	for _, key := range []string{"resume", "recover"} {
		crash = true
		if !crashes(func() { post("reader", key, 13, http.StatusCreated) }) {
			test.Fatal("expected interruption after Begin")
		}
		crash = false
		if key == "recover" {
			if err := runtime.Recover(ctx); err != nil {
				test.Fatal(err)
			}
		}
		post("reader", key, 13, http.StatusCreated)
	}
	if loads != 7 || calls.Load() != 3 || undos.Load() != 1 {
		test.Fatalf("resume or recovery repeated work: loads=%d calls=%d undos=%d", loads, calls.Load(), undos.Load())
	}
}
