package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"go.opentelemetry.io/otel/trace"
)

// ---- Sagas (rules 24 to 28) -----------------------------------------------------------------------------------
//
// A saga is a change across services. The contract gives the steps, what each step depends on, and the undo of
// each step. The runtime does the rest:
//   - a step starts as soon as the steps it depends on are done, so independent steps run in parallel (rule 25);
//   - when a step fails, no new step starts, and every step that finished is undone in reverse order of finishing,
//     once each (rule 24);
//   - the whole saga has one deadline, stored with it; each call gets the time that is left (rule 26);
//   - the saga's state is stored after each step and each undo; Recover finishes or undoes every saga that a crash
//     stopped (rule 27);
//   - a saga runs once per idempotency key, and each step has a stable key for its calls, so running a step again
//     has no second effect (rule 28).

// Step is one step of a saga. Do and Undo get their own copy of the state. A change that Do makes to the copy is
// kept when Do succeeds. Two steps that run at the same time must change different fields.
type Step[S any] struct {
	Name      string
	After     []string  // the steps that must be done first
	Policy    Policy    // how the step's call is retried; the breaker is the dependency's
	Transient Transient // nil: DefaultTransient
	Do        func(ctx context.Context, state *S) error
	Undo      func(ctx context.Context, state S) error // nil: nothing to undo (a read)
}

// Saga is the definition of one saga.
type Saga[S any] struct {
	Name     string
	Deadline time.Duration // for the whole saga, from its start
	Steps    []Step[S]
	// Finish runs after the last step, in one transaction scoped to the tenant: it writes the result and publishes
	// the events (the outbox). Its answer is stored with the saga, so a repeat returns it. An error undoes the steps.
	Finish func(ctx context.Context, tx platform.Tx, id string, state S) (int, any, error)
}

// Saga states, as stored.
const (
	sagaRunning      = "running"
	sagaCompensating = "compensating"
	sagaCompleted    = "completed"
	sagaCompensated  = "compensated"
)

const sagaTable = documents.Sagas

type sagaRecord struct {
	ID            string                     `json:"id"`
	Saga          string                     `json:"saga"`
	Key           string                     `json:"key"`
	Tenant        string                     `json:"tenant"`
	TraceID       string                     `json:"traceId"`
	Principal     string                     `json:"principal,omitempty"`
	Fingerprint   string                     `json:"fingerprint"`
	Status        string                     `json:"status"`
	Deadline      time.Time                  `json:"deadline"`
	State         map[string]json.RawMessage `json:"state"`
	Done          []string                   `json:"done"`   // in the order the steps finished
	Undone        []string                   `json:"undone"` // in the order the undos finished
	AnswerStatus  int                        `json:"answerStatus,omitempty"`
	Answer        json.RawMessage            `json:"answer,omitempty"`     // records written before AnswerJSON
	AnswerJSON    string                     `json:"answerJSON,omitempty"` // a string preserves the exact bytes in jsonb
	FailureStatus int                        `json:"failureStatus,omitempty"`
	Failure       string                     `json:"failure,omitempty"` // safe to show (rule 20)
}

var errSagaTenantMismatch = errors.New("saga record tenant does not match its stored tenant")

func loadSagaRecord(tx platform.Tx, tenant string, name string, record *sagaRecord) error {
	_, err := tx.Get(sagaTable, name, record)
	if err == nil && record.Tenant != tenant {
		return errSagaTenantMismatch
	}
	return err
}

// Runner runs one saga definition.
type Runner[S any] struct {
	runtime *Runtime
	saga    Saga[S]
	steps   map[string]Step[S]
	scope   featureScope
}

type recoverer interface {
	recover(ctx context.Context) error
}

// Register checks the saga's graph and registers it, so Recover finds its unfinished runs.
func Register[S any](runtime *Runtime, saga Saga[S]) (*Runner[S], error) {
	if saga.Name == "" || saga.Deadline <= 0 || len(saga.Steps) == 0 || saga.Finish == nil {
		return nil, errors.New("saga: a name, a deadline, steps and Finish are required")
	}
	if encoded, err := json.Marshal(*new(S)); err != nil || !bytes.HasPrefix(encoded, []byte("{")) {
		return nil, fmt.Errorf("saga %s: the state must be a struct that encodes as a JSON object", saga.Name)
	}
	steps := map[string]Step[S]{}
	for _, step := range saga.Steps {
		if step.Name == "" || step.Do == nil {
			return nil, fmt.Errorf("saga %s: every step needs a name and Do", saga.Name)
		}
		if _, twice := steps[step.Name]; twice {
			return nil, fmt.Errorf("saga %s: two steps are called %s", saga.Name, step.Name)
		}
		steps[step.Name] = step
	}
	for _, step := range saga.Steps {
		for _, first := range step.After {
			if _, known := steps[first]; !known {
				return nil, fmt.Errorf("saga %s: step %s comes after %s, which is not a step", saga.Name, step.Name, first)
			}
		}
	}
	if cycle := findCycle(saga.Steps); cycle != "" {
		return nil, fmt.Errorf("saga %s: the steps wait for each other: %s", saga.Name, cycle)
	}
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	if _, twice := runtime.sagas[saga.Name]; twice {
		return nil, fmt.Errorf("saga %s is registered twice", saga.Name)
	}
	runner := &Runner[S]{runtime: runtime, saga: saga, steps: steps, scope: featureScope{name: saga.Name}}
	runtime.sagas[saga.Name] = runner
	return runner, nil
}

// findCycle returns a cycle in the graph, as "a → b → a", or "".
func findCycle[S any](steps []Step[S]) string {
	after := map[string][]string{}
	for _, step := range steps {
		after[step.Name] = step.After
	}
	const (
		unseen = iota
		open
		closed
	)
	marks := map[string]int{}
	var path []string
	var visit func(name string) string
	visit = func(name string) string {
		switch marks[name] {
		case open:
			start := slices.Index(path, name)
			return fmt.Sprint(append(slices.Clone(path[start:]), name))
		case closed:
			return ""
		}
		marks[name] = open
		path = append(path, name)
		for _, first := range after[name] {
			if cycle := visit(first); cycle != "" {
				return cycle
			}
		}
		path = path[:len(path)-1]
		marks[name] = closed
		return ""
	}
	for _, step := range steps {
		if cycle := visit(step.Name); cycle != "" {
			return cycle
		}
	}
	return ""
}

// ---- Keys and the deadline in the context ---------------------------------------------------------------------

type stepKeyContext struct{}

type deadlineContext struct{}

// StepKey is the stable key of the step that is running: the same when the step runs again, after a retry or a
// crash. Give it to the other service as the idempotency key of the call, so the call has one effect (rule 28).
// The undo of a step gets the same key as its step.
func StepKey(ctx context.Context) string {
	key, _ := ctx.Value(stepKeyContext{}).(string)
	return key
}

func sagaDeadline(ctx context.Context) (time.Time, bool) {
	deadline, _ := ctx.Value(deadlineContext{}).(time.Time)
	return deadline, !deadline.IsZero()
}

// errDeadline means the saga's deadline has passed, or a wait would pass it.
var errDeadline = fmt.Errorf("%w: the saga's deadline has passed", platform.ErrTimeout)

// lock returns the in-process lock of a key, so two requests with the same key run one saga.
func (runtime *Runtime) lock(key string) *sync.Mutex {
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	if runtime.keys[key] == nil {
		runtime.keys[key] = &sync.Mutex{}
	}
	return runtime.keys[key]
}

// ---- Running ---------------------------------------------------------------------------------------------------

// Run starts the saga for a tenant and an idempotency key, or returns the answer of the run with that key. A run
// stopped by a crash continues. The same key with a different fingerprint gives ErrDifferentRequest (422). A failed
// saga answers its failure, the first time and every time after.
func (runner *Runner[S]) Run(ctx context.Context, tenant string, key string, fingerprint string, state S) (int, json.RawMessage, error) {
	return runner.run(ctx, tenant, key, fingerprint, false, func(platform.Tx) (S, error) { return state, nil })
}

func (runner *Runner[S]) run(ctx context.Context, tenant string, key string, fingerprint string, readOnly bool, begin func(platform.Tx) (S, error)) (int, json.RawMessage, error) {
	if (runner.scope.regional && tenant != "") || (!runner.scope.regional && !validTenant(tenant)) {
		return 0, nil, errReservedTenant
	}
	storageTenant := runner.scope.storageTenant(tenant)
	if key == "" {
		return 0, nil, platform.FieldError{Field: "Idempotency-Key", Message: "is required"}
	}
	name := runner.saga.Name + "/" + key
	lock := runner.runtime.lock(storageTenant + "|" + sagaTable + "|" + name)
	lock.Lock()
	defer lock.Unlock()
	var record sagaRecord
	insert := func(tx *traced) error {
		_, err := tx.raw.Put(sagaTable, name, record, platform.Absent)
		return err
	}
	fresh := false
	initialize := func(transaction *traced) error {
		tx := transaction.raw
		if err := tx.Lock(sagaTable, name); err != nil {
			return err
		}
		err := loadSagaRecord(tx, storageTenant, name, &record)
		if err == nil {
			if ownerError := checkReplayPrincipal(ctx, record.Principal); ownerError != nil {
				return ownerError
			}
			if record.Fingerprint != fingerprint {
				return ErrDifferentRequest
			}
			return nil
		}
		if !errors.Is(err, platform.ErrNotFound) {
			return err
		}
		state, err := begin(transaction)
		if err != nil {
			return err
		}
		initial, err := encodeState(state)
		if err != nil {
			return err
		}
		principal, _ := ctx.Value(replayPrincipalKey{}).(string)
		record = sagaRecord{
			ID: NewID(), Saga: runner.saga.Name, Key: key, Tenant: storageTenant, TraceID: platform.TraceID(ctx),
			Principal:   principal,
			Fingerprint: fingerprint, Status: sagaRunning, Deadline: runner.runtime.Deps.Clock.Now().Add(runner.saga.Deadline),
			State: initial, Done: []string{}, Undone: []string{},
		}
		if readOnly {
			fresh = true
			return nil
		}
		return insert(transaction)
	}
	var err error
	if readOnly {
		// Pin the document lock across the read and insert, releasing it before any step.
		locker, ok := runner.runtime.Deps.Store.(documentLocker)
		if !ok {
			return 0, nil, errors.New("saga BeginRead requires a store with document locking")
		}
		err = locker.WithDocumentLock(ctx, storageTenant, sagaTable, name, func(locked context.Context) error {
			scope := runner.scope
			scope.readOnly = true
			if readErr := runner.runtime.transaction(scope.context(locked), tenant, initialize); readErr != nil || !fresh {
				return readErr
			}
			return runner.runtime.transaction(runner.scope.context(locked), tenant, insert)
		})
	} else {
		err = runner.runtime.transaction(runner.scope.context(ctx), tenant, initialize)
	}
	if err != nil {
		return 0, nil, err
	}
	return runner.drive(ctx, &record)
}

// drive takes a stored run to its end: completed, or compensated.
func (runner *Runner[S]) drive(ctx context.Context, record *sagaRecord) (int, json.RawMessage, error) {
	ctx = runner.runtime.metricContext(ctx, runner.scope)
	if record.TraceID != "" {
		ctx = platform.WithTrace(ctx, record.TraceID)
	}
	switch record.Status {
	case sagaCompleted:
		if record.AnswerJSON != "" {
			return record.AnswerStatus, json.RawMessage(record.AnswerJSON), nil
		}
		return record.AnswerStatus, record.Answer, nil
	case sagaCompensated:
		return 0, nil, Status{record.FailureStatus, record.Failure}
	case sagaCompensating:
		return 0, nil, runner.compensate(ctx, record, Status{record.FailureStatus, record.Failure})
	}
	if failure := runner.forward(ctx, record); failure != nil {
		return 0, nil, runner.fail(ctx, record, failure)
	}
	if !runner.runtime.Deps.Clock.Now().Before(record.Deadline) {
		return 0, nil, runner.fail(ctx, record, errDeadline)
	}
	status, answer, err := runner.finish(ctx, record)
	if err != nil {
		return 0, nil, runner.fail(ctx, record, err)
	}
	return status, answer, nil
}

type outcome struct {
	step    string
	before  map[string]json.RawMessage
	after   map[string]json.RawMessage
	err     error
	crashed any
}

// forward runs the steps that are not done. A step starts when the steps it comes after are done. After a failure
// no step starts, and the steps already running are waited for, so the ones that succeed are undone too. A panic in
// a step is a crash: the saga stops where it is, and Recover continues it.
func (runner *Runner[S]) forward(ctx context.Context, record *sagaRecord) error {
	ctx = context.WithValue(ctx, deadlineContext{}, record.Deadline)
	ctx = runner.runtime.serviceContext(ctx)
	done := map[string]bool{}
	for _, name := range record.Done {
		done[name] = true
	}
	started := map[string]bool{}
	results := make(chan outcome)
	running := 0
	var failure error
	var crash any
	start := func() {
		for _, step := range runner.saga.Steps {
			if done[step.Name] || started[step.Name] || !all(step.After, done) {
				continue
			}
			started[step.Name] = true
			running++
			before := copyState(record.State)
			stepCtx := context.WithValue(ctx, stepKeyContext{}, record.ID+"/"+step.Name)
			go runner.attempt(stepCtx, step, before, results)
		}
	}
	start()
	for running > 0 {
		result := <-results
		running--
		switch {
		case result.crashed != nil:
			if crash == nil {
				crash = result.crashed
			}
		case result.err != nil:
			if failure == nil {
				failure = result.err
			}
		default:
			if err := merge(record.State, result.before, result.after, result.step); err != nil {
				if failure == nil {
					failure = err
				}
				continue
			}
			record.Done = append(record.Done, result.step)
			done[result.step] = true
			if err := runner.save(ctx, record); err != nil && failure == nil {
				failure = err
			}
		}
		if failure == nil && crash == nil {
			start()
		}
	}
	if crash != nil {
		panic(crash)
	}
	if failure == nil && len(done) < len(runner.saga.Steps) {
		failure = errors.New("saga: steps are left that can never start")
	}
	return failure
}

// attempt runs one step with its policy. Each attempt starts from a fresh copy of the state.
func (runner *Runner[S]) attempt(ctx context.Context, step Step[S], before map[string]json.RawMessage, results chan<- outcome) {
	ctx = runner.runtime.serviceContext(ctx)
	var span trace.Span
	if runner.runtime.Deps.Tracer != nil {
		ctx, span = runner.runtime.startSagaSpan(ctx, runner.saga.Name, step.Name, false)
	}
	result := outcome{step: step.Name, before: before}
	defer func() {
		if crashed := recover(); crashed != nil {
			result.crashed = crashed
		}
		finishErrSpan(span, result.err)
		results <- result
	}()
	result.after, result.err = runService(ctx, nil, step.Policy, runner.runtime.Breaker(step.Policy.Dependency, step.Policy.Failures, step.Policy.Cooldown), true, func(ctx context.Context) (map[string]json.RawMessage, error) {
		state, err := decodeState[S](before)
		if err != nil {
			return nil, err
		}
		if err := step.Do(ctx, &state); err != nil {
			return nil, err
		}
		return encodeState(state)
	}, step.Transient)
}

// finish runs Finish and stores the answer with the saga, in one transaction.
func (runner *Runner[S]) finish(ctx context.Context, record *sagaRecord) (int, json.RawMessage, error) {
	state, err := decodeState[S](record.State)
	if err != nil {
		return 0, nil, err
	}
	completed := *record
	var answer json.RawMessage
	tenant := record.Tenant
	if runner.scope.regional {
		tenant = ""
	}
	caller := platform.Identity{Tenant: tenant}
	kind, principal, _ := strings.Cut(record.Principal, ":")
	switch kind {
	case "user":
		caller.UserID = principal
	case "partner":
		caller.Partner = principal
	}
	ctx = context.WithValue(runner.scope.context(ctx), sagaCallerKey{}, caller)
	err = runner.runtime.transaction(ctx, tenant, func(tx *traced) error {
		code, body, finishError := runner.saga.Finish(ctx, tx, record.ID, state)
		if finishError != nil {
			return finishError
		}
		encoded, encodingError := json.Marshal(body)
		if encodingError != nil {
			return encodingError
		}
		completed.Status, completed.AnswerStatus, completed.AnswerJSON = sagaCompleted, code, string(encoded)
		answer = encoded
		_, writeError := tx.raw.Put(sagaTable, record.Saga+"/"+record.Key, completed, platform.Any)
		return writeError
	})
	if err != nil {
		return 0, nil, err
	}
	*record = completed
	runner.log(ctx, "saga.completed", record.Tenant, record.AnswerStatus, map[string]any{"saga": record.Saga, "id": record.ID})
	return record.AnswerStatus, answer, nil
}

// fail stores the failure, then undoes the steps. It returns the failure's safe answer.
func (runner *Runner[S]) fail(ctx context.Context, record *sagaRecord, cause error) error {
	code, message := Answer(cause)
	record.Status, record.FailureStatus, record.Failure = sagaCompensating, code, message
	runner.log(ctx, "saga.failed", record.Tenant, code, map[string]any{"saga": record.Saga, "id": record.ID, "cause": safeReason(cause)})
	if err := runner.save(ctx, record); err != nil {
		return err
	}
	return runner.compensate(ctx, record, Status{code, message})
}

// compensate undoes the done steps in reverse order of finishing, each once. It runs on a context that the
// request's end and the saga's deadline cannot cancel, so an undo is never cut short. An undo that keeps failing
// leaves the saga compensating; Recover tries again from that undo.
func (runner *Runner[S]) compensate(ctx context.Context, record *sagaRecord, answer Status) error {
	ctx = runner.runtime.metricContext(ctx, runner.scope)
	ctx = context.WithValue(context.WithoutCancel(ctx), deadlineContext{}, time.Time{})
	state, err := decodeState[S](record.State)
	if err != nil {
		return err
	}
	for index := len(record.Done) - 1; index >= 0; index-- {
		name := record.Done[index]
		step := runner.steps[name]
		if slices.Contains(record.Undone, name) {
			continue
		}
		if step.Undo != nil {
			undoCtx := context.WithValue(ctx, stepKeyContext{}, record.ID+"/"+name)
			undoCtx = runner.runtime.serviceContext(undoCtx)
			var undoSpan trace.Span
			if runner.runtime.Deps.Tracer != nil {
				undoCtx, undoSpan = runner.runtime.startSagaSpan(undoCtx, runner.saga.Name, name, true)
			}
			_, err := runService(undoCtx, nil, step.Policy, runner.runtime.Breaker(step.Policy.Dependency, step.Policy.Failures, step.Policy.Cooldown), true, func(ctx context.Context) (struct{}, error) {
				return struct{}{}, step.Undo(ctx, state)
			}, step.Transient)
			finishErrSpan(undoSpan, err)
			if err != nil {
				runner.log(ctx, "saga.stuck", record.Tenant, answer.Code, map[string]any{"saga": record.Saga, "id": record.ID, "step": name, "cause": safeReason(err)})
				return answer
			}
		}
		record.Undone = append(record.Undone, name)
		if err := runner.save(ctx, record); err != nil {
			return answer
		}
	}
	record.Status = sagaCompensated
	if err := runner.save(ctx, record); err != nil {
		return answer
	}
	runner.log(ctx, "saga.compensated", record.Tenant, answer.Code, map[string]any{"saga": record.Saga, "id": record.ID, "undone": record.Undone})
	return answer
}

// save stores the run, scoped to its tenant.
func (runner *Runner[S]) save(ctx context.Context, record *sagaRecord) error {
	return runner.runtime.Deps.Store.Transaction(context.WithoutCancel(ctx), platform.TxOptions{Tenant: record.Tenant}, func(tx platform.Tx) error {
		_, err := tx.Put(sagaTable, record.Saga+"/"+record.Key, *record, platform.Any)
		return err
	})
}

// ---- Recovery (rule 27) ------------------------------------------------------------------------------------------

// Recover finishes or undoes every saga run that a crash stopped, for every tenant. A run whose deadline has passed
// is undone. The service runs recovery during Start.
func (runtime *Runtime) Recover(ctx context.Context) error {
	runtime.mutex.Lock()
	names := make([]string, 0, len(runtime.sagas))
	for name := range runtime.sagas {
		names = append(names, name)
	}
	runtime.mutex.Unlock()
	sort.Strings(names)
	var errs []error
	for _, name := range names {
		runtime.mutex.Lock()
		saga := runtime.sagas[name]
		runtime.mutex.Unlock()
		if saga == nil {
			continue
		}
		if err := saga.recover(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (runner *Runner[S]) recover(ctx context.Context) error {
	type documentScope struct{ tenant, key string }
	var unfinished []documentScope
	var errs []error
	// The one read across tenants: it only finds the runs. Every change below is scoped to the run's tenant.
	err := runner.runtime.Deps.Store.Transaction(ctx, platform.TxOptions{Tenant: platform.EveryTenant, ReadOnly: true}, func(tx platform.Tx) error {
		documents, ok := tx.(interface {
			ScanDocuments(string, string, func(string, string, json.RawMessage) bool) error
		})
		if !ok {
			return errors.New("saga recovery requires document scans with stored tenants")
		}
		return documents.ScanDocuments(sagaTable, "", func(tenant string, key string, encoded json.RawMessage) bool {
			var record sagaRecord
			if json.Unmarshal(encoded, &record) == nil && record.Saga == runner.saga.Name &&
				(record.Status == sagaRunning || record.Status == sagaCompensating) {
				if record.Tenant != tenant || (runner.scope.regional && tenant != regionalTenant) || (!runner.scope.regional && !validTenant(tenant)) {
					errs = append(errs, errSagaTenantMismatch)
				} else {
					unfinished = append(unfinished, documentScope{tenant: tenant, key: key})
				}
			}
			return true
		})
	})
	if err != nil {
		return err
	}
	for _, found := range unfinished {
		errs = append(errs, runner.resume(ctx, found.tenant, found.key))
	}
	return errors.Join(errs...)
}

// resume continues one stopped run and reports an undo that still fails.
func (runner *Runner[S]) resume(ctx context.Context, tenant string, name string) error {
	lock := runner.runtime.lock(tenant + "|" + sagaTable + "|" + name)
	lock.Lock()
	defer lock.Unlock()
	var record sagaRecord
	err := runner.runtime.Deps.Store.Transaction(ctx, platform.TxOptions{Tenant: tenant}, func(tx platform.Tx) error {
		return loadSagaRecord(tx, tenant, name, &record)
	})
	if err != nil {
		return err
	}
	// A saga failure is a result of recovery. The record's status shows whether an undo still needs a retry.
	if record.Status == sagaRunning && !runner.runtime.Deps.Clock.Now().Before(record.Deadline) {
		_ = runner.fail(ctx, &record, errDeadline)
	} else {
		_, _, _ = runner.drive(ctx, &record)
	}
	if record.Status == sagaCompensating {
		return fmt.Errorf("saga %s %s: an undo still fails", record.Saga, record.ID)
	}
	return nil
}

// ---- State as JSON fields ---------------------------------------------------------------------------------------

func encodeState[S any](state S) (map[string]json.RawMessage, error) {
	encoded, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	fields := map[string]json.RawMessage{}
	return fields, json.Unmarshal(encoded, &fields)
}

func decodeState[S any](fields map[string]json.RawMessage) (S, error) {
	var state S
	encoded, err := json.Marshal(fields)
	if err != nil {
		return state, err
	}
	return state, json.Unmarshal(encoded, &state)
}

func copyState(fields map[string]json.RawMessage) map[string]json.RawMessage {
	copied := make(map[string]json.RawMessage, len(fields))
	for key, value := range fields {
		copied[key] = slices.Clone(value)
	}
	return copied
}

// merge applies the fields a step changed. A field that another step changed while this one ran is an error: two
// steps that run at the same time must change different fields.
func merge(current, before, after map[string]json.RawMessage, step string) error {
	changed := map[string]json.RawMessage{}
	for key, value := range after {
		if !bytes.Equal(before[key], value) {
			changed[key] = value
		}
	}
	for key := range before {
		if _, kept := after[key]; !kept {
			changed[key] = nil
		}
	}
	for key := range changed {
		if !bytes.Equal(current[key], before[key]) {
			return fmt.Errorf("saga: step %s and a step that ran at the same time both changed %s", step, key)
		}
	}
	for key, value := range changed {
		if value == nil {
			delete(current, key)
		} else {
			current[key] = value
		}
	}
	return nil
}

func all(names []string, done map[string]bool) bool {
	for _, name := range names {
		if !done[name] {
			return false
		}
	}
	return true
}

// requestContext marks a saga that runs inside a request: the request writes the one log line (rule 22). A saga that
// Recover runs has no request, so it writes its own line.
type requestContext struct{}

func (runner *Runner[S]) log(ctx context.Context, event string, tenant string, status int, fields map[string]any) {
	if ctx.Value(requestContext{}) != nil {
		return
	}
	if runner.scope.regional {
		tenant = ""
	}
	runner.runtime.Log(ctx, event, tenant, status, fields)
}
