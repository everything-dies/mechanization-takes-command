// Package factory runs the policies that wire feature contracts to platform capabilities.
package factory

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/store"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Runtime holds the state that lives as long as the service: breakers and rate limits are shared by all requests.
type Runtime struct {
	Deps            platform.Dependencies
	FlagDefault     func(string) any
	hasService      func(string) bool
	Caches          AnswerCaches
	outboxRoutes    map[string][]string
	featureEvents   map[string][]string
	outboxAttempts  map[string]int
	flowRelays      map[string]flowRelay
	mutex           sync.Mutex
	breakers        map[string]*Breaker
	limiters        map[string]*Limiter
	sagas           map[string]recoverer
	keys            map[string]*sync.Mutex
	flagDefaults    atomic.Int64
	unitDuration    metric.Float64Histogram
	outsideDuration metric.Float64Histogram
	metrics         sync.Map
}

// New returns a runtime over the platform's dependencies.
func New(deps platform.Dependencies) *Runtime {
	runtime := &Runtime{Deps: deps, breakers: map[string]*Breaker{}, limiters: map[string]*Limiter{}, sagas: map[string]recoverer{}, keys: map[string]*sync.Mutex{}}
	runtime.flowRelays = make(map[string]flowRelay)
	if deps.Meter != nil {
		for _, name := range []string{"flag_defaults_total", "store_retries_total"} {
			runtime.metrics.Store(name, counter(deps.Meter, name))
		}
		runtime.unitDuration = durationHistogram(deps.Meter, "unit_duration_seconds")
		runtime.outsideDuration = durationHistogram(deps.Meter, "outside_call_duration_seconds")
	}
	return runtime
}

func validTenant(tenant string) bool {
	return tenant != "" && tenant != platform.EveryTenant && tenant != regionalTenant
}

var errReservedTenant = Forbidden("a city tenant is required")

func (runtime *Runtime) transaction(ctx context.Context, tenant string, work func(*traced) error) error {
	scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
	regionalRead := tenant == platform.EveryTenant && scope.everyTenant && scope.readOnly
	if !validTenant(tenant) && !regionalRead && (tenant != "" || !scope.regional) {
		return errReservedTenant
	}
	var span trace.Span
	if runtime.Deps.Tracer != nil {
		ctx, span = runtime.startTxSpan(ctx, scope, tenant)
	}
	options := platform.TxOptions{Tenant: scope.storageTenant(tenant), ReadOnly: scope.readOnly, Scan: scope.scan, Isolation: scope.isolation}
	attempt := func() error {
		return runtime.Deps.Store.Transaction(ctx, options, func(raw platform.Tx) error {
			tx := &traced{raw: raw, ctx: ctx, tenant: tenant, shared: scope.shared, feature: scope.name, runtime: runtime}
			tx.RelationalAccess = store.ForwardRelationalAccess(raw)
			if runtime.Deps.Meter != nil {
				tx.RelationalAccess = tx.WithRowRecorder(tx.recordRows)
			}
			err := work(tx)
			if err == nil {
				if lease, ok := ctx.Value(scheduleLeaseKey{}).(platform.Lease); ok {
					err = ctx.Err()
					if err == nil {
						err = runtime.Deps.Schedules.Check(ctx, raw, lease)
					}
				}
			}
			tx.publishMutex.Lock()
			defer tx.publishMutex.Unlock()
			if tx.firstStageError != nil {
				return tx.firstStageError
			}
			return err
		})
	}
	var err error
	if scope.isolation == platform.Serializable {
		err = runtime.retrySerializable(ctx, scope.retries, attempt)
	} else {
		err = attempt()
	}
	if err != nil && runtime.Deps.Meter != nil && errors.Is(err, platform.ErrGuarded) {
		runtime.Count(ctx, "flow_guard_conflicts_total")
	}
	finishErrSpan(span, err)
	return err
}

// ---- Errors that carry their answer -------------------------------------------------------------------------

// Status is an error that knows its HTTP status. Its message is safe to show (rule 20).
type Status struct {
	Code    int
	Message string
}

func (status Status) Error() string { return status.Message }

// Forbidden is the error a contract returns when the caller may not act (403).
func Forbidden(message string) error { return Status{http.StatusForbidden, message} }

// NotFound is the error a contract returns when the resource does not exist, or belongs to another tenant (404).
func NotFound(message string) error { return Status{http.StatusNotFound, message} }

// Conflict is the error a contract returns when the request is valid but the state forbids it (409).
func Conflict(message string) error { return Status{http.StatusConflict, message} }

// Unprocessable is the error a contract returns when a valid request cannot be done (422).
func Unprocessable(message string) error { return Status{http.StatusUnprocessableEntity, message} }

// Answer maps any error to its status and a safe message (rules 12, 15, 20).
func Answer(err error) (int, string) {
	var status Status
	problem, isProblem := problemDetails(err)
	var field platform.FieldError
	switch {
	case err == nil:
		return http.StatusOK, ""
	case isProblem:
		return problem.Status, problem.Message
	case errors.As(err, &status):
		return status.Code, status.Message
	case errors.As(err, &field):
		return http.StatusBadRequest, field.Error()
	case errors.Is(err, ErrBreakerOpen), errors.Is(err, ErrNewerStateVersion), errors.Is(err, platform.ErrUnavailable),
		errors.Is(err, platform.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, "a service this needs is unavailable; try again later"
	case errors.Is(err, platform.ErrRejected):
		return http.StatusUnprocessableEntity, "the request was refused by a service it needs"
	case errors.Is(err, platform.ErrNotFound):
		return http.StatusNotFound, "not found"
	case errors.Is(err, platform.ErrGuarded):
		return http.StatusConflict, "the resource is guarded by an open flow"
	case errors.Is(err, platform.ErrConflict):
		return http.StatusConflict, "the resource changed; read it again"
	default:
		return http.StatusInternalServerError, "internal error"
	}
}

// ---- Trace, identity, logs ------------------------------------------------------------------------------------

// NewID returns a random id.
func NewID() string {
	var buffer [8]byte
	// rand.Read fills the buffer or terminates the process.
	_, _ = rand.Read(buffer[:])
	var encoded [16]byte
	hex.Encode(encoded[:], buffer[:])
	return string(encoded[:])
}

// Trace returns a context with the request's trace id, from X-Trace-Id or a new one (rule 21).
func Trace(ctx context.Context, request *http.Request) context.Context {
	traceID := strings.TrimSpace(request.Header.Get(platform.TraceHeader))
	if traceID == "" {
		traceID = NewID()
	}
	return platform.WithTrace(ctx, traceID)
}

// Identify reads the caller from the bearer token (rule 1).
func (runtime *Runtime) Identify(request *http.Request) (platform.Identity, error) {
	return runtime.identify(request.Context(), request)
}

func (runtime *Runtime) identify(ctx context.Context, request *http.Request) (platform.Identity, error) {
	if ctx.Err() != nil {
		return platform.Identity{}, platform.ErrUnavailable
	}
	scheme, token, found := strings.Cut(request.Header.Get("Authorization"), " ")
	token = strings.TrimSpace(token)
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return platform.Identity{}, Status{http.StatusUnauthorized, "missing or invalid token"}
	}
	if runtime.Deps.Tokens == nil {
		return platform.Identity{}, platform.ErrUnavailable
	}
	identity, err := runtime.Deps.Tokens.Verify(ctx, token)
	if ctx.Err() != nil || errors.Is(err, platform.ErrUnavailable) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return platform.Identity{}, platform.ErrUnavailable
	}
	if err != nil {
		return platform.Identity{}, Status{http.StatusUnauthorized, "missing or invalid token"}
	}
	return identity, nil
}

// Require checks that the caller has one of the roles (rule 2). No roles means any authenticated caller.
func Require(identity platform.Identity, roles []string) error {
	if len(roles) == 0 {
		return nil
	}
	for _, role := range roles {
		if identity.Has(role) {
			return nil
		}
	}
	return Forbidden("this role may not do this")
}

// Log writes the one log line of a request or a message (rules 4, 22).
func (runtime *Runtime) Log(ctx context.Context, event string, tenant string, status int, fields map[string]any) {
	line := make(map[string]any, len(fields)+2)
	line["tenant"] = tenant
	line["status"] = status
	for key, value := range fields {
		line[key] = value
	}
	runtime.Deps.Logger.Log(ctx, event, line)
}

func (runtime *Runtime) logRequest(ctx context.Context, event string, tenant string, status int, route string, caller string) {
	if fast, ok := runtime.Deps.Logger.(platform.RequestLogger); ok {
		fast.LogRequest(ctx, event, tenant, status, route, caller)
		return
	}
	runtime.Deps.Logger.Log(ctx, event, map[string]any{
		"tenant": tenant,
		"status": status,
		"route":  route,
		"caller": caller,
	})
}

// ---- HTTP answers ---------------------------------------------------------------------------------------------

// Reply writes a JSON answer, or the safe error answer.
func Reply(writer http.ResponseWriter, status int, body any) {
	platform.WriteJSON(writer, status, body)
}

// Fail writes the error's answer and returns its status.
func Fail(writer http.ResponseWriter, err error) int {
	status, message := Answer(err)
	var retry RetryAfter
	if errors.As(err, &retry) {
		writer.Header().Set("Retry-After", strconv.Itoa(retry.Seconds))
		status, message = http.StatusTooManyRequests, retry.Error()
	}
	if problem, ok := problemDetails(err); ok {
		platform.WriteJSON(writer, status, struct {
			Error          string `json:"error"`
			Code           string `json:"code,omitempty"`
			Field          string `json:"field,omitempty"`
			CurrentVersion int64  `json:"currentVersion,omitempty"`
			NextAction     string `json:"nextAction,omitempty"`
		}{message, problem.Code, problem.Field, problem.CurrentVersion, problem.NextAction})
	} else {
		platform.WriteError(writer, status, message)
	}
	return status
}

// Decode reads a JSON body into value. A wrong type names the field (rule from Validate's 400).
func Decode(request *http.Request, value any) ([]byte, error) {
	return DecodeLimit(request, value, 1<<20)
}

type decodeScratch struct {
	buf     bytes.Buffer
	limited io.LimitedReader
}

var decodeBufPool = sync.Pool{
	New: func() any { return new(decodeScratch) },
}

func decodeJSONLimit(body io.Reader, value any, limit int64) error {
	if limit <= 0 {
		return Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
	}
	scratch, _ := decodeBufPool.Get().(*decodeScratch)
	scratch.buf.Reset()
	scratch.limited.R = body
	scratch.limited.N = limit + 1
	defer func() {
		scratch.limited.R = nil
		if scratch.buf.Cap() <= 64<<10 {
			scratch.buf.Reset()
			decodeBufPool.Put(scratch)
		}
	}()
	if _, err := scratch.buf.ReadFrom(&scratch.limited); err != nil {
		var maxError *http.MaxBytesError
		if errors.As(err, &maxError) {
			return Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
		}
		return Status{http.StatusBadRequest, "the body cannot be read"}
	}
	raw := scratch.buf.Bytes()
	if int64(len(raw)) > limit {
		return Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
	}
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	if err := json.Unmarshal(raw, value); err != nil {
		var fieldError platform.FieldError
		if errors.As(err, &fieldError) {
			return fieldError
		}
		var typeError *json.UnmarshalTypeError
		if errors.As(err, &typeError) {
			return platform.FieldError{Field: typeError.Field, Message: "has the wrong type"}
		}
		return Status{http.StatusBadRequest, "the body is not valid JSON"}
	}
	return nil
}

// DecodeLimit reads one bounded JSON value and rejects a body with any excess bytes.
func DecodeLimit(request *http.Request, value any, limit int64) ([]byte, error) {
	if limit <= 0 {
		return nil, Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, limit+1))
	if err != nil {
		var maxError *http.MaxBytesError
		if errors.As(err, &maxError) {
			return nil, Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
		}
		return nil, Status{http.StatusBadRequest, "the body cannot be read"}
	}
	if int64(len(raw)) > limit {
		return nil, Status{http.StatusRequestEntityTooLarge, "the body exceeds its size limit"}
	}
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	if err := json.Unmarshal(raw, value); err != nil {
		var fieldError platform.FieldError
		if errors.As(err, &fieldError) {
			return nil, fieldError
		}
		var typeError *json.UnmarshalTypeError
		if errors.As(err, &typeError) {
			return nil, platform.FieldError{Field: typeError.Field, Message: "has the wrong type"}
		}
		return nil, Status{http.StatusBadRequest, "the body is not valid JSON"}
	}
	return raw, nil
}

// DecodeTable reads bounded CSV rows from plain or gzip-compressed input.
func DecodeTable(reader io.Reader, maxBytes int64, maxRows int) ([][]string, error) {
	if maxBytes <= 0 || maxRows <= 0 {
		return nil, platform.FieldError{Field: "file", Message: "has invalid limits"}
	}
	buffered := bufio.NewReader(reader)
	magic, err := buffered.Peek(2)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if bytes.Equal(magic, []byte{0x1f, 0x8b}) {
		compressed, err := gzip.NewReader(buffered)
		if err != nil {
			if errors.Is(err, gzip.ErrHeader) || errors.Is(err, io.ErrUnexpectedEOF) {
				err = platform.FieldError{Field: "file", Message: "is not valid gzip"}
			}
			return nil, err
		}
		defer func() { _ = compressed.Close() }()
		return decodeCSV(compressed, maxBytes, maxRows)
	}
	return decodeCSV(buffered, maxBytes, maxRows)
}

func decodeCSV(source io.Reader, maxBytes int64, maxRows int) ([][]string, error) {
	if maxBytes <= 0 || maxRows <= 0 {
		return nil, platform.FieldError{Field: "file", Message: "has invalid limits"}
	}
	readLimit := maxBytes
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	limited := &limitCounter{reader: io.LimitReader(source, readLimit)}
	decoder := csv.NewReader(limited)
	decoder.FieldsPerRecord = -1
	rows := make([][]string, 0)
	for {
		row, err := decoder.Read()
		if errors.Is(err, io.EOF) {
			if limited.count > maxBytes {
				return nil, Status{http.StatusRequestEntityTooLarge, "the file exceeds its decompressed size limit"}
			}
			return rows, nil
		}
		if err != nil {
			if limited.count > maxBytes {
				return nil, Status{http.StatusRequestEntityTooLarge, "the file exceeds its decompressed size limit"}
			}
			if limited.failure != nil {
				return nil, limited.failure
			}
			if _, malformed := errors.AsType[*csv.ParseError](err); malformed {
				err = platform.FieldError{Field: "file", Message: "is not valid CSV"}
			}
			return nil, err
		}
		rows = append(rows, row)
		if len(rows) > maxRows {
			return nil, platform.FieldError{Field: "file", Message: "has too many rows"}
		}
	}
}

type limitCounter struct {
	reader  io.Reader
	count   int64
	failure error
}

func (reader *limitCounter) Read(buffer []byte) (int, error) {
	count, err := reader.reader.Read(buffer)
	reader.count += int64(count)
	if err != nil && err != io.EOF {
		reader.failure = err
	}
	return count, err
}

// IfMatch reads the version the caller expects (rule 7). A missing header gives 428.
func IfMatch(request *http.Request) (int64, error) {
	header := strings.Trim(strings.TrimSpace(request.Header.Get("If-Match")), `"`)
	if header == "" {
		return 0, Status{http.StatusPreconditionRequired, "If-Match is required"}
	}
	version, err := strconv.ParseInt(header, 10, 64)
	if err != nil || version < 0 {
		return 0, Status{http.StatusBadRequest, "If-Match must be a version number"}
	}
	return version, nil
}

// ---- Idempotency (rule 9) -------------------------------------------------------------------------------------

// Fingerprint is a stable hash of what makes two requests the same.
func Fingerprint(value any) string {
	// Keep the hash of empty bytes when the value cannot be encoded.
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type stored struct {
	Principal   string          `json:"principal,omitempty"`
	Fingerprint string          `json:"fingerprint"`
	Status      int             `json:"status"`
	Body        json.RawMessage `json:"body,omitempty"` // answers stored before BodyJSON
	BodyJSON    string          `json:"bodyJSON,omitempty"`
}

const idempotencyTable = documents.Idempotency

// ErrDifferentRequest means the same key was used with a different request (422).
var ErrDifferentRequest = Status{http.StatusUnprocessableEntity, "this Idempotency-Key was used for a different request"}

type replayPrincipalKey struct{}

func checkReplayPrincipal(ctx context.Context, storedPrincipal string) error {
	principal, _ := ctx.Value(replayPrincipalKey{}).(string)
	if storedPrincipal != principal {
		return Conflict("this Idempotency-Key cannot be reused by this principal")
	}
	return nil
}

// Check ownership before calling feature contracts. Once and Run check again under the write lock.
func (runtime *Runtime) prepareReplay(ctx context.Context, caller platform.Identity, scope featureScope, table, operation, key string) (context.Context, error) {
	var principal string
	switch {
	case caller.AgentID != "":
		principal = caller.Principal()
	case caller.Partner != "":
		principal = "partner:" + caller.Partner
	case caller.UserID != "":
		principal = "user:" + caller.UserID
	default:
		return ctx, Status{http.StatusUnauthorized, "missing principal"}
	}
	ctx = context.WithValue(ctx, replayPrincipalKey{}, principal)
	if key == "" {
		return ctx, nil
	}
	scope.readOnly = true
	scope.isolation = ""
	err := runtime.transaction(scope.context(ctx), caller.Tenant, func(tx *traced) error {
		var record struct {
			Principal string `json:"principal"`
		}
		_, err := tx.raw.Get(table, operation+"/"+key, &record)
		if errors.Is(err, platform.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return checkReplayPrincipal(ctx, record.Principal)
	})
	return ctx, err
}

type documentLocker interface {
	WithDocumentLock(context.Context, string, string, string, func(context.Context) error) error
}

// Once runs work at most once per (tenant, operation, key). The first answer is stored in the same transaction as
// the work. A repeat by the same principal returns the stored answer. Concurrent requests wait on the key's lock.
func (runtime *Runtime) Once(ctx context.Context, tenant string, operation string, key string, fingerprint string,
	work func(tx platform.Tx) (int, any, error)) (int, json.RawMessage, error) {
	return runtime.once(ctx, tenant, operation, key, fingerprint, work, nil)
}

func (runtime *Runtime) once(ctx context.Context, tenant string, operation string, key string, fingerprint string,
	work func(tx platform.Tx) (int, any, error), replay func(platform.Tx, json.RawMessage) error) (int, json.RawMessage, error) {
	if key == "" {
		return 0, nil, platform.FieldError{Field: "Idempotency-Key", Message: "is required"}
	}
	var status int
	var body json.RawMessage
	name := operation + "/" + key
	execute := func(ctx context.Context) error {
		return runtime.transaction(ctx, tenant, func(tx *traced) error {
			if err := tx.raw.Lock(idempotencyTable, name); err != nil {
				return err
			}
			var previous stored
			if _, err := tx.raw.Get(idempotencyTable, name, &previous); err == nil {
				if ownerError := checkReplayPrincipal(ctx, previous.Principal); ownerError != nil {
					return ownerError
				}
				if previous.Fingerprint != fingerprint {
					return ErrDifferentRequest
				}
				status, body = previous.Status, previous.Body
				if previous.BodyJSON != "" {
					body = json.RawMessage(previous.BodyJSON)
				}
				if replay != nil {
					return replay(tx, body)
				}
				return nil
			} else if !errors.Is(err, platform.ErrNotFound) {
				return err
			}
			code, answer, err := work(tx)
			if err != nil {
				return err
			}
			encoded, err := json.Marshal(answer)
			if err != nil {
				return err
			}
			status, body = code, encoded
			principal, _ := ctx.Value(replayPrincipalKey{}).(string)
			_, err = tx.raw.Put(idempotencyTable, name, stored{Principal: principal, Fingerprint: fingerprint, Status: code, BodyJSON: string(encoded)}, platform.Absent)
			return err
		})
	}
	scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
	locker, canPin := runtime.Deps.Store.(documentLocker)
	if scope.isolation == platform.Serializable && canPin {
		err := locker.WithDocumentLock(ctx, scope.storageTenant(tenant), idempotencyTable, name, execute)
		return status, body, err
	}
	err := execute(ctx)
	return status, body, err
}
