// Package platform is the service contracts shared library: the primitives every feature uses. It gives mechanisms
// (a store with transactions and locks, a queue, clients, a clock, identity, tracing), never policies. Policies
// (idempotency, circuit breakers, retries, rate limits, dead letters) are written per feature.
package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ---- Errors ----------------------------------------------------------------------------------------------------

var (
	// ErrUnavailable: a downstream service did not answer, or answered 5xx. A retry may help.
	ErrUnavailable = errors.New("downstream unavailable")
	// ErrTimeout: a downstream call took too long. A retry may help.
	ErrTimeout = errors.New("downstream timeout")
	// ErrRejected: a downstream service refused the request. A retry never helps.
	ErrRejected = errors.New("downstream rejected")
	// ErrDeferJob returns work to the queue without consuming an attempt.
	ErrDeferJob = errors.New("defer job")
	// ErrConflict: a write expected a version that is not the current one.
	ErrConflict = errors.New("version conflict")
	// ErrGuarded reports a write refused because an open flow guards the row.
	ErrGuarded = errors.New("row is guarded by an open flow")
	// ErrRetryTransaction reports a transaction that PostgreSQL requires the caller to rerun.
	ErrRetryTransaction = fmt.Errorf("%w: retry the transaction", ErrConflict)
	// ErrRegionalLockLost reports that a file import no longer owns its session lock.
	ErrRegionalLockLost = fmt.Errorf("%w: regional lock lost", ErrUnavailable)
	// ErrNotFound: no row with that key.
	ErrNotFound = errors.New("not found")
	// ErrLeaseLost reports an expired or superseded scheduled invocation.
	ErrLeaseLost = errors.New("schedule lease lost")
	// ErrUnauthenticated reports invalid or missing authentication.
	ErrUnauthenticated = errors.New("unauthenticated")
	// ErrMalformedPush reports an invalid push envelope.
	ErrMalformedPush = errors.New("malformed push envelope")
)

// FieldError names the argument that broke a validation rule.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// Error describes the invalid field.
func (fieldError FieldError) Error() string { return fieldError.Field + ": " + fieldError.Message }

// ---- Tracing and logs -------------------------------------------------------------------------------------------

type traceKey struct{}

// WithTrace returns a context that carries a trace id.
func WithTrace(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceKey{}, traceID)
}

// TraceID returns the context's trace id, or "".
func TraceID(ctx context.Context) string {
	traceID, _ := ctx.Value(traceKey{}).(string)
	return traceID
}

// TraceHeader is the request header that carries the trace id.
const TraceHeader = "X-Trace-Id"

// Logger writes one line per operation. Every line carries the trace id. Never a token or a credential.
type Logger interface {
	Log(ctx context.Context, event string, fields map[string]any)
}

// RequestLogger is an optional fast path for structured HTTP request logs without per-request map allocation.
type RequestLogger interface {
	LogRequest(ctx context.Context, event, tenant string, status int, route, caller string)
}

// ---- HTTP helpers ------------------------------------------------------------------------------------------------

var jsonNewline = []byte{'\n'}

type jsonWriteBuffer struct {
	buf bytes.Buffer
	enc *json.Encoder
}

var jsonWritePool = sync.Pool{
	New: func() any {
		w := &jsonWriteBuffer{}
		w.enc = json.NewEncoder(&w.buf)
		return w
	},
}

type errorPayload struct {
	Error string `json:"error"`
}

// WriteJSON writes a JSON answer.
func WriteJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	if raw, ok := body.(json.RawMessage); ok && len(raw) > 0 {
		_, _ = writer.Write(raw)
		_, _ = writer.Write(jsonNewline)
		return
	}
	pooled, _ := jsonWritePool.Get().(*jsonWriteBuffer)
	pooled.buf.Reset()
	err := pooled.enc.Encode(body)
	if err == nil {
		_, _ = writer.Write(pooled.buf.Bytes())
		if pooled.buf.Cap() <= 64<<10 {
			pooled.buf.Reset()
			jsonWritePool.Put(pooled)
		}
	}
}

// WriteStatus writes the safe public status envelope for tracked work.
func WriteStatus(writer http.ResponseWriter, status Status) {
	// A stored time comes back in the time zone of the process. The answer must not depend on it.
	status.AcceptedAt = status.AcceptedAt.UTC()
	for _, moment := range []**time.Time{&status.StartedAt, &status.FinishedAt, &status.ExpiresAt} {
		if *moment != nil {
			utc := (*moment).UTC()
			*moment = &utc
		}
	}
	WriteJSON(writer, http.StatusOK, status)
}

// WriteError writes {"error": message}.
func WriteError(writer http.ResponseWriter, status int, message string) {
	WriteJSON(writer, status, errorPayload{Error: message})
}
