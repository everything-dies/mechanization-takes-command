package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"go.opentelemetry.io/otel/trace"
)

func (service *Service) route(route string, handler http.HandlerFunc) (err error) {
	// ServeMux reports both invalid patterns and conflicts by panicking during registration.
	defer func() {
		switch failure := recover().(type) {
		case nil:
		case error:
			err = fmt.Errorf("route %q: %w", route, failure)
		case string:
			err = fmt.Errorf("route %q: %s", route, failure)
		default:
			panic(failure)
		}
	}()
	service.mux.HandleFunc(route, handler)
	return nil
}

// ---- Settings from feature.json ----------------------------------------------------------------------------------

// Source supplies the path key and the document table or projection, when applicable.
type Source struct {
	Row   string
	Table string
	View  string
	Param string
}

// Allowance is the rate limit of one caller: Burst requests at once, refilled at Rate a second (rule 16).
type Allowance struct {
	Rate  float64
	Burst int
}

// Capacity is how much background work may wait, and how many workers do it (rule 17).
type Capacity struct {
	Waiting int
	Workers int
}

// TrackedSettings configures durable process admission and its generated status route.
type TrackedSettings struct {
	Route    string
	Attempts int
	Timeout  time.Duration
	Retain   time.Duration
}

// ---- An HTTP feature ----------------------------------------------------------------------------------------------

// Endpoint is one HTTP feature. I is the input, R the resource (struct{} when there is none), O the output. The
// build fills the settings from feature.json and the functions from contracts.go. Exactly one of Steps, Apply,
// Claim, Process and the list reader is set.
type Endpoint[I, R, O any] struct {
	Name          string
	Route         string // "POST /tariff-approvals/{id}"
	Roles         []string
	Status        int
	Allowance     *Allowance
	Tenant        TenantSource
	Permission    string
	Shared        []string
	Resource      *Source
	Row           *RowSource[R]
	ReadOnly      bool
	Cache         *CacheSettings
	Scan          int
	Isolation     platform.Isolation
	Retries       int
	Flags         []string
	Idempotent    bool
	Policies      map[string]Policy
	Capacity      *Capacity
	Tracked       *TrackedSettings
	FanoutTenants bool
	Replay        *ReplaySettings
	Environments  []platform.Environment // nil allows every environment
	RegionSwitch  bool                   // requires the deployment switch for Name
	Request       Request
	Response      Response
	AuditSettings AuditSettings
	Audit         func(I, O) Change

	RequireMFA           bool
	MaxAuthAge           time.Duration
	DenyAgents           bool
	DenyDelegated        bool
	CheckAccess          CheckAccessFunc
	AccessAudit          bool
	AccessAuditMandatory bool

	PartnerMaxSkew time.Duration

	Bind          func(input *I, request *http.Request) error // path and query parameters
	Validate      func(input I) error
	Parse         func(file File, input *I) error
	Format        func(output O) (Download, error)
	Restrict      func(flags Flags, input I) error
	Authorize     func(caller platform.Identity, resource R, input I) error
	Same          func(input I) any
	Transient     Transient
	Steps         func(ctx context.Context, env Env, resource R, input I) (O, error)
	Apply         func(ctx context.Context, env Env, resource R, input I) (R, O, error)
	Claim         func(ctx context.Context, env Env, resource R, input I) (R, O, error)
	Process       func(ctx context.Context, env Env, input I) error
	Prepare       Preparation[I]
	ProcessResult func(context.Context, Env, I) (O, error)
	PrepareResult ResultPreparation[I, O]
	Files         []string
	ReadFiles     func(ctx context.Context, files platform.ReadFiles, input I, output *O) error
	Optional      func(ctx context.Context, resource R, input I, output *O) error
	list          func(*http.Request) (readList[I, O], error)
	cache         *answerCache
}

// ErrStale means the caller's version is not the current one (rule 7).
var ErrStale = Status{http.StatusPreconditionFailed, "the resource changed; read it again"}

// Serve declares the endpoint and its start-up gates.
func Serve[I, R, O any](runtime *Runtime, service *Service, endpoint Endpoint[I, R, O]) error {
	if err := endpoint.check(); err != nil {
		return fmt.Errorf("%s: %w", endpoint.Name, err)
	}
	if endpoint.Status == 0 {
		endpoint.Status = http.StatusOK
	}
	if endpoint.Cache != nil {
		if runtime.Deps.Clock == nil {
			return fmt.Errorf("%s: an answer cache needs a runtime clock", endpoint.Name)
		}
		endpoint.cache = runtime.Caches.register(endpoint.Name, *endpoint.Cache, runtime.Deps.Clock)
	}
	var limiter *Limiter
	if endpoint.Allowance != nil {
		limiter = runtime.Limiter(endpoint.Name, endpoint.Allowance.Rate, endpoint.Allowance.Burst)
	}

	var workers *Workers[job[I]]
	if endpoint.Process != nil && endpoint.Tracked == nil {
		workers = newWorkers(endpoint.Capacity.Waiting, endpoint.Capacity.Workers, func(_ context.Context, item job[I]) error {
			return endpoint.process(runtime, item)
		})
	}
	scope := featureScope{name: endpoint.Name, regional: endpoint.Tenant.From == "none", shared: endpoint.Shared,
		readOnly: endpoint.ReadOnly || endpoint.Permission == "read", scan: endpoint.Scan,
		isolation: endpoint.Isolation, retries: endpoint.Retries}
	if endpoint.Tracked != nil {
		scope.isolation = ""
	}
	handler := func(writer http.ResponseWriter, request *http.Request) {
		var started time.Time
		if runtime.Deps.Meter != nil {
			started = time.Now()
		}
		ctx := runtime.metricContext(Trace(request.Context(), request), scope)
		var span trace.Span
		if runtime.Deps.Tracer != nil {
			ctx, span = runtime.startHTTPSpan(ctx, request, endpoint.Name, endpoint.Route)
		}
		writer.Header().Set(platform.TraceHeader, platform.TraceID(ctx))
		var caller platform.Identity
		status := endpoint.serve(ctx, scope, runtime, limiter, workers, &caller, writer, request)
		finishHTTPSpan(span, caller.Tenant, status)
		runtime.recordRequest(ctx, started, status)
		runtime.logRequest(ctx, endpoint.Name, caller.Tenant, status, endpoint.Route, caller.UserID)
	}
	routes := []string{endpoint.Route}
	if endpoint.Tracked != nil {
		routes = append(routes, endpoint.Tracked.Route)
	}
	return service.declare(featureMount{
		name: endpoint.Name, environments: endpoint.Environments, regionSwitch: endpoint.RegionSwitch,
		partnerAuth: endpoint.PartnerMaxSkew != 0, hasFlags: len(endpoint.Flags) != 0,
		mount: func(active *Service) error {
			if workers != nil {
				active.workers = append(active.workers, workers)
			}
			if err := active.route(endpoint.Route, handler); err != nil {
				return err
			}
			if endpoint.Tracked != nil {
				if err := endpoint.registerTracked(runtime); err != nil {
					return err
				}
				return active.route(endpoint.Tracked.Route, func(writer http.ResponseWriter, request *http.Request) {
					endpoint.trackedStatus(runtime, writer, request)
				})
			}
			return nil
		},
	}, routes...)
}

func (endpoint Endpoint[I, R, O]) check() error {
	process := endpoint.Process != nil || endpoint.Prepare != nil || endpoint.ProcessResult != nil || endpoint.PrepareResult != nil
	if endpoint.Tracked == nil && (endpoint.Prepare != nil || endpoint.ProcessResult != nil || endpoint.PrepareResult != nil) {
		return errors.New("preparation and process results require tracked work")
	}
	works := 0
	for _, set := range []bool{
		endpoint.Steps != nil, endpoint.Apply != nil, endpoint.Claim != nil, endpoint.list != nil,
		endpoint.Process != nil, endpoint.Prepare != nil, endpoint.ProcessResult != nil, endpoint.PrepareResult != nil,
	} {
		if set {
			works++
		}
	}
	switch {
	case works != 1:
		return errors.New("exactly one of Steps, Apply, Claim, Process and list is needed")
	case (len(endpoint.Files) != 0) != (endpoint.ReadFiles != nil):
		return errors.New("files and ReadFiles must be declared together")
	case endpoint.ReadFiles != nil && (!endpoint.ReadOnly || endpoint.Steps == nil || endpoint.Idempotent || endpoint.Tenant.From == "none"):
		return errors.New("files requires tenant-scoped read-only Steps without idempotency")
	case endpoint.Validate == nil || endpoint.Authorize == nil:
		return errors.New("the Validate and Authorize contracts are needed")
	case endpoint.Cache != nil && (endpoint.Cache.TTL <= 0 || endpoint.Cache.Entries < 1):
		return errors.New("cache requires a positive ttl and entry count")
	case endpoint.Cache != nil && (!endpoint.ReadOnly && endpoint.Permission != "read" || endpoint.Idempotent || (endpoint.Steps == nil && endpoint.list == nil)):
		return errors.New("cache requires a read-only steps or list endpoint")
	case endpoint.Cache != nil && (endpoint.AuditSettings.Action != "" || endpoint.Audit != nil):
		return errors.New("a cached endpoint cannot record an audit, because a cache hit skips Steps and so skips the write")
	case endpoint.Permission == "read" && (endpoint.Apply != nil || endpoint.Claim != nil || process || endpoint.Idempotent):
		return errors.New("a writing endpoint cannot require only read permission")
	case (endpoint.Apply != nil || endpoint.Claim != nil) && (endpoint.Resource == nil || (endpoint.Resource.Table == "" && endpoint.Row == nil)):
		return errors.New("to change a resource with Apply or Claim, feature.json needs a document or row resource")
	case process && (endpoint.Capacity == nil || endpoint.Capacity.Waiting < 1 || endpoint.Resource != nil || endpoint.Idempotent && endpoint.Tracked == nil):
		return errors.New("a Process endpoint needs a capacity, and idempotency requires tracked work")
	case endpoint.Tracked != nil && (!process || endpoint.Tracked.Route == "" || endpoint.Tracked.Attempts < 1 || endpoint.Tracked.Timeout <= 0 || endpoint.Tracked.Retain <= 0):
		return errors.New("tracked settings require process work, a status route and positive attempts, timeout and retention")
	case endpoint.Tracked != nil && (endpoint.ReadOnly || endpoint.Capacity.Workers < 1):
		return errors.New("tracked process requires a writable transaction and positive workers")
	case endpoint.FanoutTenants && (endpoint.Tracked == nil || endpoint.Tenant.From != "none"):
		return errors.New("tenant fan-out requires a regional tracked process")
	case endpoint.Tracked != nil && endpoint.Request.Format == "multipart" && endpoint.Request.Bucket == "":
		return errors.New("tracked multipart requires a bucket")
	case endpoint.Tracked != nil && endpoint.Bind != nil && endpoint.Request.Format != "multipart" && endpoint.Tenant.From != "none":
		return errors.New("tracked process cannot use a Bind function")
	case endpoint.Replay != nil && (endpoint.Tracked == nil || !endpoint.Idempotent || endpoint.Permission != "write" ||
		endpoint.Tenant.From == "none" || endpoint.AuditSettings.Action == "" || endpoint.Audit == nil ||
		endpoint.Replay.Sink == "" || endpoint.Replay.MaxItems < 1 || endpoint.Replay.Attempts < 1 || endpoint.Replay.MaxAge < 0):
		return errors.New("replay requires an audited, idempotent tracked process with a city write grant, sink, and positive limits")
	case endpoint.list != nil && (endpoint.Resource != nil || endpoint.Idempotent || endpoint.Optional != nil):
		return errors.New("a list takes no resource, idempotent or optional")
	case endpoint.Optional != nil && endpoint.Idempotent:
		return errors.New("an idempotent feature stores its answer, so it cannot leave optional parts out")
	case endpoint.Isolation == platform.Serializable && (endpoint.Policies != nil || endpoint.Optional != nil):
		return errors.New("serializable isolation takes no calls or optional")
	case endpoint.Retries < 0:
		return errors.New("retries must be nonnegative")
	case endpoint.Row != nil && (endpoint.Resource == nil || endpoint.Resource.Table != "" || endpoint.Resource.View != ""):
		return errors.New("a row resource needs its own path parameter")
	case endpoint.Scan < 0:
		return errors.New("scan must be positive")
	case endpoint.Resource != nil && endpoint.Resource.Param == "":
		return errors.New("the resource needs the path parameter that holds its key")
	case endpoint.Request.Format != "" && endpoint.Request.Format != "json" && endpoint.Request.Format != "multipart" && endpoint.Request.Format != "raw":
		return errors.New("request format must be json, multipart or raw")
	case (endpoint.Request.Format == "multipart" || endpoint.Request.Format == "raw") && (endpoint.Request.MaxBytes <= 0 || endpoint.Parse == nil):
		return errors.New("a non-JSON request needs a positive limit and Parse contract")
	case endpoint.Request.Format == "json" && endpoint.Parse != nil:
		return errors.New("parse requires a multipart or raw request")
	case endpoint.Response.Format != "" && endpoint.Response.Format != "json" && endpoint.Response.Format != "file":
		return errors.New("response format must be json or file")
	case endpoint.Response.Format == "file" && (endpoint.Format == nil || endpoint.Response.MaxBytes <= 0):
		return errors.New("a file response needs a positive limit and Format contract")
	case endpoint.Response.Format != "file" && endpoint.Format != nil:
		return errors.New("format requires a file response")
	case endpoint.Response.Format == "file" && (endpoint.Optional != nil || process):
		return errors.New("a file response cannot be optional or process work")
	}
	return endpoint.Tenant.check(endpoint.Roles, endpoint.Permission)
}

func (endpoint *Endpoint[I, R, O]) serve(ctx context.Context, scope featureScope, runtime *Runtime, limiter *Limiter, workers *Workers[job[I]],
	caller *platform.Identity, writer http.ResponseWriter, request *http.Request) int {
	if err := runtime.routeCallerWithContext(ctx, writer, request, endpoint.PartnerMaxSkew, endpoint.Request.MaxBytes, endpoint.Roles, endpoint.Tenant, endpoint.Permission, caller, endpoint.Name); err != nil {
		return Fail(writer, err)
	}
	identity := caller
	if endpoint.RequireMFA || endpoint.MaxAuthAge > 0 || endpoint.CheckAccess != nil || endpoint.AccessAudit || endpoint.AccessAuditMandatory || endpoint.DenyAgents || endpoint.DenyDelegated || identity.IsDelegated() {
		if accessErr := runtime.enforceAccess(ctx, *identity, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge); accessErr != nil {
			return Fail(writer, accessErr)
		}
	}
	var err error
	if limiter != nil {
		if allowanceError := limiter.Allow(*identity); allowanceError != nil {
			return Fail(writer, allowanceError)
		}
	}
	var replayKey string
	if endpoint.Idempotent {
		replayKey = strings.TrimSpace(request.Header.Get("Idempotency-Key"))
		ctx, err = runtime.prepareReplay(ctx, *identity, scope, idempotencyTable, endpoint.Name, replayKey)
		if err != nil {
			return Fail(writer, err)
		}
	}
	var input I
	var uploaded *File
	if request.Method == http.MethodPost || request.Method == http.MethodPut || request.Method == http.MethodPatch || request.Method == http.MethodDelete {
		format := endpoint.Request.Format
		if format == "" {
			format = "json"
		}
		limit := endpoint.Request.MaxBytes
		if limit <= 0 {
			limit = 1 << 20
		}
		var decodeError error
		if format == "json" {
			request.Body = http.MaxBytesReader(writer, request.Body, limit)
			decodeError = decodeJSONLimit(request.Body, &input, limit)
		} else {
			var file File
			file, decodeError = upload(writer, request, endpoint.Request)
			if decodeError == nil {
				uploaded = &file
			}
		}
		if decodeError != nil {
			return Fail(writer, decodeError)
		}
		if endpoint.MaxAuthAge > 0 {
			if freshErr := runtime.recheckAuthFreshness(ctx, *identity, endpoint.Name, request, endpoint.AccessAuditMandatory, endpoint.MaxAuthAge); freshErr != nil {
				return Fail(writer, freshErr)
			}
		}

	}
	if endpoint.Bind != nil {
		if bindError := endpoint.Bind(&input, request); bindError != nil {
			return Fail(writer, bindError)
		}
	}
	var submission *trackedUpload
	if uploaded != nil {
		if endpoint.Tracked != nil && endpoint.Request.Format == "multipart" {
			metadata, encodeErr := json.Marshal(input)
			if encodeErr != nil {
				return Fail(writer, encodeErr)
			}
			submission = &trackedUpload{metadata: metadata, file: *uploaded}
			// Parse may edit its byte slice. Keep the original bytes for the worker.
			uploaded.Data = bytes.Clone(uploaded.Data)
		}
		if parseError := endpoint.Parse(*uploaded, &input); parseError != nil {
			return Fail(writer, parseError)
		}
	}
	if validationError := endpoint.Validate(input); validationError != nil {
		return Fail(writer, validationError)
	}
	flagValues := runtime.flags(ctx, identity.Tenant, endpoint.Flags)
	if endpoint.Restrict != nil {
		if restrictionError := endpoint.Restrict(flagValues, input); restrictionError != nil {
			return Fail(writer, restrictionError)
		}
	}
	if endpoint.Resource == nil {
		var none R
		if authorizationError := endpoint.Authorize(*identity, none, input); authorizationError != nil {
			return Fail(writer, authorizationError)
		}
	}
	if workers != nil {
		if submissionError := workers.Submit(job[I]{traceID: platform.TraceID(ctx), caller: *identity, input: input, flags: flagValues}); submissionError != nil {
			return Fail(writer, submissionError)
		}
		Reply(writer, http.StatusAccepted, map[string]bool{"accepted": true})
		return http.StatusAccepted
	}
	if endpoint.Tracked != nil {
		status, body, location, acceptError := runtime.acceptTracked(ctx, *endpoint, *identity, replayKey, input, request, submission)
		if acceptError != nil {
			return Fail(writer, endpoint.stale(acceptError))
		}
		writer.Header().Set("Location", location)
		Reply(writer, status, body)
		return status
	}
	var list readList[I, O]
	if endpoint.list != nil {
		list, err = endpoint.list(request)
		if err != nil {
			return Fail(writer, err)
		}
	}
	var expected int64
	if endpoint.Apply != nil {
		if expected, err = IfMatch(request); err != nil {
			return Fail(writer, err)
		}
	}
	postprocess := endpoint.ReadFiles != nil || endpoint.Optional != nil || endpoint.Response.Format == "file"
	if !endpoint.Idempotent && endpoint.Resource == nil && endpoint.list == nil && endpoint.Steps != nil && !postprocess {
		var none R
		if endpoint.cache == nil {
			var output O
			txError := runtime.transaction(ctx, identity.Tenant, func(tx *traced) error {
				env := Env{Tx: tx, Caller: endpoint.stepsCaller(*identity), Clock: runtime.Deps.Clock, Flags: flagValues}
				result, stepsError := endpoint.Steps(ctx, env, none, input)
				if stepsError != nil {
					return stepsError
				}
				output = result
				return endpoint.recordAudit(env, input, result)
			})
			if txError != nil {
				return Fail(writer, endpoint.stale(txError))
			}
			Reply(writer, endpoint.Status, output)
			return endpoint.Status
		}
		cacheInput := any(input)
		if endpoint.Bind != nil {
			cacheInput = struct {
				Input   any
				Headers http.Header
			}{input, request.Header}
		}
		body, cacheErr := runtime.loadAnswer(ctx, endpoint.cache, identity.Tenant, cacheInput, request, uploaded, func() (json.RawMessage, error) {
			var encoded json.RawMessage
			txError := runtime.transaction(ctx, identity.Tenant, func(tx *traced) error {
				env := Env{Tx: tx, Caller: endpoint.stepsCaller(*identity), Clock: runtime.Deps.Clock, Flags: flagValues}
				result, stepsError := endpoint.Steps(ctx, env, none, input)
				if stepsError != nil {
					return stepsError
				}
				var encodingError error
				encoded, encodingError = json.Marshal(result)
				return encodingError
			})
			return encoded, txError
		})
		if cacheErr != nil {
			return Fail(writer, endpoint.stale(cacheErr))
		}
		Reply(writer, endpoint.Status, body)
		return endpoint.Status
	}
	var cacheInput any
	if endpoint.cache != nil {
		cacheInput = any(input)
		if endpoint.Bind != nil && endpoint.list == nil {
			cacheInput = struct {
				Input   any
				Headers http.Header
			}{input, request.Header}
		}
	}
	var output O
	var loaded R
	var version int64
	work := func(raw platform.Tx) (int, any, error) {
		env := Env{Tx: raw, Caller: endpoint.stepsCaller(*identity), Clock: runtime.Deps.Clock, Flags: flagValues}
		if source := endpoint.Resource; source != nil {
			key := request.PathValue(source.Param)
			resource, current, loadError := endpoint.loadResource(ctx, raw, key)
			if errors.Is(loadError, platform.ErrNotFound) {
				return 0, nil, NotFound("not found")
			} else if loadError != nil {
				return 0, nil, loadError
			}
			if authorizationError := endpoint.Authorize(*identity, resource, input); authorizationError != nil {
				return 0, nil, authorizationError
			}
			version, loaded = current, resource
			if endpoint.Apply != nil || endpoint.Claim != nil {
				if endpoint.Apply != nil && current != expected {
					return 0, nil, ErrStale
				}
				var writeError error
				output, version, writeError = endpoint.updateResource(ctx, env, key, resource, input, current)
				return endpoint.Status, output, writeError
			}
		}
		if list != nil {
			page, listError := list(ctx, raw, *identity, input)
			return endpoint.Status, page, listError
		}
		if endpoint.Resource != nil && endpoint.cache != nil {
			encoded, cacheError := runtime.loadAnswer(ctx, endpoint.cache, identity.Tenant, cacheInput, request, uploaded, func() (json.RawMessage, error) {
				var stepsError error
				output, stepsError = endpoint.Steps(ctx, env, loaded, input)
				if stepsError != nil {
					return nil, stepsError
				}
				encoded, encodingError := json.Marshal(output)
				if encodingError != nil {
					return nil, encodingError
				}
				if postprocess {
					var restored O
					if json.Unmarshal(encoded, &restored) != nil || !reflect.DeepEqual(output, restored) {
						return nil, errAnswerSnapshot
					}
				}
				return encoded, nil
			})
			if errors.Is(cacheError, errAnswerSnapshot) {
				return endpoint.Status, output, nil
			}
			if cacheError != nil {
				return 0, nil, cacheError
			}
			if postprocess {
				if decodeError := json.Unmarshal(encoded, &output); decodeError != nil {
					return 0, nil, decodeError
				}
			}
			return endpoint.Status, encoded, nil
		}
		result, stepsError := endpoint.Steps(ctx, env, loaded, input)
		if stepsError != nil {
			return 0, nil, stepsError
		}
		output = result
		return endpoint.Status, result, endpoint.recordAudit(env, input, result)
	}
	var status int
	var body json.RawMessage
	if endpoint.Idempotent {
		same := any(input)
		if endpoint.Same != nil {
			same = endpoint.Same(input)
		}
		if endpoint.CheckAccess != nil || endpoint.RequireMFA || endpoint.MaxAuthAge > 0 {
			status, body, err = runtime.onceWithAccess(ctx, *identity, endpoint.Name, replayKey, Fingerprint(same), work, request, endpoint.CheckAccess, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge)
		} else {
			status, body, err = runtime.Once(ctx, identity.Tenant, endpoint.Name, replayKey, Fingerprint(same), work)
		}
		if err != nil {
			return Fail(writer, endpoint.stale(err))
		}
		if endpoint.Response.Format == "file" {
			if decodeError := json.Unmarshal(body, &output); decodeError != nil {
				return Fail(writer, decodeError)
			}
		}
	} else {
		status = endpoint.Status
		var localBody json.RawMessage
		transact := func() (json.RawMessage, error) {
			var encoded json.RawMessage
			txError := runtime.transaction(ctx, identity.Tenant, func(tx *traced) error {
				var answer any
				var workError error
				status, answer, workError = work(tx)
				if workError != nil {
					return workError
				}
				var encodingError error
				encoded, encodingError = json.Marshal(answer)
				return encodingError
			})
			if txError == nil {
				localBody = encoded
			}
			return encoded, txError
		}
		cache := endpoint.cache
		if endpoint.Resource != nil {
			cache = nil
		}
		body, err = runtime.loadAnswer(ctx, cache, identity.Tenant, cacheInput, request, uploaded, func() (json.RawMessage, error) {
			encoded, txError := transact()
			if txError == nil && endpoint.cache != nil && postprocess {
				var restored O
				if json.Unmarshal(encoded, &restored) != nil || !reflect.DeepEqual(output, restored) {
					return nil, errAnswerSnapshot
				}
			}
			return encoded, txError
		})
		if errors.Is(err, errAnswerSnapshot) {
			body, err = localBody, nil
			if body == nil {
				body, err = transact()
			}
		}
		if err != nil {
			return Fail(writer, endpoint.stale(err))
		}
		if postprocess && !bytes.Equal(localBody, body) {
			if decodeError := json.Unmarshal(body, &output); decodeError != nil {
				return Fail(writer, decodeError)
			}
		}
	}
	if endpoint.ReadFiles != nil {
		files := requestFiles(runtime.Deps.Files, identity.Tenant, endpoint.Files)
		if readErr := endpoint.ReadFiles(ctx, files, input, &output); readErr != nil {
			return Fail(writer, readErr)
		}
	}
	if endpoint.ReadFiles != nil || endpoint.Optional != nil {
		if endpoint.Optional != nil && endpoint.Optional(ctx, loaded, input, &output) != nil {
			runtime.recordAbsorbed(ctx, "optional")
			if body, err = degraded(output); err != nil {
				return Fail(writer, err)
			}
		} else if body, err = json.Marshal(output); err != nil {
			return Fail(writer, err)
		}
	}
	if endpoint.Resource != nil && (endpoint.Resource.Table != "" || endpoint.Row != nil) && version > 0 {
		writer.Header().Set("ETag", strconv.Quote(strconv.FormatInt(version, 10)))
	}
	if endpoint.Response.Format == "file" {
		download, formatError := endpoint.Format(output)
		if formatError != nil {
			return Fail(writer, Status{http.StatusInternalServerError, "internal error"})
		}
		if int64(len(download.Data)) > endpoint.Response.MaxBytes {
			return Fail(writer, Status{http.StatusRequestEntityTooLarge, "the download exceeds its size limit"})
		}
		contentType, _, contentTypeError := mime.ParseMediaType(download.ContentType)
		if contentTypeError != nil || contentType == "" {
			return Fail(writer, Status{http.StatusInternalServerError, "internal error"})
		}
		filename := filepath.Base(strings.ReplaceAll(download.Filename, `\`, "/"))
		if filename == "." || filename == "" {
			return Fail(writer, Status{http.StatusInternalServerError, "internal error"})
		}
		disposition := mime.FormatMediaType("attachment", map[string]string{"filename": filename})
		if disposition == "" {
			return Fail(writer, Status{http.StatusInternalServerError, "internal error"})
		}
		writer.Header().Set("Content-Disposition", disposition)
		writer.Header().Set("Content-Type", download.ContentType)
		writer.Header().Set("X-Content-Type-Options", "nosniff")
		writer.Header().Set("Content-Length", strconv.Itoa(len(download.Data)))
		writer.WriteHeader(status)
		_, _ = writer.Write(download.Data)
		return status
	}
	Reply(writer, status, body)
	return status
}

func upload(writer http.ResponseWriter, request *http.Request, settings Request) (File, error) {
	limit := settings.MaxBytes
	if limit <= 0 {
		limit = 1 << 20
	}
	request.Body = http.MaxBytesReader(writer, request.Body, limit)
	format := settings.Format
	var name, mediaType string
	var data []byte
	var err error
	if format == "multipart" {
		field := settings.FileField
		if field == "" {
			field = "file"
		}
		requestType, parameters, parseError := mime.ParseMediaType(request.Header.Get("Content-Type"))
		if parseError != nil || requestType != "multipart/form-data" || parameters["boundary"] == "" {
			return File{}, Status{http.StatusBadRequest, "the multipart body is invalid"}
		}
		multipartReader := multipart.NewReader(request.Body, parameters["boundary"])
		fields := url.Values{}
		seen := map[string]bool{}
		fileFound := false
		for {
			part, nextError := multipartReader.NextPart()
			if errors.Is(nextError, io.EOF) {
				break
			}
			if nextError != nil {
				var maxError *http.MaxBytesError
				if errors.As(nextError, &maxError) {
					return File{}, Status{http.StatusRequestEntityTooLarge, "the upload exceeds its size limit"}
				}
				return File{}, Status{http.StatusBadRequest, "the multipart body is invalid"}
			}
			partName := part.FormName()
			if partName == "" || seen[partName] {
				if closeError := part.Close(); closeError != nil {
					return File{}, Status{http.StatusBadRequest, "the multipart body is invalid"}
				}
				return File{}, platform.FieldError{Field: "file", Message: "contains a duplicate or unnamed field"}
			}
			seen[partName] = true
			if part.FileName() != "" {
				if partName != field {
					if closeError := part.Close(); closeError != nil {
						return File{}, Status{http.StatusBadRequest, "the multipart body is invalid"}
					}
					return File{}, platform.FieldError{Field: partName, Message: "is not an accepted file field"}
				}
				name, mediaType = part.FileName(), part.Header.Get("Content-Type")
				data, err = io.ReadAll(io.LimitReader(part, limit+1))
				fileFound = true
			} else {
				var value []byte
				value, err = io.ReadAll(io.LimitReader(part, limit+1))
				fields.Add(partName, string(value))
			}
			closeError := part.Close()
			if err != nil || closeError != nil {
				var maxError *http.MaxBytesError
				if errors.As(err, &maxError) {
					return File{}, Status{http.StatusRequestEntityTooLarge, "the upload exceeds its size limit"}
				}
				return File{}, Status{http.StatusBadRequest, "the multipart body is invalid"}
			}
			if partName == field && !fileFound {
				return File{}, platform.FieldError{Field: field, Message: "must be a file"}
			}
		}
		request.Form, request.PostForm = fields, fields
		if !seen[field] || !fileFound {
			return File{}, platform.FieldError{Field: field, Message: "must contain exactly one file"}
		}
	} else {
		name = request.Header.Get("X-File-Name")
		mediaType = request.Header.Get("Content-Type")
		data, err = io.ReadAll(io.LimitReader(request.Body, limit+1))
		if err != nil {
			var maxError *http.MaxBytesError
			if errors.As(err, &maxError) {
				return File{}, Status{http.StatusRequestEntityTooLarge, "the upload exceeds its size limit"}
			}
			return File{}, Status{http.StatusBadRequest, "the upload cannot be read"}
		}
	}
	if int64(len(data)) > limit {
		return File{}, Status{http.StatusRequestEntityTooLarge, "the upload exceeds its size limit"}
	}
	if mediaType == "" {
		mediaType = http.DetectContentType(data)
	}
	mediaType, _, err = mime.ParseMediaType(mediaType)
	if err != nil {
		return File{}, Status{http.StatusBadRequest, "the upload media type is invalid"}
	}
	accepted := false
	for _, candidate := range settings.Accept {
		acceptedType, _, parseError := mime.ParseMediaType(candidate)
		if parseError == nil && strings.EqualFold(acceptedType, mediaType) {
			accepted = true
		}
	}
	if len(settings.Accept) != 0 && !accepted {
		return File{}, Status{http.StatusUnsupportedMediaType, "the upload media type is not accepted"}
	}
	name = filepath.Base(strings.ReplaceAll(name, `\`, "/"))
	if name == "." || name == "" {
		name = "upload"
	}
	return File{Name: name, ContentType: mediaType, Size: int64(len(data)), Data: data}, nil
}

// stepsCaller is the caller that Steps sees. The first request of a city loads an answer that the cache gives to every
// later caller of that city, so a cached route's Steps get the city and nothing else of the caller.
func (endpoint Endpoint[I, R, O]) stepsCaller(identity platform.Identity) platform.Identity {
	if endpoint.cache == nil {
		return identity
	}
	return platform.Identity{Tenant: identity.Tenant}
}

// stale maps a conflict at commit to 412 for a versioned change: another request changed the resource first.
func (endpoint Endpoint[I, R, O]) stale(err error) error {
	if endpoint.Apply != nil && errors.Is(err, platform.ErrConflict) {
		return ErrStale
	}
	return err
}

// degraded encodes the output with "degraded": true.
func degraded(output any) (json.RawMessage, error) {
	encoded, err := json.Marshal(output)
	if err != nil {
		return nil, err
	}
	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return nil, errors.New("an output with an optional part must be a struct")
	}
	fields["degraded"] = json.RawMessage("true")
	return json.Marshal(fields)
}

// job is one accepted item of background work.
type job[I any] struct {
	traceID string
	caller  platform.Identity
	input   I
	flags   Flags
}

func (endpoint Endpoint[I, R, O]) process(runtime *Runtime, item job[I]) error {
	ctx := platform.WithTrace(context.Background(), item.traceID)
	ctx = runtime.metricContext(ctx, featureScope{
		name: endpoint.Name, regional: endpoint.Tenant.From == "none", shared: endpoint.Shared,
		readOnly: endpoint.ReadOnly, scan: endpoint.Scan, isolation: endpoint.Isolation, retries: endpoint.Retries,
	})
	started := time.Now()
	err := runtime.transaction(ctx, item.caller.Tenant, func(tx *traced) error {
		_, workErr := endpoint.runProcess(ctx, Env{Tx: tx, Caller: item.caller, Clock: runtime.Deps.Clock, Flags: item.flags}, item.input)
		return workErr
	})
	status, _ := Answer(err)
	runtime.recordUnit(ctx, started, "job", jobOutcome(err, false))
	runtime.Log(ctx, endpoint.Name+" (work)", item.caller.Tenant, status, map[string]any{"caller": item.caller.UserID})
	return err
}

func (endpoint Endpoint[I, R, O]) runProcess(ctx context.Context, env Env, input I) (json.RawMessage, error) {
	var output O
	if endpoint.Replay != nil {
		env.replay = &replayScope{
			ReplaySettings: *endpoint.Replay, audit: endpoint.AuditSettings, feature: endpoint.Name,
			change: endpoint.Audit(input, output),
		}
	}
	var err error
	if endpoint.ProcessResult != nil {
		output, err = endpoint.ProcessResult(ctx, env, input)
	} else {
		err = endpoint.Process(ctx, env, input)
	}
	if err == nil && endpoint.Replay == nil {
		err = endpoint.recordAudit(env, input, output)
	}
	if err != nil || endpoint.ProcessResult == nil {
		return nil, err
	}
	return json.Marshal(output)
}

func (endpoint Endpoint[I, R, O]) recordAudit(env Env, input I, output O) error {
	if endpoint.Audit == nil {
		return nil
	}
	return endpoint.AuditSettings.Record(env, endpoint.Name, endpoint.Audit(input, output))
}

// ---- Path and query parameters ------------------------------------------------------------------------------------

// Text reads a path or query parameter.
func Text(request *http.Request, path string, query string) string {
	if path != "" {
		return request.PathValue(path)
	}
	return request.URL.Query().Get(query)
}

// Number reads a whole-number path or query parameter. An empty one is 0; a wrong one names the field (400).
func Number(request *http.Request, path string, query string) (int64, error) {
	text := Text(request, path, query)
	if text == "" {
		return 0, nil
	}
	number, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, platform.FieldError{Field: path + query, Message: "must be a whole number"}
	}
	return number, nil
}

// FormText reads a multipart form value.
func FormText(request *http.Request, field string) string { return request.FormValue(field) }

// FormNumber reads a whole-number multipart form value.
func FormNumber(request *http.Request, field string) (int64, error) {
	text := request.FormValue(field)
	if text == "" {
		return 0, nil
	}
	number, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, platform.FieldError{Field: field, Message: "must be a whole number"}
	}
	return number, nil
}

// ---- A saga behind an HTTP route ------------------------------------------------------------------------------------

// SagaEndpoint is an HTTP feature that runs a saga. It always takes an Idempotency-Key (rule 28).
type SagaEndpoint[I, S, O any] struct {
	Name         string
	Route        string
	Roles        []string
	Status       int
	Allowance    *Allowance
	Tenant       TenantSource
	Permission   string
	Shared       []string
	Deadline     time.Duration
	Environments []platform.Environment // nil allows every environment
	RegionSwitch bool                   // requires the deployment switch for Name

	PartnerMaxSkew time.Duration

	Bind          func(input *I, request *http.Request) error
	Validate      func(input I) error
	Authorize     func(caller platform.Identity, input I) error
	Same          func(input I) any
	Begin         func(caller platform.Identity, input I) S
	BeginRead     func(ctx context.Context, env Env, input I) (S, error)
	Steps         []Step[S]
	Finish        func(ctx context.Context, env Env, id string, state S) (O, error)
	AuditSettings AuditSettings
	Audit         func(S, O) Change
}

// SagaStep makes a saga step from a contract. The contract gets the plain services and the step's stable key.
func SagaStep[S, D any](services D, name string, after []string, dependency string, policies map[string]Policy, transient Transient,
	do func(ctx context.Context, services D, key string, state *S) error,
	undo func(ctx context.Context, services D, key string, state S) error) Step[S] {
	step := Step[S]{Name: name, After: after, Policy: policyOf(policies, dependency), Transient: transient,
		Do: func(ctx context.Context, state *S) error { return do(ctx, services, StepKey(ctx), state) }}
	if undo != nil {
		step.Undo = func(ctx context.Context, state S) error { return undo(ctx, services, StepKey(ctx), state) }
	}
	return step
}

// ServeSaga declares the saga's route and enables recovery when its gates pass.
func ServeSaga[I, S, O any](runtime *Runtime, service *Service, endpoint SagaEndpoint[I, S, O]) error {
	if endpoint.Validate == nil || endpoint.Authorize == nil || (endpoint.Begin == nil) == (endpoint.BeginRead == nil) || endpoint.Finish == nil {
		return fmt.Errorf("%s: Validate, Authorize, exactly one of Begin or BeginRead, and Finish are needed", endpoint.Name)
	}
	if endpoint.Permission == "read" {
		return fmt.Errorf("%s: a saga cannot require only read permission", endpoint.Name)
	}
	if err := endpoint.Tenant.check(endpoint.Roles, endpoint.Permission); err != nil {
		return fmt.Errorf("%s: %w", endpoint.Name, err)
	}
	if endpoint.Status == 0 {
		endpoint.Status = http.StatusCreated
	}
	runner, err := Register(runtime, Saga[S]{Name: endpoint.Name, Deadline: endpoint.Deadline, Steps: endpoint.Steps,
		Finish: func(ctx context.Context, tx platform.Tx, id string, state S) (int, any, error) {
			caller, _ := ctx.Value(sagaCallerKey{}).(platform.Identity)
			env := Env{Tx: tx, Caller: caller, Clock: runtime.Deps.Clock}
			output, err := endpoint.Finish(ctx, env, id, state)
			if err == nil && endpoint.Audit != nil {
				err = endpoint.AuditSettings.Record(env, endpoint.Name, endpoint.Audit(state, output))
			}
			return endpoint.Status, output, err
		}})
	if err != nil {
		return err
	}
	runner.scope = featureScope{name: endpoint.Name, regional: endpoint.Tenant.From == "none", shared: endpoint.Shared}
	var limiter *Limiter
	if endpoint.Allowance != nil {
		limiter = runtime.Limiter(endpoint.Name, endpoint.Allowance.Rate, endpoint.Allowance.Burst)
	}
	handler := func(writer http.ResponseWriter, request *http.Request) {
		started := time.Now()
		ctx := runtime.metricContext(Trace(request.Context(), request), runner.scope)
		writer.Header().Set(platform.TraceHeader, platform.TraceID(ctx))
		var caller platform.Identity
		status := endpoint.serve(ctx, runtime, runner, limiter, &caller, writer, request)
		runtime.recordRequest(ctx, started, status)
		runtime.Log(ctx, endpoint.Name, caller.Tenant, status, map[string]any{"route": endpoint.Route, "caller": caller.UserID})
	}
	return service.declare(featureMount{
		name: endpoint.Name, environments: endpoint.Environments, regionSwitch: endpoint.RegionSwitch,
		partnerAuth: endpoint.PartnerMaxSkew != 0,
		mount: func(active *Service) error {
			return active.route(endpoint.Route, handler)
		},
		skip: func() {
			runtime.mutex.Lock()
			defer runtime.mutex.Unlock()
			delete(runtime.sagas, endpoint.Name)
		},
	}, endpoint.Route)
}

type sagaCallerKey struct{}

func (endpoint SagaEndpoint[I, S, O]) serve(ctx context.Context, runtime *Runtime, runner *Runner[S], limiter *Limiter,
	caller *platform.Identity, writer http.ResponseWriter, request *http.Request) int {
	request = request.WithContext(ctx)
	if err := runtime.routeCallerWithAuth(writer, request, endpoint.PartnerMaxSkew, 0, endpoint.Roles, endpoint.Tenant, endpoint.Permission, caller, endpoint.Name); err != nil {
		return Fail(writer, err)
	}
	identity := *caller
	if identity.IsDelegated() {
		if err := runtime.enforceAccess(ctx, identity, endpoint.Name, request, false, false, nil, false, false, false, 0); err != nil {
			return Fail(writer, err)
		}
	}
	if limiter != nil {
		if allowanceError := limiter.Allow(identity); allowanceError != nil {
			return Fail(writer, allowanceError)
		}
	}
	key := strings.TrimSpace(request.Header.Get("Idempotency-Key"))
	ctx, err := runtime.prepareReplay(ctx, identity, runner.scope, sagaTable, endpoint.Name, key)
	if err != nil {
		return Fail(writer, err)
	}
	var input I
	if _, decodeError := Decode(request, &input); decodeError != nil {
		return Fail(writer, decodeError)
	}
	if endpoint.Bind != nil {
		if bindError := endpoint.Bind(&input, request); bindError != nil {
			return Fail(writer, bindError)
		}
	}
	if validationError := endpoint.Validate(input); validationError != nil {
		return Fail(writer, validationError)
	}
	if authorizationError := endpoint.Authorize(identity, input); authorizationError != nil {
		return Fail(writer, authorizationError)
	}
	same := any(input)
	if endpoint.Same != nil {
		same = endpoint.Same(input)
	}
	ctx = context.WithValue(ctx, requestContext{}, true)
	status, body, err := runner.run(ctx, identity.Tenant, key, Fingerprint(same), endpoint.BeginRead != nil, func(tx platform.Tx) (S, error) {
		if endpoint.BeginRead != nil {
			return endpoint.BeginRead(ctx, Env{Tx: tx, Caller: identity, Clock: runtime.Deps.Clock}, input)
		}
		return endpoint.Begin(identity, input), nil
	})
	if err != nil {
		return Fail(writer, err)
	}
	// The saga stores compact, HTML-escaped JSON. Encoding it as a RawMessage only adds the final newline.
	Reply(writer, status, body)
	return status
}

// ---- Consumers and projections -------------------------------------------------------------------------------------

// ErrMalformed means the message's body is not the event the feature expects. It never succeeds, so it goes to the
// dead letter queue at once.
var ErrMalformed = Status{http.StatusBadRequest, "the message is malformed"}

// DefaultPoison names the failures that never succeed: malformed messages, invalid fields, refusals, and the
// feature's own 4xx errors.
func DefaultPoison(err error) bool {
	var status Status
	var field platform.FieldError
	return errors.Is(err, ErrMalformed) || errors.As(err, &field) || errors.Is(err, platform.ErrRejected) ||
		(errors.As(err, &status) && status.Code >= 400 && status.Code < 500)
}

// Subscriber is one consumer. E is the event in the message's body.
type Subscriber[E any] struct {
	AuditSettings    AuditSettings
	Audit            func(E) Change
	Flags            []string
	Name             string
	Topic            string
	Attempts         int
	Concurrency      int
	Identify         func(event E) string
	Stamp            func(event E) (string, time.Time)
	Tenant           func(event E) (string, error)
	Shared           []string
	Handle           func(ctx context.Context, env Env, event E) error
	Prepare          Preparation[E]
	File             *FileImport[E]
	HandleFile       func(ctx context.Context, env Env, event E, rows [][]string) error
	Poison           func(err error) bool
	RegionSwitch     bool // requires the deployment switch for Name
	SkipMissingQueue bool // allows starting without this topic
	Push             PushIngress
}

// Subscribe declares the consumer and its start-up gates.
func Subscribe[E any](runtime *Runtime, service *Service, subscriber Subscriber[E]) error {
	if subscriber.File == nil && ((subscriber.Identify == nil) == (subscriber.Stamp == nil) || (subscriber.Handle == nil) == (subscriber.Prepare == nil) || subscriber.HandleFile != nil) {
		return fmt.Errorf("%s: Handle and exactly one of Identify and Stamp are needed", subscriber.Name)
	}
	if file := subscriber.File; file != nil && (subscriber.Identify == nil || subscriber.Stamp != nil || subscriber.Handle != nil ||
		subscriber.Prepare != nil || subscriber.HandleFile == nil || subscriber.Push != (PushIngress{}) || file.Name == nil) {
		return fmt.Errorf("%s: file consumption requires an object name, Identify and HandleFile with queue delivery", subscriber.Name)
	}

	handle := func(ctx context.Context, tx platform.Tx, message platform.Message, event E, work func(context.Context, Env, E) error) error {
		env := Env{Tx: tx, Caller: platform.Identity{Tenant: message.Tenant}, Clock: runtime.Deps.Clock, Flags: runtime.flags(ctx, message.Tenant, subscriber.Flags)}
		if err := work(ctx, env, event); err != nil {
			return err
		}
		if subscriber.Audit != nil {
			return subscriber.AuditSettings.Record(env, subscriber.Name, subscriber.Audit(event))
		}
		return nil
	}
	consumer := Consumer{
		name:        subscriber.Name,
		Topic:       subscriber.Topic,
		Attempts:    subscriber.Attempts,
		Concurrency: subscriber.Concurrency,
		Tenant:      messageTenant(subscriber.Tenant),
		Shared:      subscriber.Shared,
		Handle: func(ctx context.Context, tx platform.Tx, message platform.Message) error {
			event, err := decodeEvent[E](message.Body)
			if err != nil {
				return ErrMalformed
			}
			return handle(ctx, tx, message, event, subscriber.Handle)
		},
		Poison: poison(subscriber.Poison),
	}
	if subscriber.Prepare != nil || subscriber.File != nil {
		consumer.file = subscriber.File != nil
		consumer.prepare = func(ctx context.Context, message platform.Message) (deliveryWork, error) {
			event, err := decodeEvent[E](message.Body)
			if err != nil {
				return nil, err
			}
			var work func(context.Context, Env, E) error
			if file := subscriber.File; file != nil {
				files := NewFiles(runtime.Deps.Files, message.Tenant, file.Policies)
				rows, readErr := file.read(ctx, files, file.Name(event))
				if readErr != nil {
					return nil, readErr
				}
				work = func(ctx context.Context, env Env, event E) error {
					return subscriber.HandleFile(ctx, env, event, rows)
				}
			} else {
				work, err = subscriber.Prepare(ctx, event)
				if err != nil {
					return nil, err
				}
			}
			return func(ctx context.Context, tx platform.Tx, message platform.Message) error {
				return handle(ctx, tx, message, event, work)
			}, nil
		}
	}
	if subscriber.Stamp != nil {
		consumer.Stamp = func(message platform.Message) (string, time.Time) {
			event, err := decodeEvent[E](message.Body)
			if err != nil {
				return "", time.Time{}
			}
			return subscriber.Stamp(event)
		}
	} else {
		consumer.Identify = func(message platform.Message) string {
			event, err := decodeEvent[E](message.Body)
			if err != nil {
				return message.ID
			}
			return subscriber.Identify(event)
		}
	}
	return runtime.registerConsumer(service, consumer, subscriber.Push, featureMount{
		name: subscriber.Name, regionSwitch: subscriber.RegionSwitch, skipMissingQueue: subscriber.SkipMissingQueue, hasFlags: len(subscriber.Flags) != 0,
	})
}

func decodeEvent[E any](body json.RawMessage) (E, error) {
	var event E
	if json.Unmarshal(body, &event) != nil {
		return event, ErrMalformed
	}
	return event, nil
}

func messageTenant[E any](tenant func(E) (string, error)) func(context.Context, platform.Message) (string, error) {
	if tenant == nil {
		return nil
	}
	return func(_ context.Context, message platform.Message) (string, error) {
		event, err := decodeEvent[E](message.Body)
		if err != nil {
			return "", err
		}
		return tenant(event)
	}
}

func poison(contract func(error) bool) func(error) bool {
	return func(err error) bool {
		return errors.Is(err, ErrMalformed) || (contract != nil && contract(err)) || (contract == nil && DefaultPoison(err))
	}
}

// Projection is a read model fed by a topic. E is the event, V the view.
type Projection[E, V any] struct {
	AuditSettings    AuditSettings
	Audit            func(E) Change
	Name             string
	Topic            string
	View             string
	Attempts         int
	Concurrency      int
	Order            func(event E) (key string, sequence int64)
	Tenant           func(event E) (string, error)
	Shared           []string
	Project          func(view V, event E) (V, error)
	Poison           func(err error) bool
	RegionSwitch     bool // requires the deployment switch for Name
	SkipMissingQueue bool // allows starting without this topic
	Push             PushIngress
}

// Follow declares the projection and its start-up gates.
func Follow[E, V any](runtime *Runtime, service *Service, projection Projection[E, V]) error {
	if projection.Order == nil || projection.Project == nil || projection.View == "" {
		return fmt.Errorf("%s: Order, Project and a view are needed", projection.Name)
	}
	consumer := Consumer{
		name:        projection.Name,
		Topic:       projection.Topic,
		Attempts:    projection.Attempts,
		Concurrency: projection.Concurrency,
		Tenant:      messageTenant(projection.Tenant),
		Shared:      projection.Shared,
		Identify: func(message platform.Message) string {
			event, err := decodeEvent[E](message.Body)
			if err != nil {
				return message.ID
			}
			key, sequence := projection.Order(event)
			return fmt.Sprintf("%s/%d", key, sequence)
		},
		Handle: func(ctx context.Context, tx platform.Tx, message platform.Message) error {
			event, err := decodeEvent[E](message.Body)
			if err != nil {
				return err
			}
			key, sequence := projection.Order(event)
			if key == "" || sequence < 1 {
				return ErrMalformed
			}
			changed, err := projectEvent(tx, projection.View, Event{Key: key, Sequence: sequence, Body: message.Body}, func(current V, next Event) (V, error) {
				waiting, decodeError := decodeEvent[E](next.Body)
				if decodeError != nil {
					return current, decodeError
				}
				return projection.Project(current, waiting)
			})
			if err != nil || !changed || projection.Audit == nil {
				return err
			}
			env := Env{Tx: tx, Caller: platform.Identity{Tenant: message.Tenant}, Clock: runtime.Deps.Clock}
			return projection.AuditSettings.Record(env, projection.Name, projection.Audit(event))
		},
		Poison: poison(projection.Poison),
	}
	return runtime.registerConsumer(service, consumer, projection.Push, featureMount{
		name: projection.Name, regionSwitch: projection.RegionSwitch, skipMissingQueue: projection.SkipMissingQueue,
	})
}
