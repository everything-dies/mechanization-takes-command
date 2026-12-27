package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// FlowEndpoint configures submission and status for a durable flow.
type FlowEndpoint[I, S, R any] struct {
	Name, Route, StatusRoute, Mode  string
	Roles, Shared, Flags            []string
	Allowance                       *Allowance
	Tenant                          TenantSource
	Permission                      string
	PartnerMaxSkew                  time.Duration
	Policies                        map[string]Policy
	Environments                    []platform.Environment
	RegionSwitch                    bool
	AuditSettings                   AuditSettings
	MaxAge, Retain, Timeout         time.Duration
	StateVersion, Attempts, Workers int
	GuardRow, GuardParam            string

	Bind      func(*I, *http.Request) error
	Validate  func(I) error
	Authorize func(platform.Identity, I) error
	Same      func(I) any
	Begin     func(context.Context, Env, string, I) (S, error)
	Dispatch  func(context.Context, Services, string, *S) error
	Poll      func(context.Context, Services, S) (PollOutcome[R], error)
	Transient Transient
	Audit     func(S, R) Change
}

// ServeFlow declares a flow's submission and status routes.
func ServeFlow[I, S, R any](runtime *Runtime, service *Service, endpoint FlowEndpoint[I, S, R]) error {
	switch {
	case endpoint.Mode != "poll" || endpoint.Permission != "write" || endpoint.Tenant.From == "none":
		return fmt.Errorf("flow %q requires poll completion and a city write grant", endpoint.Name)
	case endpoint.MaxAge <= 0 || endpoint.Retain <= 0 || endpoint.StateVersion < 1 ||
		endpoint.Attempts < 1 || endpoint.Workers < 1 || endpoint.Timeout <= 0 || endpoint.Timeout >= endpoint.MaxAge:
		return fmt.Errorf("flow %q requires positive age, retention, version and dispatch settings with timeout shorter than maxAge", endpoint.Name)
	case endpoint.Validate == nil || endpoint.Authorize == nil || endpoint.Same == nil || endpoint.Begin == nil || endpoint.Dispatch == nil || endpoint.Poll == nil:
		return fmt.Errorf("flow %q requires Validate, Authorize, Same, Begin, Dispatch and Poll", endpoint.Name)
	}
	if err := endpoint.Tenant.check(endpoint.Roles, endpoint.Permission); err != nil {
		return fmt.Errorf("flow %q: %w", endpoint.Name, err)
	}
	var limiter *Limiter
	if endpoint.Allowance != nil {
		limiter = runtime.Limiter(endpoint.Name, endpoint.Allowance.Rate, endpoint.Allowance.Burst)
	}
	services := runtime.Services.WithPolicies(endpoint.Policies).WithTransient(endpoint.Transient)
	services.Clock, services.Logger = runtime.Deps.Clock, runtime.Deps.Logger
	if err := endpoint.registerSchedules(runtime, service); err != nil {
		return err
	}
	observe := func(handler func(http.ResponseWriter, *http.Request, *platform.Identity) int) http.HandlerFunc {
		return func(writer http.ResponseWriter, request *http.Request) {
			started := time.Now()
			ctx := runtime.metricContext(Trace(request.Context(), request), featureScope{name: endpoint.Name})
			writer.Header().Set(platform.TraceHeader, platform.TraceID(ctx))
			var caller platform.Identity
			status := handler(writer, request.WithContext(ctx), &caller)
			runtime.recordRequest(ctx, started, status)
			runtime.Log(ctx, endpoint.Name, caller.Tenant, status, map[string]any{"route": request.Pattern, "caller": caller.UserID})
		}
	}
	return service.declare(featureMount{
		name: endpoint.Name, environments: endpoint.Environments, regionSwitch: endpoint.RegionSwitch,
		partnerAuth: endpoint.PartnerMaxSkew != 0, hasFlags: len(endpoint.Flags) != 0,
		mount: func(active *Service) error {
			if runtime.Deps.Flows == nil {
				return fmt.Errorf("flow %q requires Dependencies.Flows", endpoint.Name)
			}
			jobs, ok := runtime.Deps.Jobs.(platform.TrackedJobs)
			if !ok {
				return fmt.Errorf("flow %q requires a tracked job adapter", endpoint.Name)
			}
			if err := jobs.RegisterTracked(endpoint.Name, endpoint.Workers, endpoint.Timeout,
				func(ctx context.Context, job platform.JobRef, tenant, id string, attempt int) error {
					return endpoint.runDispatch(ctx, runtime, services, job, tenant, id, attempt)
				}, nil); err != nil {
				return err
			}
			active.flows[endpoint.Name] = endpoint.MaxAge
			if err := active.route(endpoint.Route, observe(func(writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
				return endpoint.submit(runtime, limiter, writer, request, caller)
			})); err != nil {
				return err
			}
			return active.route(endpoint.StatusRoute, observe(func(writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
				return endpoint.status(runtime, writer, request, caller)
			}))
		},
	}, endpoint.Route, endpoint.StatusRoute)
}

func (endpoint FlowEndpoint[I, S, R]) submit(runtime *Runtime, limiter *Limiter,
	writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
	const limit = 1 << 20
	if err := runtime.routeCallerWithAuth(writer, request, endpoint.PartnerMaxSkew, limit, endpoint.Roles, endpoint.Tenant, endpoint.Permission, caller); err != nil {
		return Fail(writer, err)
	}
	if limiter != nil {
		if err := limiter.Allow(*caller); err != nil {
			return Fail(writer, err)
		}
	}
	key := strings.TrimSpace(request.Header.Get("Idempotency-Key"))
	if key == "" {
		return Fail(writer, platform.FieldError{Field: "Idempotency-Key", Message: "is required"})
	}
	scope := featureScope{name: endpoint.Name, shared: endpoint.Shared}
	ctx, replayError := runtime.prepareReplay(scope.context(request.Context()), *caller, scope, idempotencyTable, endpoint.Name, key)
	if replayError != nil {
		return Fail(writer, replayError)
	}
	request.Body = http.MaxBytesReader(writer, request.Body, limit)
	var input I
	if _, err := DecodeLimit(request, &input, limit); err != nil {
		return Fail(writer, err)
	}
	if endpoint.Bind != nil {
		if err := endpoint.Bind(&input, request); err != nil {
			return Fail(writer, err)
		}
	}
	if err := endpoint.Validate(input); err != nil {
		return Fail(writer, err)
	}
	flags := runtime.flags(ctx, caller.Tenant, endpoint.Flags)
	if err := endpoint.Authorize(*caller, input); err != nil {
		return Fail(writer, err)
	}
	work := func(tx platform.Tx) (int, any, error) {
		flows := runtime.Deps.Flows
		rowID := request.PathValue(endpoint.GuardParam)
		if endpoint.GuardRow != "" {
			if err := flows.LockGuardRow(ctx, tx, endpoint.GuardRow, rowID); err != nil {
				return 0, nil, err
			}
		}
		id := NewID()
		// Begin runs in the transaction, so it gets no outside service. Dispatch calls them after the commit.
		env := Env{Tx: tx, Caller: *caller, Services: Services{Clock: runtime.Deps.Clock}, Flags: flags}
		state, err := endpoint.Begin(ctx, env, id, input)
		if err != nil {
			return 0, nil, err
		}
		data, err := json.Marshal(state)
		if err != nil {
			return 0, nil, err
		}
		job, err := runtime.Deps.Jobs.Insert(ctx, tx, platform.JobSpec{
			Kind: platform.TrackedJobKind, Queue: endpoint.Name, RecordID: id, Attempts: endpoint.Attempts, Timeout: endpoint.Timeout,
		})
		if err != nil {
			return 0, nil, err
		}
		now := trackedNow(runtime)
		run := platform.FlowRun{
			ID: id, Tenant: caller.Tenant, Feature: endpoint.Name, Region: runtime.Deps.Region,
			RequestKey: key, Principal: trackedPrincipal(*caller), TraceID: platform.TraceID(ctx),
			Job: job, State: flowPending, StateVersion: endpoint.StateVersion, StateData: data,
			AcceptedAt: now, ExpiresAt: now.Add(endpoint.MaxAge), UpdatedAt: now,
		}
		if err := flows.Insert(ctx, tx, run); err != nil {
			return 0, nil, err
		}
		if endpoint.GuardRow != "" {
			err := flows.InsertGuard(ctx, tx, platform.FlowGuard{Tenant: run.Tenant, RowTable: endpoint.GuardRow, RowID: rowID, RunID: id})
			if errors.Is(err, platform.ErrConflict) {
				err = platform.ErrGuarded // an open run holds the row
			}
			if err != nil {
				return 0, nil, err
			}
		}
		return http.StatusAccepted, flowStatus(run), nil
	}
	status, body, err := runtime.once(ctx, caller.Tenant, endpoint.Name, key, Fingerprint(endpoint.Same(input)), work, nil)
	if err != nil {
		return Fail(writer, err)
	}
	var answer platform.Status
	if err := json.Unmarshal(body, &answer); err != nil || answer.ID == "" {
		return Fail(writer, errors.Join(errors.New("stored flow acceptance is invalid"), err))
	}
	writer.Header().Set("Location", statusLocation(endpoint.StatusRoute, request, "runId", answer.ID))
	Reply(writer, status, body)
	return status
}

func (endpoint FlowEndpoint[I, S, R]) status(runtime *Runtime, writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
	if err := runtime.routeCallerWithAuth(writer, request, endpoint.PartnerMaxSkew, 0, nil, endpoint.Tenant, "read", caller); err != nil {
		return Fail(writer, err)
	}
	ctx := (featureScope{name: endpoint.Name, readOnly: true}).context(request.Context())
	var run platform.FlowRun
	err := runtime.transaction(ctx, caller.Tenant, func(tx *traced) error {
		var err error
		run, err = runtime.Deps.Flows.Lookup(ctx, tx, endpoint.Name, request.PathValue("runId"))
		return err
	})
	switch {
	case err != nil:
		return Fail(writer, err)
	case run.Tenant != caller.Tenant:
		return Fail(writer, platform.ErrNotFound)
	case run.StateVersion > endpoint.StateVersion:
		return Fail(writer, ErrNewerStateVersion)
	}
	platform.WriteStatus(writer, flowStatus(run))
	return http.StatusOK
}

func flowStatus(run platform.FlowRun) platform.Status {
	status := platform.Status{ID: run.ID, State: run.State, AcceptedAt: run.AcceptedAt, ExpiresAt: &run.ExpiresAt, Result: run.Result}
	if !run.StartedAt.IsZero() {
		status.StartedAt = &run.StartedAt
	}
	if !run.FinishedAt.IsZero() {
		status.FinishedAt = &run.FinishedAt
	}
	if run.State == flowFailed && run.FailureCode != "" {
		status.Error = &platform.StatusError{Code: run.FailureCode}
	}
	return status
}
