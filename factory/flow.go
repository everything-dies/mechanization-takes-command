package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// FlowEndpoint configures a durable flow and its routes.
type FlowEndpoint[I, S, R any] struct {
	Name, Route, StatusRoute, Mode  string
	ApplyRoute, DiscardRoute        string
	CallbackRoute                   string
	CallbackAuth                    FlowCallbackAuth
	CallbackFile                    *FlowCallbackFile
	Topic                           string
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
	ReviewMaxAge                    time.Duration
	StateVersion, Attempts, Workers int
	GuardRow, GuardParam            string

	RequireMFA             bool
	MaxAuthAge             time.Duration
	DenyAgents             bool
	DenyDelegated          bool
	ReviewDistinctApprover bool
	ReviewDenyAgents       bool
	CheckAccess            CheckAccessFunc
	AccessAudit            bool
	AccessAuditMandatory   bool
	Revalidate             func(context.Context, ReadEnv, S) (AccessDecision, error)
	OnPollDone             func(context.Context, Env, S, R) error

	Bind          func(*I, *http.Request) error
	Validate      func(I) error
	Authorize     func(platform.Identity, I) error
	Same          func(I) any
	GuardKey      func(I) string
	CallbackRunID func([]byte) (string, error)
	OnTerminal    func(context.Context, Env, platform.FlowRunSummary, S) error
	Begin         func(context.Context, Env, string, I) (S, error)
	Dispatch      func(context.Context, string, *S) error
	Poll          func(context.Context, S) (PollOutcome[R], error)
	Complete      func(*http.Request) ([]byte, func(context.Context, Env, S) (R, error), error)
	CompleteFile  func(context.Context, Env, S, StoredFile) (R, error)
	Event         func(platform.Message) (string, func(context.Context, Env, S) (R, error), error)
	Apply         func(context.Context, Env, S, R) error
	Discard       func(context.Context, Env, S, R) error
	Transient     Transient
	Audit         func(S, R) Change
}

// ServeFlow declares a flow's routes.
func ServeFlow[I, S, R any](runtime *Runtime, service *Service, endpoint FlowEndpoint[I, S, R]) error {
	callback := endpoint.Mode == "callback"
	event := endpoint.Mode == "event"
	waitOnly := callback && endpoint.Dispatch == nil
	switch {
	case endpoint.Mode != "poll" && !callback && !event || endpoint.Permission != "write" || endpoint.Tenant.From == "none":
		return fmt.Errorf("flow %q requires poll, callback or event completion and a city write grant", endpoint.Name)
	case endpoint.MaxAge <= 0 || endpoint.Retain <= 0 || endpoint.StateVersion < 1 || !waitOnly && endpoint.Attempts < 1:
		return fmt.Errorf("flow %q requires positive age, retention, version and attempts", endpoint.Name)
	case endpoint.Validate == nil || endpoint.Authorize == nil || endpoint.Same == nil || endpoint.Begin == nil:
		return fmt.Errorf("flow %q requires Validate, Authorize, Same and Begin", endpoint.Name)
	case endpoint.AuditSettings.Action != "" && endpoint.Audit == nil:
		return fmt.Errorf("flow %q requires Audit when an audit action is configured", endpoint.Name)
	case endpoint.GuardRow == "" && (endpoint.GuardParam != "" || endpoint.GuardKey != nil):
		return fmt.Errorf("flow %q requires GuardRow for a guard key", endpoint.Name)
	case endpoint.GuardRow != "" && (endpoint.GuardParam != "") == (endpoint.GuardKey != nil):
		return fmt.Errorf("flow %q requires a guard row with exactly one of GuardParam or GuardKey", endpoint.Name)
	case waitOnly && (endpoint.Workers != 0 || endpoint.Timeout != 0 || endpoint.Attempts != 0 || len(endpoint.Policies) != 0 || endpoint.Transient != nil):
		return fmt.Errorf("flow %q requires Dispatch for dispatch or outside service settings", endpoint.Name)
	case !event && !waitOnly && (endpoint.Dispatch == nil || endpoint.Workers < 1 || endpoint.Timeout <= 0 || endpoint.Timeout >= endpoint.MaxAge):
		return fmt.Errorf("flow %q requires Dispatch and positive dispatch settings with timeout shorter than maxAge", endpoint.Name)
	case event && (strings.TrimSpace(endpoint.Topic) == "" || endpoint.Event == nil):
		return fmt.Errorf("flow %q requires Topic and Event for event completion", endpoint.Name)
	case event && (endpoint.Dispatch != nil || endpoint.Poll != nil || endpoint.Workers != 0 || endpoint.Timeout != 0 ||
		len(endpoint.Policies) != 0 || endpoint.Transient != nil):
		return fmt.Errorf("flow %q cannot use dispatch, poll or outside service settings with event completion", endpoint.Name)
	case !event && (endpoint.Topic != "" || endpoint.Event != nil):
		return fmt.Errorf("flow %q only accepts Topic and Event with event completion", endpoint.Name)
	case callback && (endpoint.CallbackRoute == "" || strings.TrimSpace(endpoint.CallbackAuth.Partner) == "" || endpoint.CallbackAuth.MaxSkew <= 0):
		return fmt.Errorf("flow %q requires a callback route, a partner and a positive signature skew", endpoint.Name)
	case callback && strings.Contains(endpoint.CallbackRoute, "{runId}") == (endpoint.CallbackRunID != nil):
		return fmt.Errorf("flow %q requires exactly one of {runId} or CallbackRunID", endpoint.Name)
	case callback && endpoint.CallbackFile == nil && (endpoint.Complete == nil || endpoint.CompleteFile != nil):
		return fmt.Errorf("flow %q requires Complete for a JSON callback", endpoint.Name)
	case callback && endpoint.CallbackFile != nil && (endpoint.CompleteFile == nil || endpoint.Complete != nil ||
		strings.TrimSpace(endpoint.CallbackFile.Bucket) == "" || endpoint.CallbackFile.MaxBytes <= 0 || len(endpoint.CallbackFile.Types) == 0):
		return fmt.Errorf("flow %q requires a callback file bucket, positive size limit, media types and CompleteFile", endpoint.Name)
	case !callback && (endpoint.CallbackRunID != nil || endpoint.CallbackRoute != "" || endpoint.CallbackAuth != (FlowCallbackAuth{}) ||
		endpoint.Complete != nil || endpoint.CallbackFile != nil || endpoint.CompleteFile != nil):
		return fmt.Errorf("flow %q only accepts callback settings in callback mode", endpoint.Name)
	case endpoint.Mode == "poll" && endpoint.Poll == nil:
		return fmt.Errorf("flow %q requires Poll for poll completion", endpoint.Name)
	case endpoint.ReviewMaxAge < 0 || endpoint.ReviewMaxAge > 0 && (endpoint.ApplyRoute == "" || endpoint.Apply == nil):
		return fmt.Errorf("flow %q requires a positive review age, an apply route and Apply", endpoint.Name)
	case endpoint.Discard != nil && endpoint.DiscardRoute == "":
		return fmt.Errorf("flow %q requires a discard route for Discard", endpoint.Name)
	case endpoint.ReviewMaxAge == 0 && (endpoint.ApplyRoute != "" || endpoint.DiscardRoute != "" || endpoint.Apply != nil || endpoint.Discard != nil):
		return fmt.Errorf("flow %q requires review for apply and discard", endpoint.Name)
	}
	if err := endpoint.Tenant.check(endpoint.Roles, endpoint.Permission); err != nil {
		return fmt.Errorf("flow %q: %w", endpoint.Name, err)
	}
	var limiter *Limiter
	if endpoint.Allowance != nil {
		limiter = runtime.Limiter(endpoint.Name, endpoint.Allowance.Rate, endpoint.Allowance.Burst)
	}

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
	routes := []string{endpoint.Route}
	for _, route := range []string{endpoint.StatusRoute, endpoint.CallbackRoute, endpoint.ApplyRoute, endpoint.DiscardRoute} {
		if route != "" {
			routes = append(routes, route)
		}
	}
	feature := featureMount{
		name: endpoint.Name, environments: endpoint.Environments, regionSwitch: endpoint.RegionSwitch,
		partnerAuth: endpoint.PartnerMaxSkew != 0 || callback, hasFlags: len(endpoint.Flags) != 0,
		mount: func(active *Service) error {
			if runtime.Deps.Flows == nil {
				return fmt.Errorf("flow %q requires Dependencies.Flows", endpoint.Name)
			}
			if event {
				if runtime.Deps.Deliveries == nil {
					return fmt.Errorf("flow %q requires Dependencies.Deliveries", endpoint.Name)
				}
			} else if !waitOnly {
				jobs, ok := runtime.Deps.Jobs.(platform.TrackedJobs)
				if !ok {
					return fmt.Errorf("flow %q requires a tracked job adapter", endpoint.Name)
				}
				if err := jobs.RegisterTracked(endpoint.Name, endpoint.Workers, endpoint.Timeout,
					func(ctx context.Context, job platform.JobRef, tenant, id string, attempt int) error {
						return endpoint.runDispatch(ctx, runtime, job, tenant, id, attempt)
					}, nil); err != nil {
					return err
				}
			}
			if waitOnly {
				active.flows[endpoint.Name] = 0 // keep the sweep without requiring dispatch job retention
			} else {
				active.flows[endpoint.Name] = endpoint.MaxAge
			}
			active.callbackFiles = active.callbackFiles || endpoint.CallbackFile != nil
			if err := active.route(endpoint.Route, observe(func(writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
				return endpoint.submit(runtime, limiter, writer, request, caller)
			})); err != nil {
				return err
			}
			if endpoint.StatusRoute != "" {
				if err := active.route(endpoint.StatusRoute, observe(func(writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
					return endpoint.status(runtime, writer, request, caller)
				})); err != nil {
					return err
				}
			}
			if callback {
				if err := active.route(endpoint.CallbackRoute, observe(func(writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
					return endpoint.callback(runtime, writer, request, caller)
				})); err != nil {
					return err
				}
			}
			if endpoint.ReviewMaxAge == 0 {
				return nil
			}
			decision := func(trigger string, work func(context.Context, Env, S, R) error) http.HandlerFunc {
				return observe(func(writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
					return endpoint.decide(runtime, writer, request, caller, trigger, work)
				})
			}
			if err := active.route(endpoint.ApplyRoute, decision(flowApply, endpoint.Apply)); err != nil {
				return err
			}
			if endpoint.DiscardRoute == "" {
				return nil
			}
			return active.route(endpoint.DiscardRoute, decision(flowDiscard, endpoint.Discard))
		},
	}
	if event {
		for _, topic := range service.FeatureEvents[endpoint.Name] {
			runtime.flowRelays[topic] = flowRelay{feature: endpoint.Name, finish: endpoint.finishDelivery}
		}
		return runtime.registerConsumer(service, endpoint.eventConsumer(runtime), PushIngress{}, feature, routes...)
	}
	return service.declare(feature, routes...)
}

func (endpoint FlowEndpoint[I, S, R]) submit(runtime *Runtime, limiter *Limiter,
	writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
	const limit = 1 << 20
	if err := runtime.routeCallerWithAuth(writer, request, endpoint.PartnerMaxSkew, limit, endpoint.Roles, endpoint.Tenant, endpoint.Permission, caller, endpoint.Name); err != nil {
		return Fail(writer, err)
	}
	if endpoint.RequireMFA || endpoint.MaxAuthAge > 0 || endpoint.CheckAccess != nil || endpoint.AccessAudit || endpoint.AccessAuditMandatory || endpoint.DenyAgents || endpoint.DenyDelegated || caller.IsDelegated() {
		if err := runtime.enforceAccess((featureScope{name: endpoint.Name, shared: endpoint.Shared}).context(request.Context()), *caller, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge); err != nil {
			return Fail(writer, err)
		}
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
	if endpoint.MaxAuthAge > 0 {
		if freshErr := runtime.recheckAuthFreshness(ctx, *caller, endpoint.Name, request, endpoint.AccessAuditMandatory, endpoint.MaxAuthAge); freshErr != nil {
			return Fail(writer, freshErr)
		}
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
	rowID := request.PathValue(endpoint.GuardParam)
	if endpoint.GuardKey != nil {
		rowID = endpoint.GuardKey(input)
		if strings.TrimSpace(rowID) == "" {
			return Fail(writer, platform.FieldError{Field: "guard", Message: "requires a row ID"})
		}
	}
	work := func(tx platform.Tx) (int, any, error) {
		flows := runtime.Deps.Flows
		id := NewID()
		if endpoint.GuardRow != "" {
			// The guard comes before the row, as in Apply. The opposite order can cause a deadlock between the two.
			err := flows.InsertGuard(ctx, tx, platform.FlowGuard{Tenant: caller.Tenant, RowTable: endpoint.GuardRow, RowID: rowID, RunID: id})
			if errors.Is(err, platform.ErrConflict) && !errors.Is(err, platform.ErrRetryTransaction) {
				err = platform.ErrGuarded // an open run holds the row
			}
			if err != nil {
				return 0, nil, err
			}
			if err := flows.LockGuardRow(ctx, tx, endpoint.GuardRow, rowID); err != nil {
				return 0, nil, err
			}
		}
		// Begin runs in the transaction, so it gets no outside service. Dispatch calls them after the commit.
		env := Env{Tx: tx, Caller: *caller, Clock: runtime.Deps.Clock, Flags: flags}
		state, err := endpoint.Begin(ctx, env, id, input)
		if err != nil {
			return 0, nil, err
		}
		data, err := json.Marshal(state)
		if err != nil {
			return 0, nil, err
		}
		now := trackedNow(runtime)
		run := platform.FlowRun{
			ID: id, Tenant: caller.Tenant, Feature: endpoint.Name, Region: runtime.Deps.Region,
			RequestKey: key, Principal: trackedPrincipal(*caller), Partner: endpoint.CallbackAuth.Partner, TraceID: platform.TraceID(ctx),
			State: flowPending, StateVersion: endpoint.StateVersion, StateData: data,
			AcceptedAt: now, ExpiresAt: now.Add(endpoint.MaxAge), UpdatedAt: now,
		}
		switch {
		case endpoint.Mode == "event":
			staged := tx.(*traced)
			staged.publishMutex.Lock()
			count := len(staged.deliveryIDs)
			if count == 1 {
				run.DeliveryID = staged.deliveryIDs[0]
			}
			staged.publishMutex.Unlock()
			if count != 1 {
				return 0, nil, Status{http.StatusInternalServerError, fmt.Sprintf("flow Begin staged %d deliveries, want exactly one", count)}
			}
		case endpoint.Dispatch != nil:
			run.Job, err = runtime.Deps.Jobs.Insert(ctx, tx, platform.JobSpec{
				Kind: platform.TrackedJobKind, Queue: endpoint.Name, RecordID: id, Attempts: endpoint.Attempts, Timeout: endpoint.Timeout,
			})
			if err != nil {
				return 0, nil, err
			}
		default:
			run.State, run.StartedAt = flowRunning, now
		}
		if err := flows.Insert(ctx, tx, run); err != nil {
			return 0, nil, err
		}
		// Begin did not stage this record, so it comes after the count of its deliveries.
		if err := endpoint.AuditSettings.recordFlow(tx.(*traced), *caller, endpoint.Name, "submitted", Change{Subject: id}); err != nil {
			return 0, nil, err
		}
		return http.StatusAccepted, flowStatus(run), nil
	}
	var replay func(platform.Tx, json.RawMessage) error
	if endpoint.CheckAccess != nil || endpoint.RequireMFA || endpoint.MaxAuthAge > 0 {
		replay = func(platform.Tx, json.RawMessage) error {
			return runtime.enforceAccess(ctx, *caller, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge)
		}
	}
	status, body, err := runtime.once(ctx, caller.Tenant, endpoint.Name, key, Fingerprint(endpoint.Same(input)), work, replay)
	if err != nil {
		return Fail(writer, err)
	}
	var answer platform.Status
	if err := json.Unmarshal(body, &answer); err != nil || answer.ID == "" {
		return Fail(writer, errors.Join(errors.New("stored flow acceptance is invalid"), err))
	}
	if endpoint.StatusRoute != "" {
		writer.Header().Set("Location", statusLocation(endpoint.StatusRoute, request, "runId", answer.ID))
	}
	Reply(writer, status, body)
	return status
}

func (endpoint FlowEndpoint[I, S, R]) status(runtime *Runtime, writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
	if err := runtime.routeCallerWithAuth(writer, request, endpoint.PartnerMaxSkew, 0, nil, endpoint.Tenant, "read", caller, endpoint.Name); err != nil {
		return Fail(writer, err)
	}
	if endpoint.RequireMFA || endpoint.MaxAuthAge > 0 || endpoint.CheckAccess != nil || endpoint.AccessAudit || endpoint.AccessAuditMandatory || endpoint.DenyAgents || endpoint.DenyDelegated || caller.IsDelegated() {
		if err := runtime.enforceAccess((featureScope{name: endpoint.Name, shared: endpoint.Shared}).context(request.Context()), *caller, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge); err != nil {
			return Fail(writer, err)
		}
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

func (endpoint FlowEndpoint[I, S, R]) decide(runtime *Runtime, writer http.ResponseWriter, request *http.Request, caller *platform.Identity,
	trigger string, work func(context.Context, Env, S, R) error) int {
	if err := runtime.routeCallerWithAuth(writer, request, endpoint.PartnerMaxSkew, 0, endpoint.Roles, endpoint.Tenant, "write", caller, endpoint.Name); err != nil {
		return Fail(writer, err)
	}
	if endpoint.RequireMFA || endpoint.MaxAuthAge > 0 || endpoint.CheckAccess != nil || endpoint.AccessAudit || endpoint.AccessAuditMandatory || endpoint.DenyAgents || endpoint.DenyDelegated || caller.IsDelegated() {
		if err := runtime.enforceAccess((featureScope{name: endpoint.Name, shared: endpoint.Shared}).context(request.Context()), *caller, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge); err != nil {
			return Fail(writer, err)
		}
	}
	if endpoint.ReviewDenyAgents && caller.IsAgent() {
		req := AccessRequest{Action: request.Method, Target: request.URL.Path, Purpose: request.Header.Get("Purpose"), At: trackedNow(runtime)}
		if err := runtime.recordAccessAudit(request.Context(), *caller, endpoint.Name, req, AccessDecision{Policy: "four-eyes", ReasonCode: "agent_review_forbidden"}, endpoint.AccessAuditMandatory); err != nil {
			return Fail(writer, err)
		}
		return Fail(writer, Forbidden("agent callers are not permitted to decide this review"))
	}
	if endpoint.ReviewDistinctApprover && runtime.Deps.AccessAuditor == nil {
		return Fail(writer, platform.ErrUnavailable)
	}
	ctx := (featureScope{name: endpoint.Name, shared: endpoint.Shared}).context(request.Context())
	flags := runtime.flags(ctx, caller.Tenant, endpoint.Flags)
	var initiator string
	var selfApproval bool
	run, err := endpoint.transitionFlow(ctx, runtime, *caller, request.PathValue("runId"), trigger,
		func(run platform.FlowRun) (bool, error) {
			initiator = run.Principal
			principal := strings.TrimPrefix(run.Principal, "user:")
			selfApproval = endpoint.ReviewDistinctApprover && (trackedPrincipal(*caller) == run.Principal || caller.Principal() == run.Principal || !caller.IsAgent() && caller.UserID == principal || caller.IsAgent() && caller.OwnerID != "" && caller.OwnerID == principal || caller.IsDelegated() && (caller.Delegation.ImpersonatorID == principal || caller.UserID == principal))
			if selfApproval {
				return false, Forbidden("four-eyes review requires a distinct approver")
			}
			repeated := trigger == flowApply && run.State == flowApplied || trigger == flowDiscard && run.State == flowDiscarded
			return !repeated, nil
		},
		func(tx *traced, run *platform.FlowRun, state S) error {
			if endpoint.ReviewDistinctApprover || endpoint.AccessAudit || endpoint.AccessAuditMandatory {
				req := AccessRequest{Action: request.Method, Target: request.URL.Path, Purpose: request.Header.Get("Purpose"), At: trackedNow(runtime)}
				decision := AccessDecision{Allowed: true, Policy: "four-eyes", GrantRef: "initiator:" + initiator}
				if err := runtime.recordAccessAudit(ctx, *caller, endpoint.Name, req, decision, endpoint.AccessAuditMandatory || endpoint.ReviewDistinctApprover); err != nil {
					return err
				}
			}
			if work == nil {
				return nil
			}
			var result R
			if err := json.Unmarshal(run.Result, &result); err != nil {
				return err
			}
			env := Env{Tx: tx, Caller: *caller, Clock: runtime.Deps.Clock, Flags: flags}
			return work(ctx, env, state, result)
		})
	if selfApproval {
		req := AccessRequest{Action: request.Method, Target: request.URL.Path, Purpose: request.Header.Get("Purpose"), At: trackedNow(runtime)}
		decision := AccessDecision{Allowed: !selfApproval, Policy: "four-eyes", GrantRef: "initiator:" + initiator}
		if selfApproval {
			decision.ReasonCode = "self_approval_forbidden"
		}
		if auditErr := runtime.recordAccessAudit(ctx, *caller, endpoint.Name, req, decision, endpoint.AccessAuditMandatory || endpoint.ReviewDistinctApprover || selfApproval); auditErr != nil {
			return Fail(writer, auditErr)
		}
	}
	if err != nil {
		return Fail(writer, err)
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
