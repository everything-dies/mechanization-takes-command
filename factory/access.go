package factory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// AccessRequest describes an action being authorized.
type AccessRequest struct {
	Action, Purpose, Target string
	At                      time.Time
}

// AccessDecision is the result of a contextual authorization check.
type AccessDecision struct {
	Allowed                      bool
	Policy, ReasonCode, GrantRef string
}

// CheckAccessFunc evaluates access in a read-only transaction.
type CheckAccessFunc func(context.Context, ReadEnv, platform.Identity, AccessRequest) (AccessDecision, error)

// ProblemError carries structured details for a rejected request.
type ProblemError struct {
	Status               int
	Code, Message, Field string
	CurrentVersion       int64
	NextAction           string
}

func (problem ProblemError) Error() string { return problem.Message }

func (runtime *Runtime) recordAccessAudit(ctx context.Context, caller platform.Identity, feature string, req AccessRequest, decision AccessDecision, mandatory bool) error {
	var err error
	if runtime.Deps.AccessAuditor == nil {
		err = platform.ErrUnavailable
	} else {
		outcome := "deny"
		if decision.Allowed {
			outcome = "allow"
		}
		event := platform.AccessAuditEvent{ID: NewID(), OccurredAt: req.At, Tenant: caller.Tenant, Actor: caller.Principal(), AgentID: caller.AgentID, OwnerID: caller.OwnerID, Feature: feature, Action: req.Action, Target: req.Target, Purpose: req.Purpose, Policy: decision.Policy, GrantRef: decision.GrantRef, Decision: outcome, TraceID: platform.TraceID(ctx)}
		if decision.ReasonCode != "" {
			event.SafeMeta = map[string]string{"reasonCode": decision.ReasonCode}
		}
		err = runtime.Deps.AccessAuditor.Record(ctx, event)
	}
	if err != nil && mandatory {
		return platform.ErrUnavailable
	}
	return nil
}

func (runtime *Runtime) recheckAuthFreshness(ctx context.Context, caller platform.Identity, feature string, request *http.Request, mandatory bool, maxAuthAge time.Duration) error {
	if maxAuthAge <= 0 {
		return nil
	}
	now := trackedNow(runtime)
	if caller.AuthFresh(now, maxAuthAge) {
		return nil
	}
	req := AccessRequest{Action: request.Method, Target: request.URL.Path, Purpose: request.Header.Get("Purpose"), At: now}
	decision := AccessDecision{Allowed: false, Policy: "mfa", ReasonCode: "step_up_required"}
	if err := runtime.recordAccessAudit(ctx, caller, feature, req, decision, mandatory || caller.IsDelegated()); err != nil {
		return err
	}
	return ProblemError{Status: http.StatusForbidden, Code: "step_up_required", Message: "fresh multi-factor authentication is required", NextAction: "step_up_mfa"}
}

func (runtime *Runtime) enforceAccess(ctx context.Context, caller platform.Identity, feature string, request *http.Request, denyAgents, denyDelegated bool, check CheckAccessFunc, audit, mandatory bool, requireMFA bool, maxAuthAge time.Duration) error {
	req := AccessRequest{Action: request.Method, Target: request.URL.Path, Purpose: request.Header.Get("Purpose"), At: trackedNow(runtime)}
	decision := AccessDecision{Allowed: true}
	var err error
	var mfaDenied bool
	delegatedDenied := caller.IsDelegated() && (denyDelegated || denyAgents || request.Method != http.MethodGet && request.Method != http.MethodHead)
	if delegatedDenied || denyAgents && caller.IsAgent() {
		decision.Allowed = false
	} else if mfaDenied = (requireMFA && !caller.HasMFA()) || (maxAuthAge > 0 && !caller.AuthFresh(req.At, maxAuthAge)); mfaDenied {
		decision.Allowed = false
		decision.Policy = "mfa"
		decision.ReasonCode = "step_up_required"
	} else if check != nil {
		scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
		scope.name, scope.readOnly, scope.isolation = feature, true, ""
		if caller.Tenant == "" {
			scope.regional = true
		}
		read := scope.context(ctx)
		err = runtime.transaction(read, caller.Tenant, func(tx *traced) error {
			var checkErr error
			decision, checkErr = check(read, ReadEnv{Tx: tx}, caller, req)
			return checkErr
		})
		if err != nil {
			if caller.IsDelegated() {
				decision.Allowed = false
				if auditErr := runtime.recordAccessAudit(ctx, caller, feature, req, decision, true); auditErr != nil {
					return auditErr
				}
			}
			return err
		}
	}
	if audit || mandatory || check != nil || !decision.Allowed || caller.IsDelegated() {
		if err = runtime.recordAccessAudit(ctx, caller, feature, req, decision, mandatory || caller.IsDelegated()); err != nil {
			return err
		}
	}
	if !decision.Allowed {
		if delegatedDenied {
			return Forbidden("delegated callers are not permitted on this route")
		}
		if denyAgents && caller.IsAgent() {
			return Forbidden("agent callers are not permitted on this route")
		}
		if mfaDenied {
			return ProblemError{Status: http.StatusForbidden, Code: "step_up_required", Message: "fresh multi-factor authentication is required", NextAction: "step_up_mfa"}
		}
		return Forbidden("access denied")
	}
	return nil
}

func (runtime *Runtime) onceWithAccess(ctx context.Context, caller platform.Identity, feature, key, fingerprint string, work func(platform.Tx) (int, any, error), request *http.Request, check CheckAccessFunc, denyAgents, denyDelegated, audit, mandatory, requireMFA bool, maxAuthAge time.Duration) (int, json.RawMessage, error) {
	return runtime.once(ctx, caller.Tenant, feature, key, fingerprint, work, func(platform.Tx, json.RawMessage) error {
		return runtime.enforceAccess(ctx, caller, feature, request, denyAgents, denyDelegated, check, audit, mandatory, requireMFA, maxAuthAge)
	})
}

func problemDetails(err error) (ProblemError, bool) {
	var value ProblemError
	if errors.As(err, &value) {
		return value, true
	}
	var pointer *ProblemError
	if errors.As(err, &pointer) && pointer != nil {
		return *pointer, true
	}
	return ProblemError{}, false
}
