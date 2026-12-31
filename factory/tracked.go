package factory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

type trackedUpload struct {
	metadata json.RawMessage
	file     File
}

type trackedInput struct {
	Fanout   bool            `json:"fanout,omitempty"`
	Upload   *StoredFile     `json:"upload,omitempty"`
	Filename string          `json:"filename,omitempty"`
	Version  int             `json:"version"`
	Input    json.RawMessage `json:"input"`
}

func trackedPrincipal(identity platform.Identity) string {
	if identity.IsDelegated() {
		return "delegate:" + identity.Delegation.ImpersonatorID + " as " + identity.UserID
	}
	if identity.AgentID != "" {
		return "agent:" + identity.AgentID
	}
	if identity.Partner != "" {
		return "partner:" + identity.Partner
	}
	return "user:" + identity.UserID
}

func (runtime *Runtime) acceptTracked[I, R, O any](ctx context.Context, endpoint Endpoint[I, R, O], caller platform.Identity,
	key string, input I, request *http.Request, submission *trackedUpload) (int, json.RawMessage, string, error) {
	if runtime.Deps.Jobs == nil || runtime.Deps.Operations == nil {
		return 0, nil, "", platform.ErrUnavailable
	}
	principal := trackedPrincipal(caller)
	if principal == "user:" {
		return 0, nil, "", Status{http.StatusUnauthorized, "missing principal"}
	}
	scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
	id := NewID()
	stored := trackedInput{Version: 1, Fanout: endpoint.FanoutTenants}
	var err error
	if submission == nil {
		stored.Input, err = json.Marshal(input)
	} else {
		file := submission.file
		stored.Input, stored.Filename = submission.metadata, file.Name
		digest := sha256.Sum256(file.Data)
		prefix := id
		if endpoint.Idempotent {
			if key == "" {
				return 0, nil, "", platform.FieldError{Field: "Idempotency-Key", Message: "is required"}
			}
			prefix = Fingerprint([]string{runtime.Deps.Region, caller.Tenant, endpoint.Name, principal, key, file.ContentType})
		}
		ref, saveErr := saveUpload(ctx, runtime.Deps.Files, scope.storageTenant(caller.Tenant), endpoint.Request.Bucket, endpoint.Request.MaxBytes, "tracked-"+prefix, digest[:], file)
		if saveErr != nil {
			return 0, nil, "", saveErr
		}
		stored.Upload = &ref
	}
	if err != nil {
		return 0, nil, "", err
	}
	encoded, err := json.Marshal(stored)
	if err != nil {
		return 0, nil, "", err
	}
	accept := func(tx platform.Tx) (int, any, error) {
		job, insertErr := runtime.Deps.Jobs.Insert(ctx, tx, platform.JobSpec{
			Kind: platform.TrackedJobKind, Queue: endpoint.Name, RecordID: id,
			Attempts: endpoint.Tracked.Attempts, Timeout: endpoint.Tracked.Timeout,
		})
		if insertErr != nil {
			return 0, nil, insertErr
		}
		operation := platform.Operation{
			ID: id, Feature: endpoint.Name, Region: runtime.Deps.Region, Tenant: scope.storageTenant(caller.Tenant),
			Principal: principal, TraceID: platform.TraceID(ctx), Input: encoded,
			Job: job, State: "queued", AcceptedAt: trackedNow(runtime),
		}
		if acceptErr := runtime.Deps.Operations.Accept(ctx, tx, operation, endpoint.Capacity.Waiting); acceptErr != nil {
			return 0, nil, acceptErr
		}
		return http.StatusAccepted, map[string]any{"accepted": true, "operation": id, "state": "queued"}, nil
	}
	var status int
	var body json.RawMessage
	if endpoint.Idempotent {
		same := any(input)
		if endpoint.Same != nil {
			same = endpoint.Same(input)
		}
		if stored.Upload != nil {
			same = []any{same, stored.Filename, stored.Upload.ContentType, stored.Upload.Checksum}
		}
		status, body, err = runtime.once(ctx, caller.Tenant, endpoint.Name, key, Fingerprint(same), accept,
			func(tx platform.Tx, body json.RawMessage) error {
				if endpoint.CheckAccess != nil || endpoint.RequireMFA || endpoint.MaxAuthAge > 0 {
					if accessErr := runtime.enforceAccess(ctx, caller, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge); accessErr != nil {
						return accessErr
					}
				}
				previousID, decodeError := acceptedOperationID(body)
				if decodeError != nil {
					return decodeError
				}
				operation, lookupError := runtime.Deps.Operations.Lookup(ctx, tx, endpoint.Name, previousID)
				if lookupError != nil {
					return lookupError
				}
				if _, reconcileError := runtime.reconcileTracked(ctx, tx, &operation); reconcileError != nil {
					return reconcileError
				}
				if scope.regional && operation.Region != runtime.Deps.Region {
					return platform.ErrNotFound
				}
				if trackedExpired(operation, trackedNow(runtime).Add(-endpoint.Tracked.Retain)) {
					return platform.ErrNotFound
				}
				return nil
			})
	} else {
		err = runtime.transaction(ctx, caller.Tenant, func(tx *traced) error {
			var answer any
			var workError error
			status, answer, workError = accept(tx)
			if workError != nil {
				return workError
			}
			body, workError = json.Marshal(answer)
			return workError
		})
	}
	if err != nil {
		return 0, nil, "", err
	}
	id, err = acceptedOperationID(body)
	if err != nil {
		return 0, nil, "", err
	}
	return status, body, statusLocation(endpoint.Tracked.Route, request, "operation", id), nil
}

func (endpoint Endpoint[I, R, O]) parseTrackedUpload(ctx context.Context, storage platform.Files, tenant string, stored trackedInput, input *I) error {
	ref := stored.Upload
	settings := endpoint.Request
	if ref == nil || settings.Format != "multipart" || ref.Bucket != settings.Bucket || ref.Size < 0 || ref.Size > settings.MaxBytes {
		return ErrMalformed
	}
	files := NewFiles(storage, tenant, map[string]FilePolicy{settings.Bucket: {Mode: "read", Limit: settings.MaxBytes}})
	reader, _, err := files.Open(ctx, ref.Bucket, ref.Name)
	if err != nil {
		return err
	}
	data, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close()); err != nil {
		return err
	}
	digest := sha256.Sum256(data)
	if int64(len(data)) != ref.Size || hex.EncodeToString(digest[:]) != ref.Checksum {
		return ErrMalformed
	}
	return endpoint.Parse(File{Name: stored.Filename, ContentType: ref.ContentType, Size: ref.Size, Data: data}, input)
}

func acceptedOperationID(body json.RawMessage) (string, error) {
	var answer struct {
		Operation string `json:"operation"`
	}
	if err := json.Unmarshal(body, &answer); err != nil || answer.Operation == "" {
		return "", errors.Join(errors.New("stored tracked acceptance is invalid"), err)
	}
	return answer.Operation, nil
}

func statusLocation(route string, request *http.Request, idParam, id string) string {
	_, path, _ := strings.Cut(route, " ")
	segments := strings.Split(path, "/")
	for index, segment := range segments {
		if len(segment) < 3 || segment[0] != '{' || segment[len(segment)-1] != '}' {
			continue
		}
		name := segment[1 : len(segment)-1]
		value := id
		if name != idParam {
			value = request.PathValue(name)
		}
		segments[index] = url.PathEscape(value)
	}
	return strings.Join(segments, "/")
}

func (endpoint Endpoint[I, R, O]) trackedStatus(runtime *Runtime, writer http.ResponseWriter, request *http.Request) {
	regional := endpoint.Tenant.From == "none"
	permission := "read"
	var roles []string
	if regional {
		permission, roles = "", endpoint.Roles
	}
	started := time.Now()
	ctx := runtime.metricContext(Trace(request.Context(), request), featureScope{name: endpoint.Name})
	writer.Header().Set(platform.TraceHeader, platform.TraceID(ctx))
	var caller platform.Identity
	if err := runtime.routeCallerWithAuth(writer, request.WithContext(ctx), endpoint.PartnerMaxSkew, 0, roles, endpoint.Tenant, permission, &caller, endpoint.Name); err != nil {
		status := Fail(writer, err)
		runtime.recordRequest(ctx, started, status)
		runtime.Log(ctx, endpoint.Name, caller.Tenant, status, map[string]any{"route": request.Pattern, "caller": caller.UserID})
		return
	}
	if endpoint.RequireMFA || endpoint.MaxAuthAge > 0 || endpoint.CheckAccess != nil || endpoint.AccessAudit || endpoint.AccessAuditMandatory || endpoint.DenyAgents || endpoint.DenyDelegated || caller.IsDelegated() {
		if accessErr := runtime.enforceAccess((featureScope{name: endpoint.Name, shared: endpoint.Shared, regional: regional}).context(ctx), caller, endpoint.Name, request, endpoint.DenyAgents, endpoint.DenyDelegated, endpoint.CheckAccess, endpoint.AccessAudit, endpoint.AccessAuditMandatory, endpoint.RequireMFA, endpoint.MaxAuthAge); accessErr != nil {
			status := Fail(writer, accessErr)
			runtime.recordRequest(ctx, started, status)
			return
		}
	}
	if runtime.Deps.Operations == nil || runtime.Deps.Jobs == nil {
		status := Fail(writer, platform.ErrUnavailable)
		runtime.recordRequest(ctx, started, status)
		runtime.Log(ctx, endpoint.Name, caller.Tenant, status, map[string]any{"route": request.Pattern, "caller": caller.UserID})
		return
	}
	operation, err := runtime.lookupTracked(ctx, caller.Tenant, endpoint.Name, request.PathValue("operation"), regional)
	if err == nil && trackedExpired(operation, trackedNow(runtime).Add(-endpoint.Tracked.Retain)) {
		err = platform.ErrNotFound
	}
	if err != nil {
		status := Fail(writer, err)
		runtime.recordRequest(ctx, started, status)
		runtime.Log(ctx, endpoint.Name, caller.Tenant, status, map[string]any{"route": request.Pattern, "caller": caller.UserID})
		return
	}
	status := platform.Status{ID: operation.ID, State: operation.State, AcceptedAt: operation.AcceptedAt}
	if !operation.StartedAt.IsZero() {
		status.StartedAt = &operation.StartedAt
	}
	if !operation.FinishedAt.IsZero() {
		status.FinishedAt = &operation.FinishedAt
	}
	if operation.State == "succeeded" {
		status.Result = operation.Result
	}
	if operation.State == "failed" && operation.FailureCode != "" {
		status.Error = &platform.StatusError{Code: operation.FailureCode}
	}
	platform.WriteStatus(writer, status)
	runtime.recordRequest(ctx, started, http.StatusOK)
	runtime.Log(ctx, endpoint.Name, caller.Tenant, http.StatusOK, map[string]any{"route": request.Pattern, "caller": caller.UserID})
}

func trackedExpired(operation platform.Operation, cutoff time.Time) bool {
	return (operation.State == "succeeded" || operation.State == "failed") &&
		!operation.FinishedAt.IsZero() && !operation.FinishedAt.After(cutoff)
}

func (runtime *Runtime) lookupTracked(ctx context.Context, tenant, feature, id string, regional bool) (platform.Operation, error) {
	operations := runtime.Deps.Operations
	var operation platform.Operation
	var changed bool
	read := (featureScope{regional: regional, readOnly: true}).context(ctx)
	err := runtime.transaction(read, tenant, func(tx *traced) error {
		var lookupError error
		operation, lookupError = operations.Lookup(read, tx, feature, id)
		if lookupError != nil {
			return lookupError
		}
		if regional && operation.Region != runtime.Deps.Region {
			return platform.ErrNotFound
		}
		changed, lookupError = runtime.reconcileTracked(read, tx, &operation)
		return lookupError
	})
	if err != nil || !changed {
		return operation, err
	}
	ctx = (featureScope{regional: regional}).context(ctx)
	err = runtime.transaction(ctx, tenant, func(tx *traced) error {
		var lookupError error
		operation, lookupError = operations.Lock(ctx, tx, feature, id)
		if lookupError != nil {
			return lookupError
		}
		if regional && operation.Region != runtime.Deps.Region {
			return platform.ErrNotFound
		}
		changed, lookupError = runtime.reconcileTracked(ctx, tx, &operation)
		if lookupError != nil || !changed {
			return lookupError
		}
		return operations.Save(ctx, tx, operation)
	})
	return operation, err
}

func (runtime *Runtime) reconcileTracked(ctx context.Context, tx platform.Tx, operation *platform.Operation) (bool, error) {
	if operation.State == "succeeded" || operation.State == "failed" {
		return false, nil
	}
	state, err := runtime.Deps.Jobs.State(ctx, tx, operation.Job)
	if errors.Is(err, platform.ErrNotFound) {
		operation.State, operation.FailureCode = "failed", "failed"
		operation.FinishedAt = trackedNow(runtime)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch {
	case state.State == "discarded" || state.State == "cancelled":
		operation.State, operation.FailureCode = "failed", state.State
		operation.Attempts, operation.FinishedAt = state.Attempts, state.FinalizedAt
		return true, nil
	case state.Waiting() && operation.State == "running":
		operation.State = "queued"
		return true, nil
	}
	return false, nil
}
