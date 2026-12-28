package factory

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

const flowCallbackLimit = 1 << 20

// FlowCallbackAuth identifies the partner allowed to complete a flow.
type FlowCallbackAuth struct {
	Partner string
	MaxSkew time.Duration
}

// FlowCallbackFile declares the bucket and bounds of a raw callback body.
type FlowCallbackFile struct {
	Bucket   string
	MaxBytes int64
	Types    []string
}

// StoredFile identifies an object and its SHA-256 checksum in hexadecimal.
type StoredFile struct {
	Bucket      string `json:"bucket"`
	Name        string `json:"name"`
	ContentType string `json:"contentType"`
	Size        int64  `json:"size"`
	Checksum    string `json:"checksum"`
}

// DecodeFlowCallback binds the signed JSON body to a typed Complete contract.
func DecodeFlowCallback[S, C, R any](complete func(context.Context, Env, S, C) (R, error)) func(*http.Request) ([]byte, func(context.Context, Env, S) (R, error), error) {
	return func(request *http.Request) ([]byte, func(context.Context, Env, S) (R, error), error) {
		var callback C
		hash := sha256.New()
		// DecodeLimit normalizes an empty body to an empty object, so hash the original bytes as it reads them.
		request.Body = io.NopCloser(io.TeeReader(request.Body, hash))
		if _, err := DecodeLimit(request, &callback, flowCallbackLimit); err != nil {
			return nil, nil, err
		}
		return hash.Sum(nil), func(ctx context.Context, env Env, state S) (R, error) {
			return complete(ctx, env, state, callback)
		}, nil
	}
}

func (endpoint FlowEndpoint[I, S, R]) callback(runtime *Runtime, writer http.ResponseWriter, request *http.Request, caller *platform.Identity) int {
	limit := int64(flowCallbackLimit)
	if endpoint.CallbackFile != nil {
		limit = endpoint.CallbackFile.MaxBytes
	}
	identity, err := runtime.identifyPartner(writer, request, endpoint.CallbackAuth.MaxSkew, limit)
	if err != nil {
		return Fail(writer, err)
	}
	*caller = identity
	id := request.PathValue("runId")
	if endpoint.CallbackRunID != nil {
		// Authentication has bounded and verified the body. Keep the signed bytes intact for completion.
		body, readErr := io.ReadAll(request.Body)
		if readErr != nil {
			return Fail(writer, Status{http.StatusBadRequest, "the body cannot be read"})
		}
		request.Body = io.NopCloser(bytes.NewReader(body))
		id, err = endpoint.CallbackRunID(bytes.Clone(body))
		if err != nil {
			return Fail(writer, err)
		}
		if strings.TrimSpace(id) == "" {
			return Fail(writer, platform.FieldError{Field: "runId", Message: "is required"})
		}
	}
	city, err := runtime.findFlowTenant(request.Context(), endpoint.Name, id)
	if err != nil {
		return Fail(writer, err)
	}
	if (identity.Tenant != "" && identity.Tenant != city) || !identity.Can(city, "write") {
		return Fail(writer, platform.ErrNotFound)
	}
	if value := request.PathValue(endpoint.Tenant.Param); value != "" && value != city {
		return Fail(writer, platform.ErrNotFound)
	}
	caller.Tenant = city
	ctx := (featureScope{name: endpoint.Name, shared: endpoint.Shared}).context(request.Context())
	trigger := flowComplete
	if endpoint.ReviewMaxAge > 0 {
		trigger = flowCompleteForReview
	}
	var hash []byte
	var complete func(context.Context, Env, S) (R, error)
	if endpoint.CallbackFile != nil {
		var run platform.FlowRun
		if run, hash, complete, err = endpoint.receiveFile(ctx, runtime, writer, request, *caller, id); err != nil {
			return Fail(writer, err)
		}
		if complete == nil {
			platform.WriteStatus(writer, flowStatus(run))
			return http.StatusOK
		}
	}
	needed := func(run platform.FlowRun) (bool, error) {
		if complete == nil {
			var decodeError error
			if hash, complete, decodeError = endpoint.Complete(request); decodeError != nil {
				return false, decodeError
			}
		}
		return callbackNeeded(run, hash)
	}
	flags := runtime.flags(ctx, city, endpoint.Flags)
	run, err := endpoint.transitionFlow(ctx, runtime, *caller, id, trigger, needed,
		func(tx *traced, run *platform.FlowRun, state S) error {
			env := Env{Tx: tx, Caller: *caller, Clock: runtime.Deps.Clock, Flags: flags}
			result, completeError := complete(ctx, env, state)
			if completeError != nil {
				return completeError
			}
			run.CompletionHash = hash
			run.Result, completeError = json.Marshal(result)
			return completeError
		})
	if err != nil {
		return Fail(writer, err)
	}
	platform.WriteStatus(writer, flowStatus(run))
	return http.StatusOK
}

func (runtime *Runtime) findFlowTenant(ctx context.Context, feature, id string) (string, error) {
	if runtime.Deps.Flows == nil {
		return "", platform.ErrUnavailable
	}
	lookup := (featureScope{name: feature, readOnly: true, everyTenant: true}).context(ctx)
	var city string
	err := runtime.transaction(lookup, platform.EveryTenant, func(tx *traced) (err error) {
		city, err = runtime.Deps.Flows.FindTenant(lookup, tx, feature, runtime.Deps.Region, id)
		return err
	})
	return city, err
}

func (endpoint FlowEndpoint[I, S, R]) checkCallbackPartner(run platform.FlowRun, partner string) error {
	// Runs submitted before partner persistence use the current declaration.
	if partner != cmp.Or(run.Partner, endpoint.CallbackAuth.Partner) {
		return platform.ErrNotFound
	}
	return nil
}

// callbackNeeded tells whether a callback with this hash must complete the run. It is false when the run already has it.
func callbackNeeded(run platform.FlowRun, hash []byte) (bool, error) {
	switch run.State {
	case flowTimedOut, flowFailed:
		return false, Conflict("the flow has ended")
	case flowCompleted, flowReady, flowApplied, flowDiscarded:
		if bytes.Equal(run.CompletionHash, hash) {
			return false, nil
		}
		return false, Conflict("the flow already received a different completion")
	}
	return true, nil
}

// receiveFile saves the signed body before the transaction that completes the run, because no transaction waits for an
// outside service. It returns no completion when the run already has this file.
func (endpoint FlowEndpoint[I, S, R]) receiveFile(ctx context.Context, runtime *Runtime, writer http.ResponseWriter, request *http.Request, caller platform.Identity, id string) (run platform.FlowRun, hash []byte, complete func(context.Context, Env, S) (R, error), err error) {
	city := caller.Tenant
	read := (featureScope{name: endpoint.Name, readOnly: true}).context(ctx)
	err = runtime.transaction(read, city, func(tx *traced) (err error) {
		run, err = runtime.Deps.Flows.Lookup(read, tx, endpoint.Name, id)
		return err
	})
	if err != nil {
		return run, nil, nil, err
	}
	if err = endpoint.checkCallbackPartner(run, caller.Partner); err != nil {
		return run, nil, nil, err
	}
	// A newer build can accept other media types, so its version comes before the check of the file.
	if err = checkFlowVersion(run, endpoint.StateVersion); err != nil {
		return run, nil, nil, err
	}
	if request.Header.Get("Content-Type") == "" {
		return run, nil, nil, Status{http.StatusUnsupportedMediaType, "the upload media type is required"}
	}
	file, err := upload(writer, request, Request{Format: "raw", MaxBytes: endpoint.CallbackFile.MaxBytes, Accept: endpoint.CallbackFile.Types})
	if err != nil {
		return run, nil, nil, err
	}
	digest := sha256.Sum256(file.Data)
	if change, neededError := callbackNeeded(run, digest[:]); neededError != nil || !change {
		return run, nil, nil, neededError
	}
	if flowExpired(run, trackedNow(runtime)) {
		// The transition ends this run as timed out, so its file is not saved.
		return run, digest[:], func(context.Context, Env, S) (result R, err error) {
			return result, Conflict("the flow expired")
		}, nil
	}
	stored, err := saveUpload(ctx, runtime.Deps.Files, city, endpoint.CallbackFile.Bucket, endpoint.CallbackFile.MaxBytes, id, digest[:], file)
	if err != nil {
		return run, nil, nil, err
	}
	return run, digest[:], func(ctx context.Context, env Env, state S) (R, error) {
		return endpoint.CompleteFile(ctx, env, state, stored)
	}, nil
}

func saveUpload(ctx context.Context, storage platform.Files, city, bucket string, limit int64, id string, hash []byte, file File) (StoredFile, error) {
	checksum := hex.EncodeToString(hash)
	name := id + "-" + checksum
	files := NewFiles(storage, city, map[string]FilePolicy{bucket: {Mode: "write", Limit: limit}})
	info, err := files.Save(ctx, bucket, name, bytes.NewReader(file.Data),
		platform.FileInfo{ContentType: file.ContentType, Checksum: checksum}, platform.SaveOptions{IfAbsent: true})
	if errors.Is(err, platform.ErrConflict) {
		info, err = files.Info(ctx, bucket, name)
		if err == nil && (!strings.EqualFold(info.Checksum, checksum) || info.Size != file.Size) {
			err = platform.ErrConflict
		}
	}
	if err != nil {
		return StoredFile{}, err
	}
	return StoredFile{Bucket: bucket, Name: name, ContentType: info.ContentType, Size: file.Size, Checksum: checksum}, nil
}
