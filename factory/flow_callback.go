package factory

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

const flowCallbackLimit = 1 << 20

// FlowCallbackAuth identifies the partner allowed to complete a flow.
type FlowCallbackAuth struct {
	Partner string
	MaxSkew time.Duration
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
	identity, err := runtime.identifyPartner(writer, request, endpoint.CallbackAuth.MaxSkew, flowCallbackLimit)
	if err != nil {
		return Fail(writer, err)
	}
	*caller = identity
	id := request.PathValue("runId")
	lookup := (featureScope{name: endpoint.Name, readOnly: true, everyTenant: true}).context(request.Context())
	var city string
	err = runtime.transaction(lookup, platform.EveryTenant, func(tx *traced) (err error) {
		city, err = runtime.Deps.Flows.FindTenant(lookup, tx, endpoint.Name, runtime.Deps.Region, id)
		return err
	})
	if err != nil {
		return Fail(writer, err)
	}
	if identity.Partner != endpoint.CallbackAuth.Partner || (identity.Tenant != "" && identity.Tenant != city) || !identity.Can(city, "write") {
		return Fail(writer, platform.ErrNotFound)
	}
	if value := request.PathValue(endpoint.Tenant.Param); value != "" && value != city {
		return Fail(writer, platform.ErrNotFound)
	}
	caller.Tenant = city
	ctx := (featureScope{name: endpoint.Name, shared: endpoint.Shared}).context(request.Context())
	flags := runtime.flags(ctx, city, endpoint.Flags)
	trigger := flowComplete
	if endpoint.ReviewMaxAge > 0 {
		trigger = flowCompleteForReview
	}
	var hash []byte
	var complete func(context.Context, Env, S) (R, error)
	needed := func(run platform.FlowRun) (bool, error) {
		var decodeError error
		if hash, complete, decodeError = endpoint.Complete(request); decodeError != nil {
			return false, decodeError
		}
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
	run, err := transitionFlow(ctx, runtime, city, endpoint.Name, id, endpoint.StateVersion, endpoint.ReviewMaxAge, trigger, needed,
		func(tx *traced, run *platform.FlowRun, state S) error {
			env := Env{Tx: tx, Caller: *caller, Services: Services{Clock: runtime.Deps.Clock}, Flags: flags}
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
