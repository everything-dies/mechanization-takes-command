package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"example.com/parking/app"
	"example.com/parking/features/check"
	pilot "example.com/parking/features/pilot-sample-size"
	"example.com/parking/store/tables"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/yaronf/httpsign"
)

const (
	callbackPartner = "optimizer"
	callbackSecret  = "parking-optimizer-test-key-00001"
	callbackBody    = `{"sampleSize":410}`
)

type sampleSizeCallback struct {
	SampleSize int32 `json:"sampleSize"`
}

func sampleSizeCallbackFlow(test *testing.T, deps platform.Dependencies, endpoint sampleEndpoint) sampleEndpoint {
	test.Helper()
	endpoint.Mode, endpoint.Poll = "callback", nil
	delete(deps.Intervals, sampleSizeQueue+".poll")
	endpoint.CallbackRoute = "POST /cities/{city}/pilot-sample-size-runs/{runId}/complete"
	endpoint.CallbackAuth = factory.FlowCallbackAuth{Partner: callbackPartner, MaxSkew: 5 * time.Minute}
	endpoint.Complete = factory.DecodeFlowCallback(func(ctx context.Context, env factory.Env, state pilot.State, callback sampleSizeCallback) (pilot.Result, error) {
		if env.Caller.Partner != callbackPartner || env.Caller.Tenant != "lisbon" || env.Clock != deps.Clock || state.PilotID != "central" {
			test.Errorf("Complete got caller %+v, clock %v and pilot %q, want Lisbon optimizer, only the configured clock and central pilot",
				env.Caller, env.Clock, state.PilotID)
		}
		if _, err := tables.PricePilots.Get(ctx, env.Tx, state.PilotID); err != nil {
			return pilot.Result{}, err
		}
		return pilot.Result{SampleSize: callback.SampleSize}, nil
	})
	return endpoint
}

func sampleSizeCallbackPartners() fake.Partners {
	return fake.Partners{
		callbackPartner: {ID: callbackPartner, Secrets: []string{callbackSecret}, Active: true, Grants: map[string][]string{"lisbon": {"write"}}},
	}
}

func signedFlowCallback(test *testing.T, path, body, partner, secret string) *http.Request {
	test.Helper()
	config := httpsign.NewSignConfig().SetKeyID(partner).SetNonce(factory.NewID())
	return garageRequestWithSignature(test, path, body, secret, config, httpsign.Headers("@method", "@path", "@query", "content-digest", "idempotency-key"))
}

type callbackFlowReads struct {
	platform.Flows
	lookups atomic.Int32
}

func (flows *callbackFlowReads) FindTenant(ctx context.Context, tx platform.Tx, feature, region, id string) (string, error) {
	flows.lookups.Add(1)
	return flows.Flows.FindTenant(ctx, tx, feature, region, id)
}

func TestFlowCallbackRequiresPartnerProvider(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	endpoint := sampleSizeCallbackFlow(test, deps, sampleSizeFlow())
	service, err := factory.Build(deps, endpoint.mount)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "partner provider") {
		test.Fatalf("callback flow started with error %v, want a missing partner provider error", err)
	}
}

func TestFlowCallbackSignatureBeforeRunLookup(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	deps.Partners = sampleSizeCallbackPartners()
	reads := &callbackFlowReads{Flows: deps.Flows}
	deps.Flows = reads
	service := startSampleSizeFlow(test, deps, sampleSizeCallbackFlow(test, deps, sampleSizeFlow()))
	const path = "/cities/lisbon/pilot-sample-size-runs/missing/complete"
	expectPartnerReply(test, service, signedFlowCallback(test, path, callbackBody, callbackPartner, strings.Repeat("x", 32)), http.StatusUnauthorized)
	var stale *http.Request
	synctest.Test(test, func(test *testing.T) {
		stale = signedFlowCallback(test, path, callbackBody, callbackPartner, callbackSecret)
	})
	expectPartnerReply(test, service, stale.WithContext(test.Context()), http.StatusUnauthorized)
	expectPartnerReply(test, service, signedFlowCallback(test, path, strings.Repeat("x", 1<<20+1), callbackPartner, callbackSecret), http.StatusRequestEntityTooLarge)
	if got := reads.lookups.Load(); got != 0 {
		test.Fatalf("invalid requests looked up %d runs, want zero", got)
	}
	first := signedFlowCallback(test, path, callbackBody, callbackPartner, callbackSecret)
	expectPartnerReply(test, service, first, http.StatusNotFound)
	replay := httptest.NewRequestWithContext(test.Context(), http.MethodPost, path, strings.NewReader(callbackBody))
	replay.Header = first.Header.Clone()
	expectPartnerReply(test, service, replay, http.StatusUnauthorized)
	if got := reads.lookups.Load(); got != 1 {
		test.Fatalf("first request and signature replay looked up %d runs, want one", got)
	}
}

func TestFlowCallbackMatching(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	partners := sampleSizeCallbackPartners()
	writer := partners[callbackPartner]
	other := writer
	other.ID = "parking-operator"
	partners[other.ID] = other
	deps.Partners = partners
	service := startSampleSizeFlow(test, deps, sampleSizeCallbackFlow(test, deps, sampleSizeFlow()))
	id, location := submitSampleSize(test, service)
	original := sampleSizeRun(test, deps, id)
	const wrongFeature, wrongRegion = "other-feature-run", "other-region-run"
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run := original
		run.ID, run.Partner = "legacy-run", ""
		if err := deps.Flows.Insert(test.Context(), tx, run); err != nil {
			return err
		}
		run.ID, run.Feature = wrongFeature, "review-parking-rates"
		if err := deps.Flows.Insert(test.Context(), tx, run); err != nil {
			return err
		}
		run.ID, run.Feature, run.Region, run.RequestKey = wrongRegion, original.Feature, "eu-west", "west-size"
		return deps.Flows.Insert(test.Context(), tx, run)
	})
	legacy := strings.Replace(location, id, "legacy-run", 1) + "/complete"
	expectPartnerReply(test, service, signedFlowCallback(test, legacy, callbackBody, other.ID, callbackSecret), http.StatusNotFound)
	expectPartnerReply(test, service, signedFlowCallback(test, legacy, callbackBody, callbackPartner, callbackSecret), http.StatusOK)
	call := func(test *testing.T, path, partner string) string {
		test.Helper()
		return expectPartnerReply(test, service, signedFlowCallback(test, path+"/complete", callbackBody, partner, callbackSecret), http.StatusNotFound).Body.String()
	}
	want := call(test, strings.Replace(location, id, "missing", 1), callbackPartner)
	for _, fixture := range []struct {
		name, path, partner, tenant string
		grants                      map[string][]string
	}{
		{"partner", location, other.ID, "", writer.Grants},
		{"city grant", location, callbackPartner, "", map[string][]string{"porto": {"write"}}},
		{"read grant", location, callbackPartner, "", map[string][]string{"lisbon": {"read"}}},
		{"partner city", location, callbackPartner, "porto", writer.Grants},
		{"path city", strings.Replace(location, "/lisbon/", "/porto/", 1), callbackPartner, "", writer.Grants},
		{"feature", strings.Replace(location, id, wrongFeature, 1), callbackPartner, "", writer.Grants},
		{"region", strings.Replace(location, id, wrongRegion, 1), callbackPartner, "", writer.Grants},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			credentials := partners[fixture.partner]
			credentials.Tenant, credentials.Grants = fixture.tenant, fixture.grants
			partners[fixture.partner] = credentials
			if got := call(test, fixture.path, fixture.partner); got != want {
				test.Errorf("callback body = %q, want the unknown run body %q", got, want)
			}
		})
	}
	if after := sampleSizeRun(test, deps, id); !reflect.DeepEqual(after, original) {
		test.Errorf("rejected callbacks left run %+v, want %+v", after, original)
	}
}

func TestFlowCallbackKeepsSubmissionPartner(test *testing.T) {
	pool := sampleSizePool(test)
	partners := sampleSizeCallbackPartners()
	other := partners[callbackPartner]
	other.ID = "parking-operator"
	partners[other.ID] = other
	start := func(partner string) factory.Service {
		deps := sampleSizeDependencies(pool, false)
		deps.Partners = partners
		endpoint := sampleSizeCallbackFlow(test, deps, sampleSizeFlow())
		endpoint.CallbackAuth.Partner = partner
		return startSampleSizeFlow(test, deps, endpoint)
	}
	_, location := submitSampleSize(test, start(callbackPartner))
	service := start(other.ID)
	path := location + "/complete"
	expectPartnerReply(test, service, signedFlowCallback(test, path, callbackBody, other.ID, callbackSecret), http.StatusNotFound)
	expectPartnerReply(test, service, signedFlowCallback(test, path, callbackBody, callbackPartner, callbackSecret), http.StatusOK)
}

func TestFlowCallbackVersionAndExpiry(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	deps.Partners = sampleSizeCallbackPartners()
	service := startSampleSizeFlow(test, deps, sampleSizeCallbackFlow(test, deps, sampleSizeFlow()))
	id, location := submitSampleSize(test, service)
	call := func(body string, status int) {
		test.Helper()
		expectPartnerReply(test, service, signedFlowCallback(test, location+"/complete", body, callbackPartner, callbackSecret), status)
	}
	changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
		run.StateVersion++
		return nil
	})
	before := sampleSizeRun(test, deps, id)
	call(callbackBody, http.StatusServiceUnavailable)
	call(`["a newer body"]`, http.StatusServiceUnavailable)
	if after := sampleSizeRun(test, deps, id); !reflect.DeepEqual(after, before) {
		test.Fatalf("newer run changed to %+v, want %+v", after, before)
	}
	changeSampleSizeRun(test, deps, id, func(_ platform.Tx, run *platform.FlowRun) error {
		run.StateVersion--
		return nil
	})
	before = sampleSizeRun(test, deps, id)
	call(`{"sampleSize":`, http.StatusBadRequest)
	if after := sampleSizeRun(test, deps, id); !reflect.DeepEqual(after, before) {
		test.Fatalf("invalid JSON changed run to %+v, want %+v", after, before)
	}
	deps.Clock.(*fake.Clock).Advance(before.ExpiresAt.Sub(deps.Clock.Now()))
	call(callbackBody, http.StatusConflict)
	expired := sampleSizeRun(test, deps, id)
	if expired.State != "timed_out" || !expired.FinishedAt.Equal(before.ExpiresAt) || expired.Result != nil || expired.CompletionHash != nil {
		test.Fatalf("expired run = %+v, want timed_out at %s without a result or completion hash", expired, before.ExpiresAt)
	}
	assertSampleSizeGuardReleased(test, deps)
	call(callbackBody, http.StatusConflict)
	if after := sampleSizeRun(test, deps, id); !reflect.DeepEqual(after, expired) {
		test.Fatalf("late callback changed run to %+v, want %+v", after, expired)
	}
}

func TestFlowCallbackCompleteRollback(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	deps.Partners = sampleSizeCallbackPartners()
	endpoint := sampleSizeCallbackFlow(test, deps, sampleSizeFlow())
	endpoint.Complete = factory.DecodeFlowCallback(func(ctx context.Context, env factory.Env, state pilot.State, _ sampleSizeCallback) (pilot.Result, error) {
		row, err := tables.PricePilots.Get(ctx, env.Tx, state.PilotID)
		if err != nil {
			return pilot.Result{}, err
		}
		row.StartsAt.Time = row.StartsAt.Time.Add(time.Minute) // the guard is gone in this transaction
		if _, err := tables.PricePilots.Put(ctx, env.Tx, row, row.Version); err != nil {
			return pilot.Result{}, err
		}
		return pilot.Result{}, platform.FieldError{Field: "sampleSize", Message: "is too small"}
	})
	service := startSampleSizeFlow(test, deps, endpoint)
	id, location := submitSampleSize(test, service)
	run, row := sampleSizeRun(test, deps, id), reviewPilot(test, deps, id)
	answer := expectPartnerReply(test, service, signedFlowCallback(test, location+"/complete", callbackBody, callbackPartner, callbackSecret), http.StatusBadRequest)
	if !strings.Contains(answer.Body.String(), "is too small") {
		test.Errorf("refused callback = %s, want the reason of Complete", answer.Body)
	}
	if after := sampleSizeRun(test, deps, id); !reflect.DeepEqual(after, run) {
		test.Errorf("run after a refused callback = %+v, want %+v", after, run)
	}
	if after := reviewPilot(test, deps, id); after != row {
		test.Errorf("pilot after a refused callback = %+v, want %+v", after, row)
	}
}

func TestFlowCallbackPreemptsDispatchAndRepeats(test *testing.T) {
	for _, state := range []string{"completed", "ready"} {
		test.Run(state, func(test *testing.T) {
			pool := sampleSizePool(test)
			deps := sampleSizeDependencies(pool, false)
			deps.Partners = sampleSizeCallbackPartners()
			dispatchService(&deps, "https://experimentation.parking.example")
			endpoint := sampleSizeFlow()
			if state == "ready" {
				endpoint = sampleSizeReviewFlow()
			}
			var dispatches atomic.Int32
			endpoint.Dispatch = func(context.Context, app.Services, string, *pilot.State) error {
				dispatches.Add(1)
				return nil
			}
			service := startSampleSizeFlow(test, deps, sampleSizeCallbackFlow(test, deps, endpoint))
			id, location := submitSampleSize(test, service)
			call := func(body string, status int) *httptest.ResponseRecorder {
				test.Helper()
				return expectPartnerReply(test, service, signedFlowCallback(test, location+"/complete", body, callbackPartner, callbackSecret), status)
			}
			const body = `{ "sampleSize": 410 }`
			first := call(body, http.StatusOK)
			completed := sampleSizeRun(test, deps, id)
			expectedHash := sha256.Sum256([]byte(body))
			var result pilot.Result
			if err := json.Unmarshal(completed.Result, &result); err != nil || completed.State != state ||
				result.SampleSize != 410 || !bytes.Equal(completed.CompletionHash, expectedHash[:]) {
				test.Fatalf("callback stored state %q, result %s and hash %x, want %q, %s and %x",
					completed.State, completed.Result, completed.CompletionHash, state, sampleSizeResult, expectedHash)
			}
			if state == "ready" {
				reviewPilot(test, deps, id)
			} else {
				assertSampleSizeGuardReleased(test, deps)
			}
			if err := deps.Jobs.(admissionJobs).Jobs.Start(test.Context()); err != nil {
				test.Fatal(err)
			}
			waitDispatchJob(test, pool, completed.Job, "completed", 1)
			for _, response := range []*httptest.ResponseRecorder{
				call(body, http.StatusOK),
				check.Request(test.Context(), service, http.MethodGet, location, "officer", ""),
			} {
				if response.Code != http.StatusOK || response.Body.String() != first.Body.String() {
					test.Fatalf("callback status = %d %s, want the stored status %s", response.Code, response.Body, first.Body)
				}
			}
			call(callbackBody, http.StatusConflict)
			call(`{"sampleSize":411}`, http.StatusConflict)
			if after := sampleSizeRun(test, deps, id); !reflect.DeepEqual(after, completed) || dispatches.Load() != 0 {
				test.Fatalf("run after dispatch and repeats = %+v, Dispatch called %d times, want %+v and zero calls", after, dispatches.Load(), completed)
			}
		})
	}
}

func TestFlowSignedBodyCorrelation(test *testing.T) {
	deps := sampleSizeDependencies(sampleSizePool(test), false)
	deps.Partners = sampleSizeCallbackPartners()
	endpoint := sampleSizeCallbackFlow(test, deps, sampleSizeReviewFlow())
	endpoint.Dispatch, endpoint.Attempts, endpoint.Timeout, endpoint.Workers = nil, 0, 0, 0
	endpoint.StatusRoute, endpoint.DiscardRoute = "", ""
	const path = "/pilot-results"
	endpoint.CallbackRoute = "POST " + path
	correlations := 0
	endpoint.CallbackRunID = func(body []byte) (string, error) {
		correlations++
		var message struct{ RunID string }
		if err := json.Unmarshal(body, &message); err != nil {
			return "", platform.FieldError{Field: "body", Message: "invalid callback"}
		}
		clear(body) // the decoder and replay hash must still see the signed bytes
		return message.RunID, nil
	}
	service := startSampleSizeFlow(test, deps, endpoint)
	ctx := test.Context()
	submission := requestSampleSize(ctx, service, sampleSizeSubmit, "central")
	status := check.Decode[platform.Status](test, submission)
	if submission.Code != http.StatusAccepted || submission.Header().Get("Location") != "" || status.State != "running" ||
		status.StartedAt == nil || !status.StartedAt.Equal(status.AcceptedAt) {
		test.Fatalf("submission = %d %v %s", submission.Code, submission.Header(), submission.Body)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run, err := deps.Flows.Lookup(ctx, tx, sampleSizeQueue, status.ID)
		if run.Job != (platform.JobRef{}) {
			test.Errorf("unexpected dispatch job %+v", run.Job)
		}
		return err
	})
	location := "/cities/lisbon/pilot-sample-size-runs/" + status.ID
	if got := check.Request(ctx, service, http.MethodGet, location, "officer", ""); got.Code != http.StatusNotFound {
		test.Fatalf("undeclared status returned %d", got.Code)
	}
	expectPartnerReply(test, service, signedFlowCallback(test, path, "{", callbackPartner, strings.Repeat("x", 32)), http.StatusUnauthorized)
	if correlations != 0 {
		test.Fatal("invalid signature reached correlation")
	}
	send := func(body string, want int) *httptest.ResponseRecorder {
		test.Helper()
		return expectPartnerReply(test, service, signedFlowCallback(test, path, body, callbackPartner, callbackSecret), want)
	}
	send("{", http.StatusBadRequest)
	send(callbackBody, http.StatusBadRequest)
	send(`{"runId":"missing"}`, http.StatusNotFound)
	body := `{"runId":"` + status.ID + `","sampleSize":410}`
	for range 2 {
		ready := check.Decode[platform.Status](test, send(body, http.StatusOK))
		if ready.ID != status.ID || ready.State != "ready" || string(ready.Result) != sampleSizeResult {
			test.Fatalf("callback result = %+v", ready)
		}
	}
	send(body+" ", http.StatusConflict)
	decideSampleSize(test, service, location, "discard", "officer", http.StatusNotFound)
	reviewPilot(test, deps, status.ID)
	deps.Clock.(*fake.Clock).Advance(sampleSizeReviewAge)
	decideSampleSize(test, service, location, "apply", "officer", http.StatusConflict)
	reviewPilot(test, deps, "")
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run, err := deps.Flows.Lookup(ctx, tx, sampleSizeQueue, status.ID)
		if run.State != "timed_out" {
			test.Errorf("expired review = %s", run.State)
		}
		return err
	})
}
