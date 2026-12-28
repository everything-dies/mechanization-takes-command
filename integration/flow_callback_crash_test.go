package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	zone "github.com/fernandocamargo/contracts-experiment/service-contracts/features/optimize-zone-rates"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/blobfiles"
	optimizer "github.com/fernandocamargo/contracts-experiment/service-contracts/services/optimizer/client"
	"gocloud.dev/blob"
)

const zoneNotification = "zone-rates.optimized"

type zoneGate struct {
	flowHostFixture
	optimizer *httptest.Server
	requests  chan optimizer.OptimizeZoneRatesRequest
	bucketURL string
	bucket    *blob.Bucket
}

func newZoneGate(test *testing.T, dispatchReply <-chan struct{}) zoneGate {
	test.Helper()
	fixture := zoneGate{
		flowHostFixture: newFlowHost(test, false, false),
		requests:        make(chan optimizer.OptimizeZoneRatesRequest, 4),
		bucketURL:       (&url.URL{Scheme: "file", Path: test.TempDir()}).String(),
	}
	bucket, err := blob.OpenBucket(fixture.ctx, fixture.bucketURL)
	if err != nil {
		test.Fatal(err)
	}
	fixture.bucket = bucket
	test.Cleanup(func() {
		if err := bucket.Close(); err != nil {
			test.Error(err)
		}
	})
	fixture.optimizer = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var input optimizer.OptimizeZoneRatesRequest
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
			test.Errorf("decode optimizer request: %v", err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case fixture.requests <- input:
		case <-request.Context().Done():
			return
		}
		if dispatchReply != nil {
			select {
			case <-dispatchReply:
			case <-request.Context().Done():
				return
			}
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	test.Cleanup(fixture.optimizer.Close)
	return fixture
}

func (fixture zoneGate) startZone(test *testing.T, name, database string) *runningHost {
	test.Helper()
	env := hostEnvironment(test, fixture.pool, database, fixture.issuer, fixture.pubsub, fixture.broker,
		map[string]string{"optimizer": fixture.optimizer.URL}, map[string]string{zoneFlow + ".sweep": "3s"})
	for _, setting := range env {
		if raw, ok := strings.CutPrefix(setting, "SC_BUCKETS="); ok {
			var buckets map[string]blobfiles.Config
			if err := json.Unmarshal([]byte(raw), &buckets); err != nil {
				test.Fatal(err)
			}
			buckets["results"] = blobfiles.Config{URL: fixture.bucketURL, Scope: "tenant"}
			config, err := json.Marshal(buckets)
			if err != nil {
				test.Fatal(err)
			}
			env = append(env, "SC_BUCKETS="+string(config))
			break
		}
	}
	env = append(env, fmt.Sprintf(`SC_PARTNERS={"optimizer":{"tenant":"lisbon","active":true,"grants":{"lisbon":["write"]},"secrets":[%q]}}`, callbackSecret))
	host := startHost(test, fixture.ctx, fixture.binary, env, name)
	waitHost(test, fixture.ctx, name+" readiness", func() bool {
		return host.status(test, fixture.ctx, "/readyz", "") == http.StatusOK
	})
	awaitFlowSweeps(test, fixture.admin, zoneFlow, 1)
	return host
}

func (fixture zoneGate) submitZone(test *testing.T, host *runningHost) string {
	test.Helper()
	headers := fixture.bearer()
	headers.Set("Content-Type", "application/json")
	headers.Set("Idempotency-Key", "central-zone-rates")
	id := acceptedFlow(test, waitRelayEvent(test, fixture.ctx, flowGateRequest(fixture.ctx, host, http.MethodPost,
		"/cities/lisbon/zones/central/optimize-rates", "{}", headers)))
	got := waitRelayEvent(test, fixture.ctx, fixture.requests)
	want := optimizer.OptimizeZoneRatesRequest{Key: id + "/dispatch", RunId: id, City: "lisbon", ZoneId: "central"}
	if got != want {
		test.Fatalf("optimizer request = %+v, want %+v", got, want)
	}
	return id
}

func (fixture zoneGate) callback(test *testing.T, host *runningHost, id, body string) <-chan flowSubmission {
	test.Helper()
	path := zonePath + id + "/complete?zone=central"
	return fixture.sendCallback(host, path, body, zoneCallbackHeaders(test, path, body))
}

func zoneCallbackHeaders(test *testing.T, path, body string) http.Header {
	test.Helper()
	headers := signedFlowCallback(test, path, body, callbackPartner, callbackSecret).Header
	headers.Set("Content-Type", "application/json")
	return headers
}

func (fixture zoneGate) sendCallback(host *runningHost, path, body string, headers http.Header) <-chan flowSubmission {
	return flowGateRequest(fixture.ctx, host, http.MethodPost, path, body, headers)
}

func zoneGateResult(id, body string) zone.Result {
	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
	return zone.Result{File: factory.StoredFile{Bucket: "results", Name: id + "-" + checksum, ContentType: "application/json",
		Size: int64(len(body)), Checksum: checksum}}
}

func (fixture zoneGate) requireZoneOutcome(test *testing.T, id, state, body string) {
	test.Helper()
	var result string
	notifications := 0
	if body != "" {
		data, err := json.Marshal(zoneGateResult(id, body))
		if err != nil {
			test.Fatal(err)
		}
		result, notifications = string(data), 1
	}
	requireFlowOutcome(test, fixture.admin, id, state, result, 1, 0, flowMessageCount{zoneNotification, notifications})
	var deliveries int
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT count(*) FROM public.outbox_deliveries d
		JOIN public.outbox_messages m ON (d.tenant, d.message_id) = (m.tenant, m.id)
		WHERE d.tenant = 'lisbon' AND d.sink = 'tariff-changes' AND m.topic = $1`, zoneNotification).Scan(&deliveries)
	if err != nil || deliveries != notifications {
		test.Fatalf("tariff deliveries = %d, error = %v, want %d", deliveries, err, notifications)
	}
}

func (fixture zoneGate) requireZoneFile(test *testing.T, id, body string) {
	test.Helper()
	key := "lisbon/" + zoneGateResult(id, body).File.Name
	stored, err := fixture.bucket.ReadAll(fixture.ctx, key)
	if err != nil || string(stored) != body {
		test.Fatalf("zone-rate file %q = %q, error = %v, want %q", key, stored, err, body)
	}
}

func TestFlowCallbackInPending(test *testing.T) {
	dispatchReply := make(chan struct{})
	fixture := newZoneGate(test, dispatchReply)
	host := fixture.startZone(test, "zone-callback-pending", "")
	id := fixture.submitZone(test, host)
	fixture.requireZoneOutcome(test, id, "pending", "")
	answer := waitRelayEvent(test, fixture.ctx, fixture.callback(test, host, id, zoneBody))
	requireFlowReply(test, answer, http.StatusOK)
	fixture.requireZoneOutcome(test, id, "completed", zoneBody)
	fixture.requireZoneFile(test, id, zoneBody)
	var job platform.JobRef
	if err := fixture.admin.QueryRow(fixture.ctx, "SELECT job_id, job_queue FROM public.flow_runs WHERE id = $1", id).
		Scan(&job.ID, &job.Queue); err != nil {
		test.Fatal(err)
	}
	version := fixture.flowRunVersion(test, id)
	close(dispatchReply)
	waitDispatchJob(test, fixture.pool, job, "completed", 1)
	fixture.requireZoneOutcome(test, id, "completed", zoneBody)
	fixture.requireStoredFlowReply(test, host, zonePath+id, answer)
	fixture.requireFlowRunVersion(test, id, version)
}

func TestFlowCallbackKillAfterSignatureClaim(test *testing.T) {
	fixture := newZoneGate(test, nil)
	boundary := newPostgresBoundary("SELECT city FROM public.flow_run_tenants")
	armed := make(chan struct{})
	boundary.beforeQuery, boundary.armed = true, armed
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	host := fixture.startZone(test, "zone-callback-claimed", address)
	id := fixture.submitZone(test, host)
	waitFlowState(test, fixture.flowHostFixture, id, "running")
	path := zonePath + id + "/complete?zone=central"
	headers := zoneCallbackHeaders(test, path, zoneBody)
	close(armed)
	answer := fixture.sendCallback(host, path, zoneBody, headers)
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	var claims int
	err := fixture.admin.QueryRow(fixture.ctx, "SELECT count(*) FROM public.partner_signatures WHERE partner = $1", callbackPartner).Scan(&claims)
	if err != nil || claims != 1 {
		test.Fatalf("committed optimizer signature claims = %d, error = %v, want one", claims, err)
	}
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	interruptedSubmission(test, fixture.ctx, answer)
	fixture.requireZoneOutcome(test, id, "running", "")
	expectZoneObjects(test, fixture.bucket, "")

	restart := fixture.startZone(test, "zone-callback-claim-recovery", "")
	replay := waitRelayEvent(test, fixture.ctx, fixture.sendCallback(restart, path, zoneBody, headers))
	requireFlowReply(test, replay, http.StatusUnauthorized)
	expectZoneObjects(test, fixture.bucket, "")
	fixture.requireZoneOutcome(test, id, "running", "")
	fresh := waitRelayEvent(test, fixture.ctx, fixture.callback(test, restart, id, zoneBody))
	fixture.requireStoredFlowReply(test, restart, zonePath+id, fresh)
	fixture.requireZoneOutcome(test, id, "completed", zoneBody)
	fixture.requireZoneFile(test, id, zoneBody)
	expectZoneObjects(test, fixture.bucket, "lisbon/"+zoneGateResult(id, zoneBody).File.Name)
}

func TestFlowCallbackKillAfterFileStore(test *testing.T) {
	fixture := newZoneGate(test, nil)
	host := fixture.startZone(test, "zone-callback-file-stored", "")
	id := fixture.submitZone(test, host)
	waitFlowState(test, fixture.flowHostFixture, id, "running")
	lock := fixture.lockGateRun(test, id)
	answer := fixture.callback(test, host, id, zoneBody)
	waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, gateRunLockQuery, 1)
	key := "lisbon/" + zoneGateResult(id, zoneBody).File.Name
	fixture.requireZoneFile(test, id, zoneBody)
	expectZoneObjects(test, fixture.bucket, key)
	host.stop(test, syscall.SIGKILL)
	interruptedSubmission(test, fixture.ctx, answer)
	lock.release(test, fixture.ctx)
	fixture.requireZoneOutcome(test, id, "running", "")

	restart := fixture.startZone(test, "zone-callback-file-recovery", "")
	retry := waitRelayEvent(test, fixture.ctx, fixture.callback(test, restart, id, zoneBody))
	fixture.requireStoredFlowReply(test, restart, zonePath+id, retry)
	fixture.requireZoneOutcome(test, id, "completed", zoneBody)
	expectZoneObjects(test, fixture.bucket, key)
	fixture.requireZoneFile(test, id, zoneBody)
}

func TestFlowCallbackKillAfterCommit(test *testing.T) {
	fixture := newZoneGate(test, nil)
	boundary, armed := flowGateCommit()
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	host := fixture.startZone(test, "zone-callback-committed", address)
	id := fixture.submitZone(test, host)
	waitFlowState(test, fixture.flowHostFixture, id, "running")
	close(armed)
	answer := fixture.callback(test, host, id, zoneBody)
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	fixture.requireZoneOutcome(test, id, "completed", zoneBody)
	version := fixture.flowRunVersion(test, id)
	stored := waitRelayEvent(test, fixture.ctx, flowGateRequest(fixture.ctx, host, http.MethodGet, zonePath+id, "", fixture.bearer()))
	requireFlowReply(test, stored, http.StatusOK)
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	interruptedSubmission(test, fixture.ctx, answer)

	restart := fixture.startZone(test, "zone-callback-commit-recovery", "")
	retry := waitRelayEvent(test, fixture.ctx, fixture.callback(test, restart, id, zoneBody))
	fixture.requireStoredFlowReply(test, restart, zonePath+id, retry)
	if !bytes.Equal(retry.body, stored.body) {
		test.Fatalf("callback retry = %s, committed status = %s", retry.body, stored.body)
	}
	fixture.requireZoneOutcome(test, id, "completed", zoneBody)
	fixture.requireFlowRunVersion(test, id, version)
}

func TestFlowConflictingCallbacks(test *testing.T) {
	const riverfrontPlan = `{"hourlyCents":450}`
	for _, order := range []struct{ name, first, second string }{
		{"central-first", zoneBody, riverfrontPlan},
		{"riverfront-first", riverfrontPlan, zoneBody},
	} {
		test.Run(order.name, func(test *testing.T) {
			fixture := newZoneGate(test, nil)
			host := fixture.startZone(test, "zone-callback-"+order.name, "")
			id := fixture.submitZone(test, host)
			waitFlowState(test, fixture.flowHostFixture, id, "running")
			lock := fixture.lockGateRun(test, id)
			first := fixture.callback(test, host, id, order.first)
			waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, gateRunLockQuery, 1)
			second := fixture.callback(test, host, id, order.second)
			waitFlowLocks(test, fixture.ctx, fixture.admin, lock.pid, gateRunLockQuery, 2)
			lock.release(test, fixture.ctx)
			fixture.requireStoredFlowReply(test, host, zonePath+id, waitRelayEvent(test, fixture.ctx, first))
			requireFlowReply(test, waitRelayEvent(test, fixture.ctx, second), http.StatusConflict)
			fixture.requireZoneOutcome(test, id, "completed", order.first)
			fixture.requireZoneFile(test, id, order.first)
		})
	}
}

func flowGateRequest(ctx context.Context, host *runningHost, method, path, body string, headers http.Header) <-chan flowSubmission {
	reply := make(chan flowSubmission, 1)
	go func() {
		request, err := http.NewRequestWithContext(ctx, method, host.base+path, strings.NewReader(body))
		if err != nil {
			reply <- flowSubmission{err: err}
			return
		}
		request.Header = headers.Clone()
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			reply <- flowSubmission{err: err}
			return
		}
		defer func() { _ = response.Body.Close() }()
		data, err := io.ReadAll(response.Body)
		reply <- flowSubmission{code: response.StatusCode, body: data, err: err}
	}()
	return reply
}

func (fixture flowHostFixture) bearer() http.Header {
	return http.Header{"Authorization": {"Bearer " + fixture.token}}
}

func requireFlowReply(test *testing.T, answer flowSubmission, want int) {
	test.Helper()
	if answer.err != nil || answer.code != want {
		test.Fatalf("flow reply = %d %s, error = %v, want %d", answer.code, answer.body, answer.err, want)
	}
}

func (fixture flowHostFixture) requireStoredFlowReply(test *testing.T, host *runningHost, path string, answer flowSubmission) {
	test.Helper()
	requireFlowReply(test, answer, http.StatusOK)
	stored := waitRelayEvent(test, fixture.ctx, flowGateRequest(fixture.ctx, host, http.MethodGet, path, "", fixture.bearer()))
	requireFlowReply(test, stored, http.StatusOK)
	if !bytes.Equal(answer.body, stored.body) {
		test.Fatalf("flow reply = %s, stored status = %s", answer.body, stored.body)
	}
}

const gateRunLockQuery = pilotLockQuery + " WHERE tenant = $1 AND feature = $2 AND id = $3 FOR UPDATE"

func (fixture flowHostFixture) lockGateRun(test *testing.T, id string) flowRowLock {
	test.Helper()
	return lockFlowRow(test, fixture.ctx, fixture.admin, "SELECT pg_backend_pid() FROM public.flow_runs WHERE id = $1 FOR UPDATE", id)
}

func (fixture flowHostFixture) flowRunVersion(test *testing.T, id string) int64 {
	test.Helper()
	var version int64
	if err := fixture.admin.QueryRow(fixture.ctx, "SELECT version FROM public.flow_runs WHERE id = $1", id).Scan(&version); err != nil {
		test.Fatalf("read version of run %q: %v", id, err)
	}
	return version
}

func (fixture flowHostFixture) requireFlowRunVersion(test *testing.T, id string, want int64) {
	test.Helper()
	if got := fixture.flowRunVersion(test, id); got != want {
		test.Fatalf("run %q version = %d, want %d", id, got, want)
	}
}

func flowGateCommit() (*postgresBoundary, chan struct{}) {
	boundary := newPostgresBoundary("UPDATE public.flow_runs")
	armed := make(chan struct{})
	boundary.afterCommit, boundary.armed = true, armed
	return boundary, armed
}
