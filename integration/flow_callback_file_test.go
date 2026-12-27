package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	zone "github.com/fernandocamargo/contracts-experiment/service-contracts/features/optimize-zone-rates"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/blobfiles"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	optimizer "github.com/fernandocamargo/contracts-experiment/service-contracts/services/optimizer/client"
	"github.com/jackc/pgx/v5/pgxpool"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"
	"golang.org/x/oauth2"
)

const (
	zoneFlow = "optimize-zone-rates"
	zoneBody = "{\n  \"hourlyCents\": 350\n}\n"
	zonePath = "/cities/lisbon/zone-rate-runs/"
)

func callbackResults(test *testing.T) (*blobfiles.Files, *blob.Bucket) {
	test.Helper()
	bucket := memblob.OpenBucket(nil)
	files := blobfiles.New(map[string]*blob.Bucket{"results": bucket}, map[string]string{"results": "tenant"})
	test.Cleanup(func() {
		if err := files.Close(); err != nil {
			test.Error(err)
		}
	})
	return files, bucket
}

func zoneDependencies(pool *pgxpool.Pool, work bool) platform.Dependencies {
	deps := sampleSizeDependencies(pool, work)
	deps.Intervals = map[string]time.Duration{zoneFlow + ".sweep": time.Hour}
	partners := sampleSizeCallbackPartners()
	other := partners[callbackPartner]
	other.ID = "parking-operator"
	partners[other.ID] = other
	deps.Partners = partners
	return deps
}

func submitZone(test *testing.T, service factory.Service) string {
	test.Helper()
	response := check.Request(test.Context(), service, http.MethodPost, "/cities/lisbon/zones/central/optimize-rates", "officer", "{}",
		[2]string{"Idempotency-Key", "central-zone-rates"})
	accepted := check.Decode[platform.Status](test, response)
	if response.Code != http.StatusAccepted || accepted.ID == "" || accepted.State != "pending" || response.Header().Get("Location") != zonePath+accepted.ID {
		test.Fatalf("submit = %d %s, Location %q, want 202 and a pending zone-rate run", response.Code, response.Body, response.Header().Get("Location"))
	}
	return accepted.ID
}

func zoneRun(test *testing.T, deps platform.Dependencies, id string) platform.FlowRun {
	test.Helper()
	var run platform.FlowRun
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var err error
		run, err = deps.Flows.Lookup(test.Context(), tx, zoneFlow, id)
		return err
	})
	return run
}

func sendZoneFile(test *testing.T, service factory.Service, path, body, mediaType, partner string, want int) *httptest.ResponseRecorder {
	test.Helper()
	request := signedFlowCallback(test, path+"/complete", body, partner, callbackSecret)
	request.Header.Set("Content-Type", mediaType)
	return expectPartnerReply(test, service, request, want)
}

func expectZoneObjects(test *testing.T, bucket *blob.Bucket, want string) {
	test.Helper()
	objects := bucket.List(nil)
	if want != "" {
		object, err := objects.Next(test.Context())
		if err != nil || object.Key != want {
			test.Fatalf("first zone-rate object = %v, %v, want %q", object, err, want)
		}
	}
	if object, err := objects.Next(test.Context()); !errors.Is(err, io.EOF) {
		test.Fatalf("extra zone-rate object = %v, %v", object, err)
	}
}

func TestFlowCallbackFileRequiresFiles(test *testing.T) {
	deps := zoneDependencies(storetest.New(test), false)
	service, err := zone.NewService(deps)
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "Dependencies.Files") {
		test.Fatalf("callback file flow started with error %v, want missing Dependencies.Files", err)
	}
}

func TestFlowCallbackFileLimits(test *testing.T) {
	deps := zoneDependencies(storetest.New(test), false)
	reads := &callbackFlowReads{Flows: deps.Flows}
	deps.Flows = reads
	files, bucket := callbackResults(test)
	deps.Files = files
	service := check.Start(test, deps, zone.NewService)
	id := submitZone(test, service)
	for _, fixture := range []struct {
		name, body, mediaType string
		status                int
		message               string
	}{
		{"oversized", strings.Repeat("x", 256<<10+1), "application/json", http.StatusRequestEntityTooLarge, "exceeds its size limit"},
		{"unlisted type", zoneBody, "text/plain", http.StatusUnsupportedMediaType, "media type is not accepted"},
		{"missing type", zoneBody, "", http.StatusUnsupportedMediaType, "media type is required"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			before := reads.lookups.Load()
			reply := sendZoneFile(test, service, zonePath+id, fixture.body, fixture.mediaType, callbackPartner, fixture.status)
			if !strings.Contains(reply.Body.String(), fixture.message) {
				test.Errorf("reply = %s, want %q", reply.Body, fixture.message)
			}
			if fixture.status == http.StatusRequestEntityTooLarge && reads.lookups.Load() != before {
				test.Fatalf("oversized callback looked up %d runs, want zero", reads.lookups.Load()-before)
			}
			expectZoneObjects(test, bucket, "")
		})
	}
}

func TestFlowCallbackFileChecksRunBeforeSave(test *testing.T) {
	deps := zoneDependencies(storetest.New(test), false)
	files, bucket := callbackResults(test)
	deps.Files = files
	service := check.Start(test, deps, zone.NewService)
	id := submitZone(test, service)
	original := zoneRun(test, deps, id)
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		run := original
		run.ID, run.Feature = "other-feature-zone-run", "review-zone-rates"
		if err := deps.Flows.Insert(test.Context(), tx, run); err != nil {
			return err
		}
		run.ID, run.Feature, run.Region, run.RequestKey = "other-region-zone-run", zoneFlow, "eu-west", "west-zone"
		return deps.Flows.Insert(test.Context(), tx, run)
	})
	for _, fixture := range []struct {
		name, path, partner, state string
		version, status            int
		mediaType                  string
	}{
		{"unknown run", zonePath + "missing", callbackPartner, "pending", 1, http.StatusNotFound, ""},
		{"wrong city", strings.Replace(zonePath, "lisbon", "porto", 1) + id, callbackPartner, "pending", 1, http.StatusNotFound, ""},
		{"wrong partner", zonePath + id, "parking-operator", "pending", 1, http.StatusNotFound, ""},
		{"wrong feature", zonePath + "other-feature-zone-run", callbackPartner, "pending", 1, http.StatusNotFound, ""},
		{"wrong region", zonePath + "other-region-zone-run", callbackPartner, "pending", 1, http.StatusNotFound, ""},
		{"newer version", zonePath + id, callbackPartner, "pending", 2, http.StatusServiceUnavailable, ""},
		{"type of a newer version", zonePath + id, callbackPartner, "pending", 2, http.StatusServiceUnavailable, "text/csv"},
		{"timed out", zonePath + id, callbackPartner, "timed_out", 1, http.StatusConflict, ""},
		{"failed", zonePath + id, callbackPartner, "failed", 1, http.StatusConflict, ""},
		{"expired", zonePath + id, callbackPartner, "pending", 1, http.StatusConflict, ""},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			if fixture.state != original.State || fixture.version != original.StateVersion || fixture.name == "expired" {
				check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
					run := original
					run.State, run.StateVersion = fixture.state, fixture.version
					if run.State == "timed_out" || run.State == "failed" {
						run.FinishedAt = deps.Clock.Now()
					}
					if fixture.name == "expired" {
						run.ExpiresAt = deps.Clock.Now()
					}
					return deps.Flows.Save(test.Context(), tx, run)
				})
			}
			before := zoneRun(test, deps, id)
			mediaType := fixture.mediaType
			if mediaType == "" {
				mediaType = "application/json"
			}
			sendZoneFile(test, service, fixture.path, zoneBody, mediaType, fixture.partner, fixture.status)
			expectZoneObjects(test, bucket, "")
			after := zoneRun(test, deps, id)
			if fixture.name == "expired" {
				if after.State != "timed_out" || !after.FinishedAt.Equal(before.ExpiresAt) || after.Result != nil || after.CompletionHash != nil {
					test.Fatalf("expired file callback stored run %+v, want timed_out at %s without result or hash", after, before.ExpiresAt)
				}
			} else if !reflect.DeepEqual(after, before) {
				test.Fatalf("refused file callback changed run to %+v, want %+v", after, before)
			}
		})
	}
}

func TestFlowCallbackFileReusesOnlyMatchingObject(test *testing.T) {
	for _, fixture := range []struct {
		name, stored, state string
		status              int
	}{
		{"matching", zoneBody, "completed", http.StatusOK},
		{"different checksum", strings.Replace(zoneBody, "350", "450", 1), "pending", http.StatusConflict},
		{"different size", zoneBody + "\n", "pending", http.StatusConflict},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			deps := zoneDependencies(storetest.New(test), false)
			files, bucket := callbackResults(test)
			deps.Files = files
			service := check.Start(test, deps, zone.NewService)
			id := submitZone(test, service)
			hash := sha256.Sum256([]byte(zoneBody))
			checksum := hex.EncodeToString(hash[:])
			name := id + "-" + checksum
			key := "lisbon/" + name
			ctx := platform.WithFileTenant(test.Context(), "lisbon")
			if fixture.name == "different size" {
				if err := bucket.WriteAll(ctx, key, []byte(fixture.stored), &blob.WriterOptions{ContentType: "application/json", Metadata: map[string]string{"sha256": checksum}}); err != nil {
					test.Fatal(err)
				}
			} else if _, err := files.Save(ctx, "results", name, strings.NewReader(fixture.stored), platform.FileInfo{ContentType: "application/json"}, platform.SaveOptions{}); err != nil {
				test.Fatal(err)
			}
			sendZoneFile(test, service, zonePath+id, zoneBody, "application/json", callbackPartner, fixture.status)
			if run := zoneRun(test, deps, id); run.State != fixture.state {
				test.Fatalf("run with pre-existing object = %q, want %q", run.State, fixture.state)
			}
			expectZoneObjects(test, bucket, key)
			if stored, err := bucket.ReadAll(test.Context(), key); err != nil || string(stored) != fixture.stored {
				test.Fatalf("pre-existing object now contains %q, %v, want %q", stored, err, fixture.stored)
			}
		})
	}
}

type retryZoneCompletion struct {
	platform.Flows
	refused atomic.Bool
}

func (flows *retryZoneCompletion) Save(ctx context.Context, tx platform.Tx, run platform.FlowRun) error {
	if run.State == "completed" && !flows.refused.Swap(true) {
		return platform.ErrUnavailable
	}
	return flows.Flows.Save(ctx, tx, run)
}

func TestOptimizeZoneRatesCallbackFile(test *testing.T) {
	pool := storetest.New(test)
	deps := zoneDependencies(pool, true)
	deps.Flows = &retryZoneCompletion{Flows: deps.Flows}
	files, bucket := callbackResults(test)
	deps.Files = files
	requests := make(chan optimizer.OptimizeZoneRatesRequest, 3)
	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /zone-rates", func(writer http.ResponseWriter, request *http.Request) {
		var input optimizer.OptimizeZoneRatesRequest
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
			test.Errorf("optimizer request = %+v, decode error = %v", input, err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		requests <- input
		if calls.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusAccepted)
	})
	server := httptest.NewServer(mux)
	test.Cleanup(server.Close)
	deps.Services = map[string]string{"optimizer": server.URL}
	deps.Credentials = platform.FixedCredentials(&oauth2.Token{AccessToken: "parking-token"})
	service := check.Start(test, deps, zone.NewService)
	id := submitZone(test, service)
	waitDispatchJob(test, pool, zoneRun(test, deps, id).Job, "completed", 2)
	wantRequest := optimizer.OptimizeZoneRatesRequest{Key: id + "/dispatch", RunId: id, City: "lisbon", ZoneId: "central"}
	if len(requests) != 2 {
		test.Fatalf("optimizer received %d requests, want one for each of two job attempts", len(requests))
	}
	for range 2 {
		if request := <-requests; request != wantRequest {
			test.Errorf("optimizer received %+v, want %+v", request, wantRequest)
		}
	}
	admin := storetest.Admin(test, pool)
	assertDeliveries := func(want int) {
		test.Helper()
		var count int
		err := admin.QueryRow(test.Context(), `SELECT count(*) FROM public.outbox_deliveries d
			JOIN public.outbox_messages m ON (d.tenant, d.message_id) = (m.tenant, m.id)
			WHERE d.tenant = 'lisbon' AND d.sink = 'tariff-changes' AND m.topic = 'zone-rates.optimized'`).Scan(&count)
		if err != nil || count != want {
			test.Fatalf("Lisbon tariff notifications = %d, %v, want %d", count, err, want)
		}
	}
	call := func(body string, status int) *httptest.ResponseRecorder {
		test.Helper()
		return sendZoneFile(test, service, zonePath+id, body, "application/json", callbackPartner, status)
	}
	hash := sha256.Sum256([]byte(zoneBody))
	checksum := hex.EncodeToString(hash[:])
	name := id + "-" + checksum
	key := "lisbon/" + name
	call(zoneBody, http.StatusServiceUnavailable)
	expectZoneObjects(test, bucket, key)
	if run := zoneRun(test, deps, id); run.State != "running" || run.Result != nil || run.CompletionHash != nil {
		test.Fatalf("run after rollback = %+v, want running without a result or completion hash", run)
	}
	assertDeliveries(0)
	completed := call(zoneBody, http.StatusOK)
	wantResult := zone.Result{File: factory.StoredFile{Bucket: "results", Name: name, ContentType: "application/json",
		Size: int64(len(zoneBody)), Checksum: checksum}}
	answer := check.Decode[platform.Status](test, completed)
	var result zone.Result
	run := zoneRun(test, deps, id)
	if err := json.Unmarshal(answer.Result, &result); err != nil || result != wantResult || answer.State != "completed" ||
		run.State != "completed" || !bytes.Equal(run.CompletionHash, hash[:]) {
		test.Fatalf("completion = %s, saved state %q and hash %x, error %v, want completed with %+v and hash %x", completed.Body, run.State, run.CompletionHash, err, wantResult, hash)
	}
	var storedResult zone.Result
	if err := json.Unmarshal(run.Result, &storedResult); err != nil || storedResult != wantResult {
		test.Fatalf("saved result = %s, error %v, want %+v", run.Result, err, wantResult)
	}
	if strings.Contains(result.File.Name, "/") || bytes.Contains(answer.Result, []byte("hourlyCents")) {
		test.Fatalf("callback result %s should contain only the reference with an unprefixed object name", answer.Result)
	}
	if repeated := call(zoneBody, http.StatusOK); repeated.Body.String() != completed.Body.String() {
		test.Fatalf("callback repeat = %s, want %s", repeated.Body, completed.Body)
	}
	call(`{"hourlyCents":450}`, http.StatusConflict)
	expectZoneObjects(test, bucket, key)
	if stored, err := bucket.ReadAll(test.Context(), key); err != nil || string(stored) != zoneBody {
		test.Fatalf("zone-rate object = %q, %v, want original body %q", stored, err, zoneBody)
	}
	assertDeliveries(1)
	if err := bucket.Delete(test.Context(), key); err != nil {
		test.Fatal(err)
	}
	call(zoneBody, http.StatusOK)
	expectZoneObjects(test, bucket, "")
}
