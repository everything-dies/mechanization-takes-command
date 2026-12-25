package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"

	joinparkingpromotion "github.com/fernandocamargo/contracts-experiment/service-contracts/features/join-parking-promotion"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
	"github.com/yaronf/httpsign"
)

func TestPartnerPromotionRejectsBearer(test *testing.T) {
	service, err := joinparkingpromotion.NewService(platform.Dependencies{
		Clock: fake.NewClock(), Logger: &fake.Logger{},
		Partners: garagePartners(),
		Store:    garageClaims{claimed: map[string]bool{}},
		Jobs:     garageJobs{},
		Tokens: fake.Tokens{"garage": {
			Partner: "garage", UserID: "partner:garage", Tenant: "lisbon", Roles: []string{"partner"},
			Grants: map[string][]string{"lisbon": {"write"}},
		}},
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/partner/cities/lisbon/promotions/central/agreements",
		strings.NewReader(`{"facilityId":"garage","sharePct":25}`))
	request.Header.Set("Authorization", "Bearer garage")
	request.Header.Set("Idempotency-Key", "lisbon-agreement")
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized || !strings.Contains(response.Body.String(), "missing or invalid signature") {
		test.Fatalf("bearer request returned %d %s", response.Code, response.Body)
	}
}

const (
	garagePrimary   = "garage-primary-key-for-tests-0001"
	garageRotated   = "garage-rotated-key-for-tests-0002"
	garageShort     = "0123456789012345678901234567890"
	promotionPath   = "/partner/cities/lisbon/promotions/central/agreements"
	proposalBody    = `{"facilityId":"garage","sharePct":25}`
	changedProposal = `{"facilityId":"garage","sharePct":30}`
)

func garagePartners() fake.Partners {
	grants := map[string][]string{"lisbon": {"write"}}
	return fake.Partners{
		"garage":    {ID: "garage", Tenant: "lisbon", Grants: grants, Secrets: []string{garagePrimary, garageRotated}, Active: true},
		"inactive":  {ID: "inactive", Tenant: "lisbon", Grants: grants, Secrets: []string{garagePrimary}},
		"short-key": {ID: "short-key", Tenant: "lisbon", Grants: grants, Secrets: []string{garageShort}, Active: true},
	}
}

func signedGarageRequest(test *testing.T, path, body, partner, secret, nonce string, signKey bool) *http.Request {
	test.Helper()
	fields := httpsign.Headers("@method", "@path", "@query", "content-digest")
	if signKey {
		fields.AddHeader("idempotency-key")
	}
	config := httpsign.NewSignConfig().SetKeyID(partner).SetNonce(nonce)
	return garageRequestWithSignature(test, path, body, secret, config, fields)
}

func garageRequestWithSignature(test *testing.T, path, body, secret string, config *httpsign.SignConfig, fields httpsign.Fields) *http.Request {
	test.Helper()
	request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Idempotency-Key", "lisbon-agreement")
	setGarageDigest(test, request)
	signer, err := httpsign.NewHMACSHA256Signer([]byte(secret), config, fields)
	if err != nil {
		test.Fatal(err)
	}
	input, signature, err := httpsign.SignRequest("garage-proof", *signer, request)
	if err != nil {
		test.Fatal(err)
	}
	request.Header.Set("Signature-Input", input)
	request.Header.Set("Signature", signature)
	return request
}

func setGarageDigest(test *testing.T, request *http.Request) {
	test.Helper()
	digest, err := httpsign.GenerateContentDigestHeader(&request.Body, []string{"sha-256"})
	if err != nil {
		test.Fatal(err)
	}
	request.Header.Set("Content-Digest", digest)
}

func expectPartnerReply(test *testing.T, service factory.Service, request *http.Request, status int) *httptest.ResponseRecorder {
	test.Helper()
	reply := httptest.NewRecorder()
	service.HTTP.ServeHTTP(reply, request)
	if reply.Code != status || status == http.StatusUnauthorized && !strings.Contains(reply.Body.String(), "missing or invalid signature") {
		test.Fatalf("reply = %d %s, want %d", reply.Code, reply.Body, status)
	}
	return reply
}

type garageClaims struct {
	platform.Store
	claimed map[string]bool
}

func (store garageClaims) ClaimPartnerSignature(_ context.Context, partner string, signature []byte, _ time.Time) (bool, error) {
	key := partner + ":" + string(signature)
	if store.claimed[key] {
		return false, nil
	}
	store.claimed[key] = true
	return true, nil
}

type garageJobs struct{ platform.Jobs }

func (garageJobs) RegisterPartnerSignatureCleanup() error { return nil }
func (garageJobs) Start(context.Context) error            { return nil }
func (garageJobs) Stop(context.Context) error             { return nil }

func TestPartnerVerification(test *testing.T) {
	partners := garagePartners()
	store := garageClaims{claimed: map[string]bool{}}
	var effects int
	type input struct{ SharePct int }
	service := check.Start(test, platform.Dependencies{
		Clock: fake.NewClock(), Logger: &fake.Logger{}, Partners: partners, Store: store, Jobs: garageJobs{},
	}, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			return factory.Ask(runtime, service, factory.AskEndpoint[input, input]{
				Name: "check-garage", Route: "/garages/{garage}", PartnerMaxSkew: 5 * time.Minute,
				Roles: []string{"partner"}, Tenant: factory.TenantSource{From: "partner"}, Permission: "write",
				Validate: func(value input) error {
					if value.SharePct != 25 {
						test.Errorf("decoded share = %d, want 25", value.SharePct)
					}
					return nil
				},
				Authorize: func(caller platform.Identity, _ input) error {
					want := platform.Identity{UserID: "partner:garage", Partner: "garage", APIKey: "garage",
						Tenant: "lisbon", Roles: []string{"partner"}, Grants: partners["garage"].Grants}
					if !reflect.DeepEqual(caller, want) {
						test.Errorf("caller = %+v, want %+v", caller, want)
					}
					return nil
				},
				Ask: func(_ context.Context, _ factory.Services, value input) (input, error) {
					effects++
					return value, nil
				},
			})
		})
	})
	const path = "/garages/central?offer=off-peak"
	for _, secret := range []string{garagePrimary, garageRotated} {
		expectPartnerReply(test, service, signedGarageRequest(test, path, proposalBody, "garage", secret, "", true), http.StatusOK)
	}
	for _, fixture := range []struct {
		name, partner, secret string
		mutate                func(*http.Request)
	}{
		{"body", "garage", garagePrimary, func(request *http.Request) { request.Body = io.NopCloser(strings.NewReader(changedProposal)) }},
		{"path", "garage", garagePrimary, func(request *http.Request) { request.URL.Path = "/garages/east" }},
		{"query", "garage", garagePrimary, func(request *http.Request) { request.URL.RawQuery = "offer=weekend" }},
		{"method", "garage", garagePrimary, func(request *http.Request) { request.Method = http.MethodPut }},
		{"key", "garage", garagePrimary, func(request *http.Request) { request.Header.Set("Idempotency-Key", "different") }},
		{"wrong-secret", "garage", strings.Repeat("x", 32), nil},
		// The signer requires 32 bytes. HMAC pads the last byte of the fixture key with zero.
		{"short-secret", "short-key", garageShort + "\x00", nil},
		{"unknown", "unknown", garagePrimary, nil},
		{"inactive", "inactive", garagePrimary, nil},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			request := signedGarageRequest(test, path, proposalBody, fixture.partner, fixture.secret, fixture.name, true)
			if fixture.mutate != nil {
				fixture.mutate(request)
			}
			expectPartnerReply(test, service, request, http.StatusUnauthorized)
		})
	}
	expectPartnerReply(test, service, signedGarageRequest(test, path, proposalBody, "garage", garagePrimary, "unsigned-key", false), http.StatusUnauthorized)

	required := []string{"@method", "@path", "@query", "content-digest"}
	for _, missing := range required {
		test.Run("missing "+missing, func(test *testing.T) {
			covered := slices.DeleteFunc(slices.Clone(required), func(component string) bool { return component == missing })
			fields := httpsign.Headers(append(covered, "idempotency-key")...)
			config := httpsign.NewSignConfig().SetKeyID("garage").SetNonce(missing)
			request := garageRequestWithSignature(test, path, proposalBody, garagePrimary, config, fields)
			expectPartnerReply(test, service, request, http.StatusUnauthorized)
		})
	}

	var stale *http.Request
	synctest.Test(test, func(test *testing.T) {
		// The bubble's clock signs at the fixed synctest epoch.
		stale = signedGarageRequest(test, path, proposalBody, "garage", garagePrimary, "fixed-created", true)
	})
	expectPartnerReply(test, service, stale.WithContext(test.Context()), http.StatusUnauthorized)

	oversized := signedGarageRequest(test, path, strings.Repeat("x", 1<<20+1), "garage", garagePrimary, "oversized", true)
	expectPartnerReply(test, service, oversized, http.StatusRequestEntityTooLarge)
	if effects != 2 || len(store.claimed) != 2 {
		test.Fatalf("effects = %d and claims = %d, want two of each", effects, len(store.claimed))
	}
}

func TestPartnerPromotionSignedIdempotency(test *testing.T) {
	pool := storetest.New(test)
	deps := check.Dependencies(pool)
	deps.Region = "eu-central"
	deps.Partners = garagePartners()
	deps.Jobs = postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
	service := check.Start(test, deps, joinparkingpromotion.NewService)
	request := func(body, nonce string) *http.Request {
		return signedGarageRequest(test, promotionPath, body, "garage", garagePrimary, nonce, true)
	}

	original := request(proposalBody, "original")
	changed := original.Clone(test.Context())
	changed.Body = io.NopCloser(strings.NewReader(changedProposal))
	expectPartnerReply(test, service, changed, http.StatusUnauthorized)

	// A matching digest reaches signature verification and still must leave the signature unclaimed.
	changed = original.Clone(test.Context())
	changed.Body = io.NopCloser(strings.NewReader(changedProposal))
	setGarageDigest(test, changed)
	expectPartnerReply(test, service, changed, http.StatusUnauthorized)

	first := expectPartnerReply(test, service, original, http.StatusCreated)
	for _, padding := range []string{"", " "} {
		replay := httptest.NewRequestWithContext(test.Context(), http.MethodPost, promotionPath, strings.NewReader(proposalBody))
		replay.Header = original.Header.Clone()
		replay.Header.Set("Signature", padding+replay.Header.Get("Signature"))
		expectPartnerReply(test, service, replay, http.StatusUnauthorized)
	}
	repeated := expectPartnerReply(test, service, request(proposalBody, "new-signature"), http.StatusCreated)
	if repeated.Body.String() != first.Body.String() {
		test.Fatalf("idempotent repeat = %s, want %s", repeated.Body, first.Body)
	}
	expectPartnerReply(test, service, request(changedProposal, "different-proposal"), http.StatusUnprocessableEntity)

	admin := storetest.Admin(test, pool)
	var proposals int
	err := admin.QueryRow(test.Context(), "SELECT count(*) FROM public.documents WHERE tenant = 'lisbon' AND name = 'promotion_agreements'").Scan(&proposals)
	if err != nil || proposals != 1 {
		test.Fatalf("stored proposals = %d, want one: %v", proposals, err)
	}
}
