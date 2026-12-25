package factory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/yaronf/httpsign"
)

type signatureWindowStore struct{ platform.Store }

func (signatureWindowStore) Pending(context.Context) ([]string, error) { return nil, nil }

func (signatureWindowStore) ClaimPartnerSignature(context.Context, string, []byte, time.Time) (bool, error) {
	return true, nil
}

func TestPartnerSignatureWindow(test *testing.T) {
	const secret = "garage-primary-key-for-tests-0001"
	sign := func(test *testing.T) *http.Request {
		test.Helper()
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/garages/central?offer=off-peak", nil)
		digest, err := httpsign.GenerateContentDigestHeader(&request.Body, []string{"sha-256"})
		if err != nil {
			test.Fatal(err)
		}
		request.Header.Set("Content-Digest", digest)
		config := httpsign.NewSignConfig().SetKeyID("garage")
		fields := httpsign.Headers("@method", "@path", "@query", "content-digest")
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
	verify := func(test *testing.T, request *http.Request, want int) {
		test.Helper()
		runtime := New(platform.Dependencies{
			Partners: fake.Partners{"garage": {ID: "garage", Active: true, Secrets: []string{secret}}},
			Store:    signatureWindowStore{},
		})
		_, err := runtime.identifyPartner(httptest.NewRecorder(), request.WithContext(test.Context()), 5*time.Minute, 0)
		if status, _ := Answer(err); status != want {
			test.Fatalf("verification status = %d (%v), want %d", status, err, want)
		}
	}

	for _, fixture := range []struct {
		name   string
		age    time.Duration
		status int
	}{
		{"past inside window", 4*time.Minute + 30*time.Second, http.StatusOK},
		{"past outside window", 5*time.Minute + 30*time.Second, http.StatusUnauthorized},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			synctest.Test(test, func(test *testing.T) {
				request := sign(test)
				time.Sleep(fixture.age)
				verify(test, request, fixture.status)
			})
		})
	}

	test.Run("future outside window", func(test *testing.T) {
		var request *http.Request
		synctest.Test(test, func(test *testing.T) {
			time.Sleep(5*time.Minute + 30*time.Second)
			request = sign(test)
		})
		synctest.Test(test, func(test *testing.T) {
			verify(test, request, http.StatusUnauthorized)
		})
	})
}

type partnerTestJobs struct {
	platform.Jobs
	started bool
}

func (jobs *partnerTestJobs) Start(context.Context) error {
	jobs.started = true
	return nil
}

func (*partnerTestJobs) Stop(context.Context) error { return nil }

type partnerCleanupJobs struct {
	*partnerTestJobs
}

func (partnerCleanupJobs) RegisterPartnerSignatureCleanup() error { return nil }

func buildPartnerAuthService(test *testing.T, deps platform.Dependencies, regionSwitch bool, startupRan *bool) Service {
	test.Helper()
	deps.Clock = fake.NewClock()
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		if err := RegisterSchedule(runtime, service, ScheduleTask{
			Name: "partner-startup", Trigger: "startup", Task: "ensure", Scope: "region", Deadline: time.Second,
			Ensure: func(context.Context, Services, Tick) error {
				*startupRan = true
				return nil
			},
		}); err != nil {
			return err
		}
		return Ask(runtime, service, AskEndpoint[struct{}, struct{}]{
			Name:           "partner-check",
			Route:          "GET /partner/check",
			RegionSwitch:   regionSwitch,
			PartnerMaxSkew: 5 * time.Minute,
			Roles:          []string{"partner"},
			Tenant:         TenantSource{From: "partner"},
			Permission:     "read",
			Validate:       func(struct{}) error { return nil },
			Authorize:      func(platform.Identity, struct{}) error { return nil },
			Ask:            func(context.Context, Services, struct{}) (struct{}, error) { return struct{}{}, nil },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	return service
}

func TestPartnerAuthStartupRequiresProvider(test *testing.T) {
	var startupRan bool
	jobs := &partnerTestJobs{}
	service := buildPartnerAuthService(test, platform.Dependencies{
		Store: signatureWindowStore{},
		Jobs:  partnerCleanupJobs{jobs},
	}, false, &startupRan)
	err := service.Start(test.Context())
	if err == nil || !strings.Contains(err.Error(), "partner authentication requires a partner provider") {
		test.Fatalf("Start error = %v, want partner provider error", err)
	}
	if startupRan || jobs.started {
		test.Fatalf("side effects ran before failing check: startup=%t, jobs=%t", startupRan, jobs.started)
	}
}

func TestPartnerAuthStartupRequiresReplayStore(test *testing.T) {
	var startupRan bool
	jobs := &partnerTestJobs{}
	service := buildPartnerAuthService(test, platform.Dependencies{
		Partners: fake.Partners{"garage": {ID: "garage", Active: true, Secrets: []string{"secret"}}},
		Jobs:     partnerCleanupJobs{jobs},
	}, false, &startupRan)
	err := service.Start(test.Context())
	if err == nil || !strings.Contains(err.Error(), "partner authentication requires a signature replay store") {
		test.Fatalf("Start error = %v, want signature replay store error", err)
	}
	if startupRan || jobs.started {
		test.Fatalf("side effects ran before failing check: startup=%t, jobs=%t", startupRan, jobs.started)
	}
}

func TestPartnerAuthStartupRequiresCleanupAdapter(test *testing.T) {
	var startupRan bool
	jobs := &partnerTestJobs{}
	service := buildPartnerAuthService(test, platform.Dependencies{
		Partners: fake.Partners{"garage": {ID: "garage", Active: true, Secrets: []string{"secret"}}},
		Store:    signatureWindowStore{},
		Jobs:     jobs,
	}, false, &startupRan)
	err := service.Start(test.Context())
	if err == nil || !strings.Contains(err.Error(), "partner authentication requires a signature cleanup job adapter") {
		test.Fatalf("Start error = %v, want signature cleanup job adapter error", err)
	}
	if startupRan || jobs.started {
		test.Fatalf("side effects ran before failing check: startup=%t, jobs=%t", startupRan, jobs.started)
	}
}

func TestPartnerAuthDisabledRouteNeedsNoProvider(test *testing.T) {
	var startupRan bool
	service := buildPartnerAuthService(test, platform.Dependencies{}, true, &startupRan)
	if err := service.Start(test.Context()); err != nil {
		test.Fatalf("Start with disabled HMAC route failed: %v", err)
	}
	if err := service.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
	if !startupRan {
		test.Fatal("expected startup task to run when only the HMAC route is disabled")
	}
}
