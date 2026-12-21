package factory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/yaronf/httpsign"
)

type signatureWindowStore struct{ platform.Store }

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
