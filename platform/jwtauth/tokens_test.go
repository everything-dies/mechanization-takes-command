package jwtauth_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/jwtauth"
	"github.com/golang-jwt/jwt/v5"
)

// TestVerifyJWT exercises token verification and rotation against a local JWKS endpoint.
func TestVerifyJWT(test *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		test.Fatal(err)
	}
	curveKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		test.Fatal(err)
	}
	encoded := base64.RawURLEncoding.EncodeToString
	var currentKey atomic.Value
	signingKey := map[string]string{
		"kid": "first", "kty": "RSA", "alg": "RS256", "use": "sig",
		"n": encoded(rsaKey.N.Bytes()), "e": encoded(big.NewInt(int64(rsaKey.E)).Bytes()),
	}
	currentKey.Store(signingKey)
	encryptionKey, unspecifiedKey := maps.Clone(signingKey), maps.Clone(signingKey)
	encryptionKey["kid"], encryptionKey["use"] = "encryption", "enc"
	unspecifiedKey["kid"] = "unspecified"
	delete(unspecifiedKey, "use")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if encodeError := json.NewEncoder(writer).Encode(map[string]any{"keys": []any{currentKey.Load(), encryptionKey, unspecifiedKey}}); encodeError != nil {
			test.Error(encodeError)
		}
	}))
	defer server.Close()

	const issuer, audience = "https://issuer.example", "contracts"
	tokens, err := jwtauth.New(test.Context(), server.URL, issuer, audience)
	if err != nil {
		test.Fatal(err)
	}
	now := time.Now()
	grants := map[string][]string{"lisbon": {"write"}, "porto": {"read"}}
	valid := jwt.MapClaims{
		"iss": issuer, "aud": []string{audience}, "exp": now.Add(time.Hour).Unix(),
		"sub": "ana", "tenant": "lisbon", "roles": []string{"staff"}, "tenant_grants": grants,
	}

	checkIdentity := func(test *testing.T, token string) {
		test.Helper()
		identity, err := tokens.Verify(test.Context(), token)
		want := platform.Identity{UserID: "ana", Tenant: "lisbon", Roles: []string{"staff"}, Grants: grants}
		if err != nil || !reflect.DeepEqual(identity, want) {
			test.Fatalf("Verify returned %+v, %v", identity, err)
		}
		if !identity.Can("lisbon", "read") || identity.Can("porto", "write") {
			test.Fatalf("city permissions do not match %+v", identity.Grants)
		}
	}
	test.Run("valid RS256", func(test *testing.T) {
		checkIdentity(test, sign(test, jwt.SigningMethodRS256, rsaKey, "first", valid))
	})
	test.Run("authentication claims", func(test *testing.T) {
		changed := maps.Clone(valid)
		changed["sid"], changed["amr"], changed["auth_time"] = " session ", []string{"pwd", "otp"}, now.Unix()
		identity, err := tokens.Verify(test.Context(), sign(test, jwt.SigningMethodRS256, rsaKey, "first", changed))
		if err != nil || identity.SessionID != "session" || !reflect.DeepEqual(identity.AuthMethods, []string{"pwd", "otp"}) || !identity.AuthTime.Equal(time.Unix(now.Unix(), 0).UTC()) || identity.AuthTime.Location() != time.UTC {
			test.Fatalf("Verify returned %+v, %v", identity, err)
		}
	})
	test.Run("agent binding", func(test *testing.T) {
		for _, scenario := range []struct {
			name, agent, use string
			allowed          bool
		}{
			{"agent", " bot-1 ", "agent", true},
			{"forged", "bot-1", "", false},
			{"missing agent", " ", "agent", false},
		} {
			test.Run(scenario.name, func(test *testing.T) {
				changed := maps.Clone(valid)
				changed["agent_id"], changed["token_use"] = scenario.agent, scenario.use
				token := sign(test, jwt.SigningMethodRS256, rsaKey, "first", changed)
				if !scenario.allowed {
					checkRejection(test, tokens, token)
					return
				}
				identity, verifyErr := tokens.Verify(test.Context(), token)
				if verifyErr != nil || identity.AgentID != "bot-1" {
					test.Fatalf("Verify returned %+v, %v", identity, verifyErr)
				}
			})
		}
	})
	test.Run("agent issuer allowlist", func(test *testing.T) {
		changed := maps.Clone(valid)
		changed["agent_id"], changed["token_use"] = "bot", "agent"
		token := sign(test, jwt.SigningMethodRS256, rsaKey, "first", changed)
		tokens.SetAgentIssuers([]string{"other"})
		checkRejection(test, tokens, token)
		checkIdentity(test, sign(test, jwt.SigningMethodRS256, rsaKey, "first", valid))
		tokens.SetAgentIssuers([]string{issuer})
		if _, err := tokens.Verify(test.Context(), token); err != nil {
			test.Fatal(err)
		}
		tokens.SetAgentIssuers(nil)
	})
	for _, scenario := range []struct {
		name, claim string
		value       any
	}{
		{"expired", "exp", now.Add(-time.Hour).Unix()},
		{"missing expiry", "exp", nil},
		{"missing subject", "sub", nil},
		{"empty subject", "sub", ""},
		{"blank subject", "sub", " "},
		{"wrong issuer", "iss", "https://another.example"},
		{"wrong audience", "aud", "another-service"},
		{"not valid yet", "nbf", now.Add(time.Hour).Unix()},
		{"reserved tenant", "tenant", platform.EveryTenant},
		{"reserved grant tenant", "tenant_grants", map[string][]string{platform.EveryTenant: {"read"}}},
		{"wildcard grant", "tenant_grants", map[string][]string{"lisbon": {"*"}}},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			changed := maps.Clone(valid)
			if scenario.value == nil {
				delete(changed, scenario.claim)
			} else {
				changed[scenario.claim] = scenario.value
			}
			checkRejection(test, tokens, sign(test, jwt.SigningMethodRS256, rsaKey, "first", changed))
		})
	}
	test.Run("HS256 with public key", func(test *testing.T) {
		publicKey := x509.MarshalPKCS1PublicKey(&rsaKey.PublicKey)
		token := sign(test, jwt.SigningMethodHS256, publicKey, "first", valid)
		service, err := factory.Build(platform.Dependencies{Tokens: tokens, Logger: &fake.Logger{}},
			func(runtime *factory.Runtime, service *factory.Service) error {
				return factory.Ask(runtime, service, factory.AskEndpoint[struct{}, struct{}]{
					Name: "read-tariff", Route: "GET /tariff", Permission: "read",
					Validate:  func(struct{}) error { return nil },
					Authorize: func(platform.Identity, struct{}) error { return nil },
					Ask: func(context.Context, struct{}) (struct{}, error) {
						test.Error("rejected token reached the feature")
						return struct{}{}, nil
					},
				})
			})
		if err != nil {
			test.Fatal(err)
		}
		if err := service.Start(test.Context()); err != nil {
			test.Fatal(err)
		}
		defer func() {
			if err := service.Stop(test.Context()); err != nil {
				test.Error(err)
			}
		}()
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/tariff", nil)
		request.Header.Set("Authorization", "Bearer "+token)
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		if response.Code != http.StatusUnauthorized {
			test.Errorf("HS256 returned %d, want 401", response.Code)
		}
	})
	test.Run("alg none", func(test *testing.T) {
		checkRejection(test, tokens, sign(test, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, "first", valid))
	})
	test.Run("malformed", func(test *testing.T) {
		checkRejection(test, tokens, "not-a-token")
	})
	for _, keyID := range []string{"encryption", "unspecified"} {
		test.Run(keyID, func(test *testing.T) {
			checkRejection(test, tokens, sign(test, jwt.SigningMethodRS256, rsaKey, keyID, valid))
		})
	}
	test.Run("rotated ES256", func(test *testing.T) {
		publicKey, err := curveKey.PublicKey.ECDH()
		if err != nil {
			test.Fatal(err)
		}
		point := publicKey.Bytes()
		currentKey.Store(map[string]string{
			"kid": "second", "kty": "EC", "alg": "ES256", "crv": "P-256", "use": "sig",
			"x": encoded(point[1:33]), "y": encoded(point[33:]),
		})
		checkIdentity(test, sign(test, jwt.SigningMethodES256, curveKey, "second", valid))
	})
}

// TestUnavailableJWKS gives a JWKS outage and request cancellation the same error.
func TestUnavailableJWKS(test *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		test.Fatal(err)
	}
	var unavailable atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if unavailable.Load() {
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		if _, writeError := writer.Write([]byte(`{"keys":[]}`)); writeError != nil {
			test.Error(writeError)
		}
	}))
	defer server.Close()
	tokens, err := jwtauth.New(test.Context(), server.URL, "issuer", "parking")
	if err != nil {
		test.Fatal(err)
	}
	token := sign(test, jwt.SigningMethodES256, key, "new", jwt.MapClaims{
		"iss": "issuer", "aud": "parking", "sub": "ana", "exp": time.Now().Add(time.Hour).Unix(),
	})
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	if _, verifyError := tokens.Verify(ctx, token); !errors.Is(verifyError, platform.ErrUnavailable) {
		test.Errorf("cancelled verification returned %v", verifyError)
	}
	unavailable.Store(true)
	request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	runtime := factory.New(platform.Dependencies{Tokens: tokens})
	_, err = runtime.Identify(request)
	if status, _ := factory.Answer(err); !errors.Is(err, platform.ErrUnavailable) || status != http.StatusServiceUnavailable {
		test.Errorf("failed refresh returned %v, status %d", err, status)
	}
	if _, initialError := jwtauth.New(test.Context(), server.URL, "issuer", "parking"); !errors.Is(initialError, platform.ErrUnavailable) {
		test.Errorf("failed initial fetch returned %v", initialError)
	}
}

func sign(test *testing.T, method jwt.SigningMethod, key any, keyID string, claims jwt.MapClaims) string {
	test.Helper()
	token := jwt.NewWithClaims(method, claims)
	token.Header["kid"] = keyID
	signed, err := token.SignedString(key)
	if err != nil {
		test.Fatal(err)
	}
	return signed
}

func checkRejection(test *testing.T, tokens *jwtauth.Tokens, token string) {
	test.Helper()
	identity, err := tokens.Verify(test.Context(), token)
	if !errors.Is(err, platform.ErrUnauthenticated) || !reflect.DeepEqual(identity, platform.Identity{}) {
		test.Fatalf("Verify returned %+v, %v", identity, err)
	}
}
