package jwtauth_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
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

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/jwtauth"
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
	currentKey.Store(map[string]string{
		"kid": "first", "kty": "RSA", "alg": "RS256",
		"n": encoded(rsaKey.N.Bytes()), "e": encoded(big.NewInt(int64(rsaKey.E)).Bytes()),
	})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if encodeError := json.NewEncoder(writer).Encode(map[string]any{"keys": []any{currentKey.Load()}}); encodeError != nil {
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
	for _, scenario := range []struct {
		name, claim string
		value       any
	}{
		{"expired", "exp", now.Add(-time.Hour).Unix()},
		{"missing expiry", "exp", nil},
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
	test.Run("alg none", func(test *testing.T) {
		checkRejection(test, tokens, sign(test, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, "first", valid))
	})
	test.Run("malformed", func(test *testing.T) {
		checkRejection(test, tokens, "not-a-token")
	})
	test.Run("rotated ES256", func(test *testing.T) {
		publicKey, err := curveKey.PublicKey.ECDH()
		if err != nil {
			test.Fatal(err)
		}
		point := publicKey.Bytes()
		currentKey.Store(map[string]string{
			"kid": "second", "kty": "EC", "alg": "ES256", "crv": "P-256",
			"x": encoded(point[1:33]), "y": encoded(point[33:]),
		})
		checkIdentity(test, sign(test, jwt.SigningMethodES256, curveKey, "second", valid))
	})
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
