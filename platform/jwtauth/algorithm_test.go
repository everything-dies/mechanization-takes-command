package jwtauth

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang-jwt/jwt/v5"
)

func TestHS256IsRejectedBeforeKeyLookup(test *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if _, err := writer.Write([]byte(`{"keys":[]}`)); err != nil {
			test.Error(err)
		}
	}))
	defer server.Close()

	tokens, err := New(test.Context(), server.URL, "issuer", "parking")
	if err != nil {
		test.Fatal(err)
	}
	// The parser must reject the algorithm before trying to resolve a verification key.
	parts, err := jwt.New(jwt.SigningMethodHS256).SigningString()
	if err != nil {
		test.Fatal(err)
	}
	_, err = tokens.parser.Parse(parts+".AA", func(*jwt.Token) (any, error) {
		test.Error("HS256 reached key lookup")
		return nil, jwt.ErrTokenSignatureInvalid
	})
	if err == nil {
		test.Fatal("the parser accepted HS256")
	}
}
