// devjwks is an ephemeral signing service for local development only.
package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"log"
	"math/big"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("SC_ENVIRONMENT")), "prod") {
		log.Fatal("devjwks cannot run in production")
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		log.Fatal(err)
	}
	encode := base64.RawURLEncoding.EncodeToString
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]string{
			"kty": "RSA", "use": "sig", "alg": "RS256", "kid": "dev-1",
			"n": encode(key.N.Bytes()), "e": encode(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, _ *http.Request) {
		header := encode([]byte(`{"alg":"RS256","typ":"JWT","kid":"dev-1"}`))
		claims, err := json.Marshal(map[string]any{
			"iss": "http://devjwks:8081", "aud": "parking-api", "sub": "dev-admin",
			"tenant": "local", "roles": []string{"regional-admin", "pricing-officer", "partner", "registry-importer"}, "iat": time.Now().Unix(),
			"exp": time.Now().Add(time.Hour).Unix(),
		})
		if err != nil {
			http.Error(w, "could not create token", http.StatusInternalServerError)
			return
		}
		unsigned := header + "." + encode(claims)
		digest := sha256.Sum256([]byte(unsigned))
		signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
		if err != nil {
			http.Error(w, "could not sign token", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(unsigned + "." + encode(signature) + "\n"))
	})
	server := &http.Server{Addr: ":8081", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
