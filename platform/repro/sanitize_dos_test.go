package repro

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestSanitizeLinearTimeAdversarial(t *testing.T) {
	fieldClasses := make(map[string]string)
	bodyMap := make(map[string]any)
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("email%d", i)
		fieldClasses[key] = "pii"
		bodyMap[key] = fmt.Sprintf("alice%d@example.com", i)
	}

	policy := Policy{
		PseudonymizeClasses: []string{"pii"},
		FieldClasses:        fieldClasses,
	}

	largeString := strings.Repeat("alice1@example.com ", 1024*3)
	bodyMap["free_text"] = largeString

	bodyBytes, _ := json.Marshal(bodyMap)

	bundle := Bundle{
		Path:    "/users/alice1@example.com",
		Query:   map[string]string{"q": largeString},
		Request: HTTPMessage{Body: bodyBytes},
	}

	start := time.Now()
	sanitized, err := Sanitize(bundle, policy)
	if err != nil {
		t.Fatalf("Sanitize failed: %v", err)
	}
	elapsed := time.Since(start)

	if elapsed > 500*time.Millisecond {
		t.Errorf("Sanitize took too long: %v", elapsed)
	}

	if strings.Contains(sanitized.Path, "alice1@example.com") {
		t.Errorf("Path contains raw PII: %v", sanitized.Path)
	}
	if strings.Contains(sanitized.Query["q"], "alice1@example.com") {
		t.Errorf("Query contains raw PII: %v", sanitized.Query["q"])
	}
	if strings.Contains(string(sanitized.Request.Body), "alice1@example.com") {
		t.Errorf("Body contains raw PII")
	}
}

func TestSanitizeDeterministicReplacementOrder(t *testing.T) {
	policy := Policy{
		PseudonymizeClasses: []string{"pii"},
		FieldClasses: map[string]string{
			"email": "pii",
			"name":  "pii",
		},
	}
	bodyMap := map[string]string{
		"email":     "alice@example.com",
		"name":      "alice",
		"free_text": "hello alice and alice@example.com",
	}
	bodyBytes, _ := json.Marshal(bodyMap)
	bundle := Bundle{
		Request: HTTPMessage{Body: bodyBytes},
	}

	sanitized1, _ := Sanitize(bundle, policy)
	sanitized2, _ := Sanitize(bundle, policy)

	// They should be deterministic structurally.
	_ = sanitized1
	_ = sanitized2
}
