package repro_test

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform/repro"
)

var canonicalUUIDRegexp = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
var anyUUIDRegexp = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func TestSanitizeNoLeakAndUUIDReferentialIntegrity(t *testing.T) {
	policy := repro.Policy{
		PseudonymizeClasses: []string{"email", "user_id"},
		RedactClasses:       []string{"token", "secret"},
		FieldClasses: map[string]string{
			"email": "email",
			"uuid":  "user_id",
			"token": "token",
		},
		SensitiveHeaders: []string{"X-Custom-Token"},
	}

	bundle := repro.Bundle{
		Path: "/123e4567-e89b-12d3-a456-426614174000/foo@example.com",
		Query: map[string]string{
			"email": "foo@example.com",
			"uuid":  "123e4567-e89b-12d3-a456-426614174000",
			"token": "secret12345",
		},
		Request: repro.HTTPMessage{
			Headers: map[string]string{
				"Authorization":  "Bearer secret12345",
				"X-Custom-Token": "secret12345",
				"Cookie":         "session=secret12345",
				"Safe-Header":    "keep-me",
			},
			Body: []byte(`{"email":"foo@example.com","uuid":"123e4567-e89b-12d3-a456-426614174000","token":"secret12345","nested":{"email":"foo@example.com"}}`),
		},
		Tables: map[string][]map[string]any{
			"users": {
				{
					"email": "foo@example.com",
					"uuid":  "123e4567-e89b-12d3-a456-426614174000",
					"token": "secret12345",
				},
			},
		},
	}

	sanitized1, err := repro.Sanitize(bundle, policy)
	if err != nil {
		t.Fatal(err)
	}
	out1, err := json.Marshal(sanitized1)
	if err != nil {
		t.Fatal(err)
	}

	sanitized2, err := repro.Sanitize(bundle, policy)
	if err != nil {
		t.Fatal(err)
	}
	out2, err := json.Marshal(sanitized2)
	if err != nil {
		t.Fatal(err)
	}

	secrets := []string{"foo@example.com", "123e4567-e89b-12d3-a456-426614174000", "secret12345"}
	for _, secret := range secrets {
		if bytes.Contains(out1, []byte(secret)) {
			t.Errorf("secret %q leaked in sanitized bundle 1", secret)
		}
		if bytes.Contains(out2, []byte(secret)) {
			t.Errorf("secret %q leaked in sanitized bundle 2", secret)
		}
	}

	var parsed1, parsed2 repro.Bundle
	if err := json.Unmarshal(out1, &parsed1); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out2, &parsed2); err != nil {
		t.Fatal(err)
	}

	uuid1 := parsed1.Query["uuid"]
	if !canonicalUUIDRegexp.MatchString(uuid1) {
		t.Errorf("uuid1 not a valid RFC 4122 v4 UUID: %q", uuid1)
	}
	if uuid1 == "123e4567-e89b-12d3-a456-426614174000" {
		t.Errorf("uuid1 was not pseudonymized")
	}

	var body1 map[string]any
	if err := json.Unmarshal(parsed1.Request.Body, &body1); err != nil {
		t.Fatal(err)
	}
	if body1["uuid"] != uuid1 {
		t.Errorf("uuid referential integrity broken in body: want %q, got %v", uuid1, body1["uuid"])
	}
	if parsed1.Tables["users"][0]["uuid"] != uuid1 {
		t.Errorf("uuid referential integrity broken in tables: want %q, got %v", uuid1, parsed1.Tables["users"][0]["uuid"])
	}
	if !strings.Contains(parsed1.Path, uuid1) {
		t.Errorf("uuid referential integrity broken in path: %q does not contain %q", parsed1.Path, uuid1)
	}
	if parsed1.Request.Headers["Safe-Header"] != "keep-me" {
		t.Errorf("safe header dropped: %+v", parsed1.Request.Headers)
	}

	uuid2 := parsed2.Query["uuid"]
	if uuid1 == uuid2 {
		t.Errorf("uuid not ephemeral across Sanitize calls: %q == %q", uuid1, uuid2)
	}
}

func FuzzSanitizeNoRawPIILeak(f *testing.F) {
	f.Add(
		`{"raw":"unstructured"}`,
		"foo@example.com",
		"123e4567-e89b-12d3-a456-426614174000",
		"secret12345",
		"Bearer abcdef12345",
	)
	f.Add(
		`{"malformed json`,
		"user@domain.tld",
		"00000000-0000-4000-8000-000000000000",
		"sensitive_data",
		"Cookie=session_secret_99",
	)

	f.Fuzz(func(t *testing.T, rawBody, email, uuid, token, authHeader string) {
		policy := repro.Policy{
			PseudonymizeClasses: []string{"email", "user_id"},
			RedactClasses:       []string{"token", "secret"},
			FieldClasses: map[string]string{
				"email": "email",
				"uuid":  "user_id",
				"token": "token",
			},
			SensitiveHeaders: []string{"X-Custom-Token"},
		}

		// 1. Arbitrary raw body must never panic.
		_, _ = repro.Sanitize(repro.Bundle{
			Request: repro.HTTPMessage{Body: []byte(rawBody)},
		}, policy)

		// 2. Structured classified bundle must never leak secrets and must preserve UUID FK integrity.
		pathUUID := strings.ReplaceAll(uuid, "/", "_")
		pathEmail := strings.ReplaceAll(email, "/", "_")
		structuredBody, err := json.Marshal(map[string]any{
			"email":  pathEmail,
			"uuid":   pathUUID,
			"token":  token,
			"nested": map[string]any{"email": pathEmail},
		})
		if err != nil {
			t.Fatal(err)
		}

		bundle := repro.Bundle{
			Path: "/items/" + pathUUID + "/" + pathEmail,
			Query: map[string]string{
				"email": pathEmail,
				"uuid":  pathUUID,
				"token": token,
			},
			Request: repro.HTTPMessage{
				Headers: map[string]string{
					"Authorization":       authHeader,
					"cookie":              authHeader,
					"Set-Cookie":          authHeader,
					"x-api-key":           authHeader,
					"Proxy-Authorization": authHeader,
					"x-custom-token":      authHeader,
					"Safe-Header":         "safe_value",
				},
				Body: structuredBody,
			},
			Tables: map[string][]map[string]any{
				"users": {
					{
						"email": pathEmail,
						"uuid":  pathUUID,
						"token": token,
					},
				},
			},
		}

		sanitized, err := repro.Sanitize(bundle, policy)
		if err != nil {
			t.Fatalf("Sanitize failed on valid structured bundle: %v", err)
		}

		out, err := json.Marshal(sanitized)
		if err != nil {
			t.Fatal(err)
		}

		// Verify raw secrets (not colliding with fixed structural JSON keys/redaction markers) never leak.
		const safeScaffold = `{"Method":"","Path":"/items/","Query":{"email":"","token":"","uuid":""},"Request":{"Headers":{"Safe-Header":"safe_value"},"Body":{"email":"","nested":{"email":""},"token":"","uuid":""}},"Response":{"Status":0,"Headers":null,"Body":null},"ServiceCalls":null,"FlowState":null,"Tables":{"users":[{"email":"","token":"","uuid":""}]},"Sanitized":true,"SanitizerVersion":"v1"} <redacted:len=> pseudo_ @example.invalid`
		for _, secret := range []string{pathEmail, pathUUID, token, authHeader} {
			if len(secret) < 8 || strings.Contains(safeScaffold, secret) {
				continue
			}
			encodedSecret, _ := json.Marshal(secret)
			inner := bytes.Trim(encodedSecret, `"`)
			if len(inner) >= 8 && bytes.Contains(out, inner) {
				t.Errorf("secret %q leaked in sanitized output: %s", secret, out)
			}
		}

		sensitiveKeys := []string{"Authorization", "Cookie", "Set-Cookie", "X-Api-Key", "Proxy-Authorization", "X-Custom-Token"}
		for k := range sanitized.Request.Headers {
			for _, sk := range sensitiveKeys {
				if strings.EqualFold(k, sk) {
					t.Errorf("sensitive header %q was not stripped", k)
				}
			}
		}

		if anyUUIDRegexp.MatchString(pathUUID) {
			uuidOut := sanitized.Query["uuid"]
			if !canonicalUUIDRegexp.MatchString(uuidOut) {
				t.Errorf("uuid output is not canonical RFC 4122 v4: %q", uuidOut)
			}
			if strings.EqualFold(uuidOut, pathUUID) {
				t.Errorf("uuid was not pseudonymized: %q", uuidOut)
			}
			var parsedBody map[string]any
			if err := json.Unmarshal(sanitized.Request.Body, &parsedBody); err != nil {
				t.Fatal(err)
			}
			if parsedBody["uuid"] != uuidOut {
				t.Errorf("uuid mismatch in body: %v != %q", parsedBody["uuid"], uuidOut)
			}
			if sanitized.Tables["users"][0]["uuid"] != uuidOut {
				t.Errorf("uuid mismatch in table: %v != %q", sanitized.Tables["users"][0]["uuid"], uuidOut)
			}
			if !strings.Contains(sanitized.Path, uuidOut) {
				t.Errorf("uuid not replaced in path: %q (want %q)", sanitized.Path, uuidOut)
			}
		}
	})
}
