package platform

import (
	"strings"
	"testing"
	"time"
)

func TestIdentityCanIncludesReadInWrite(test *testing.T) {
	identity := Identity{Grants: map[string][]string{"berlin": {"write"}, "*": {"read"}}}
	if !identity.Can("berlin", "write") || identity.Can("munich", "read") ||
		identity.Can("munich", "write") || identity.Can("", "read") || identity.Can("*", "read") {
		test.Fatal("local grants did not stay within their own scopes")
	}
	delete(identity.Grants, "*")
	if !identity.Can("berlin", "read") || identity.Can("munich", "read") {
		test.Fatal("write did not imply read in its own tenant")
	}
}

func TestIdentityHasMFA(t *testing.T) {
	for _, method := range []string{"mfa", "otp", "totp", "hwk", "swk", "passkey", "webauthn", "fpt", "face", "eye", "iris", "sms", "tel"} {
		if !(Identity{AuthMethods: []string{"pwd", "  " + strings.ToUpper(method) + " "}}).HasMFA() {
			t.Errorf("missing %s", method)
		}
	}
	if (Identity{AuthMethods: []string{"pwd", "other"}}).HasMFA() {
		t.Fatal("unexpected MFA")
	}
}

func TestIdentityAuthFresh(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		at   time.Time
		age  time.Duration
		want bool
	}{
		{"disabled", time.Time{}, 0, true}, {"negative", time.Time{}, -time.Second, true},
		{"missing", time.Time{}, time.Hour, false}, {"fresh", now.Add(-time.Hour), time.Hour, true},
		{"stale", now.Add(-time.Hour - time.Second), time.Hour, false},
		{"clock skew", now.Add(time.Minute), time.Hour, true}, {"future", now.Add(time.Minute + time.Nanosecond), time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := (Identity{AuthTime: tc.at}).AuthFresh(now, tc.age); got != tc.want {
				t.Fatalf("got %v", got)
			}
		})
	}
}
