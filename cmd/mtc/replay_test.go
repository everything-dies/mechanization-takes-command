package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReplayDeclaration(test *testing.T) {
	const dir = "testdata/replay/features/resend-loyalty-rules"
	raw, err := os.ReadFile(filepath.Join(dir, "feature.json"))
	if err != nil {
		test.Fatal(err)
	}
	if _, err := slotsManifest([]string{dir}); err != nil {
		test.Fatal(err)
	}
	for _, invalid := range []struct{ field, replacement, want string }{
		{`"maxItems": 100`, `"maxItems": 0`, "positive maxItems"},
		{`"maxItems": 100`, `"maxItems": 100, "maxAge": null`, "replay.maxAge must be a positive duration"},
		{`"maxItems": 100`, `"unknown": 100`, "unknown field"},
		{`"idempotent": true`, `"idempotent": false`, "idempotent tracked process"},
		{`"permission": "write"`, `"permission": "read"`, "city write permission"},
		{`"audit": {"action": "loyalty-rules.resent"}`, `"audit": false`, "audit action"},
	} {
		root := test.TempDir()
		writeFeature(test, root, "resend-loyalty-rules", strings.Replace(string(raw), invalid.field, invalid.replacement, 1), "")
		_, err := read(filepath.Join(root, "features", "resend-loyalty-rules", "feature.json"), nil)
		expect(test, err, invalid.want)
	}

	root := test.TempDir()
	writeFeature(test, root, "resend-loyalty-rules", string(raw), "")
	expect(test, run(test, root), `replay names unknown sink "loyalty-rules"`)
}

func TestReplayMaxAge(test *testing.T) {
	for _, value := range []struct {
		age   string
		valid bool
	}{{"24h", true}, {"0s", false}, {"-1h", false}, {"invalid", false}, {"", false}} {
		feature := Feature{Work: "process", Idempotent: true, Tracked: &Tracked{}, Permission: "write", Audit: AuditDeclaration{Action: "resend"}, Replay: &Replay{Sink: "events", MaxItems: 1, MaxAge: &value.age}}
		err := feature.checkReplay()
		if (err == nil) != value.valid {
			test.Errorf("%q: %v", value.age, err)
		}
	}
}
