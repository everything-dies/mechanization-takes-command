package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIHelpVersionAndSuggestions(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := runCLI([]string{"-h"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("-h exited %d: %s", code, errOut.String())
	}
	for _, want := range []string{"Build & Scaffold:", "Verify & Audit:", "Inspect & Export:", "Debug & Agents:", "check", "anatomy", "export", "repro", "add"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("root help missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"version"}, strings.NewReader(""), &out, &errOut); code != 0 || !strings.Contains(out.String(), cliVersion) {
		t.Fatalf("version failed: code=%d out=%q err=%q", code, out.String(), errOut.String())
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"chekc"}, strings.NewReader(""), &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "Did you mean: mtc check") {
		t.Fatalf("expected suggestion for typo, code=%d err=%q", code, errOut.String())
	}
}

func TestCLIAddListAndDryRun(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := runCLI([]string{"add"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("add list failed: code=%d err=%s", code, errOut.String())
	}
	for _, sat := range []string{"guard", "coalesce", "auth", "approvals", "realtime", "graphql", "grpc", "blob", "kafka", "pubsub", "rag", "sim"} {
		if !strings.Contains(out.String(), "everything-dies/mtc-"+sat) {
			t.Fatalf("add list missing satellite %s:\n%s", sat, out.String())
		}
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"add", "sim", "--dry-run"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("add sim --dry-run failed: code=%d err=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "go get github.com/everything-dies/mtc-sim@latest") || !strings.Contains(out.String(), "sim.RunMatrix") {
		t.Fatalf("unexpected add sim --dry-run output:\n%s", out.String())
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"add", "guard", "--dry-run"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("add guard --dry-run failed: code=%d err=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "go get github.com/everything-dies/mtc-guard@latest") || !strings.Contains(out.String(), "settings.WrapHandler = guard.Wrap") {
		t.Fatalf("unexpected add guard --dry-run output:\n%s", out.String())
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"add", "coalesce", "--dry-run"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("add coalesce --dry-run failed: code=%d err=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "go get github.com/everything-dies/mtc-coalesce@latest") || !strings.Contains(out.String(), "settings.RegisterMetrics = func") {
		t.Fatalf("unexpected add coalesce --dry-run output:\n%s", out.String())
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"add", "grpc", "--dry-run"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("add grpc --dry-run failed: code=%d err=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "go get github.com/everything-dies/mtc-grpc@latest") || !strings.Contains(out.String(), "mtcgrpc.NewGateway") {
		t.Fatalf("unexpected add grpc --dry-run output:\n%s", out.String())
	}

	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"add", "unknown-sat"}, strings.NewReader(""), &out, &errOut); code != 1 {
		t.Fatalf("expected code 1 for unknown satellite, got %d", code)
	}
}

func TestCLISubcommandsMatchLegacyFlagsOnParking(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	parkingDir := filepath.Join(wd, "..", "..", "examples", "parking")
	if err := os.Chdir(parkingDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(wd) })

	// 1. `mtc check --json` runs all 4 static gates on examples/parking and mirrors `mtc lint --fail-on ERROR`.
	var checkOut, checkErr bytes.Buffer
	checkCode := runCLI([]string{"check", "--json"}, strings.NewReader(""), &checkOut, &checkErr)
	var lintOut, lintErr bytes.Buffer
	lintCode := runCLI([]string{"lint", "--json", "--fail-on", "ERROR"}, strings.NewReader(""), &lintOut, &lintErr)
	if checkCode != lintCode {
		t.Fatalf("mtc check exit code %d != mtc lint --fail-on ERROR exit code %d\ncheck: %s\nlint: %s", checkCode, lintCode, checkOut.String(), lintOut.String())
	}
	var rep checkReport
	if err := json.Unmarshal(checkOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal check json: %v\n%s", err, checkOut.String())
	}
	if len(rep.Gates) != 5 || rep.Gates[0].Status != "pass" || rep.Gates[1].Status != "pass" || rep.Gates[3].Status != "skipped" {
		t.Fatalf("unexpected check report: %+v", rep)
	}
	if rep.Receipt == nil || rep.Receipt.FeaturesAudited == 0 || rep.Receipt.GeneratedLines == 0 {
		t.Fatalf("unexpected check receipt: %+v", rep.Receipt)
	}

	// 2. Subcommand outputs are byte-for-byte identical to legacy flat flags.
	pairs := []struct {
		name   string
		modern []string
		legacy []string
	}{
		{"audit-json", []string{"audit", "--json"}, []string{"-audit-json"}},
		{"anatomy-json", []string{"anatomy", "json"}, []string{"-anatomy-json"}},
		{"openapi", []string{"export", "openapi"}, []string{"-openapi"}},
		{"ts-client", []string{"export", "ts-client"}, []string{"-ts-client"}},
		{"graph", []string{"export", "graph"}, []string{"-graph"}},
		{"slots", []string{"export", "slots"}, []string{"-slots"}},
		{"fuzz-harness", []string{"export", "fuzz"}, []string{"-fuzz-harness"}},
		{"journey-tla", []string{"journey", "tla"}, []string{"-journey-tla"}},
		{"lint-json", []string{"lint", "--json"}, []string{"-lint-migrations-json"}},
	}
	for _, pair := range pairs {
		t.Run(pair.name, func(t *testing.T) {
			var modernOut, modernErr, legacyOut, legacyErr bytes.Buffer
			mc := runCLI(pair.modern, strings.NewReader(""), &modernOut, &modernErr)
			lc := runCLI(pair.legacy, strings.NewReader(""), &legacyOut, &legacyErr)
			if mc != lc || (mc != 0 && pair.name != "lint-json") {
				t.Fatalf("exit codes modern=%d (%s) legacy=%d (%s)", mc, modernErr.String(), lc, legacyErr.String())
			}
			if !bytes.Equal(modernOut.Bytes(), legacyOut.Bytes()) {
				t.Fatalf("%s output diverged between %v and %v", pair.name, pair.modern, pair.legacy)
			}
		})
	}
}
