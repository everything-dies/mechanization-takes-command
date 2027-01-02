package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestUnscopedEnvAccess(t *testing.T) {
	root := t.TempDir()

	featureDir := filepath.Join(root, "features", "auth")
	if err := os.MkdirAll(featureDir, 0o750); err != nil {
		t.Fatal(err)
	}
	hostDir := filepath.Join(root, "cmd", "host")
	if err := os.MkdirAll(hostDir, 0o750); err != nil {
		t.Fatal(err)
	}

	featureSrc := `package auth

import (
	"os"
	"syscall"
	myos "os"
)

func suppressed() {
	// mtc:allow unscoped_env explicit fixture reason
	_ = os.Getenv("OK")
}

func missingReason() {
	// mtc:allow unscoped_env
	_ = os.Getenv("STILL_FLAGGED")
}

func violation1() {
	_ = os.Getenv("SECRET")
}

func violation2() {
	_, _ = myos.LookupEnv("SECRET")
}

func violation3() {
	_ = os.Environ()
}

func violation4() {
	_, _ = syscall.Getenv("SECRET")
}
`
	hostSrc := `package main

import "os"

func readHostConfig() string {
	return os.Getenv("DATABASE_URL")
}
`
	if err := os.WriteFile(filepath.Join(featureDir, "contracts.go"), []byte(featureSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(featureDir, "feature.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostDir, "main.go"), []byte(hostSrc), 0o600); err != nil {
		t.Fatal(err)
	}

	items, err := loadAuditedFeatures(filepath.Join(root, "features"))
	if err != nil {
		t.Fatal(err)
	}

	entries, err := collectTrustedBase(root, filepath.Join(root, "features"), items)
	if err != nil {
		t.Fatal(err)
	}

	violations := 0
	suppressed := 0
	for _, e := range entries {
		switch e.Category {
		case "UNSCOPED_ENV_ACCESS":
			if e.Severity != "ERROR" {
				t.Errorf("expected ERROR severity for UNSCOPED_ENV_ACCESS, got %q", e.Severity)
			}
			violations++
		case "unscoped_env_suppressed":
			suppressed++
		}
	}

	if violations != 5 {
		t.Fatalf("expected 5 UNSCOPED_ENV_ACCESS violations (4 direct + 1 missing reason, 0 from cmd/host), got %d", violations)
	}
	if suppressed != 1 {
		t.Fatalf("expected 1 tracked unscoped_env_suppressed entry in Trusted-Base Ledger, got %d", suppressed)
	}
}
