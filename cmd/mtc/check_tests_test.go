package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCheckTestHygieneDetectsSleepAndRespectsAllow(t *testing.T) {
	tmpDir := t.TempDir()

	files := map[string]string{
		"a_test.go": `package a
import "time"
func TestA() {
	time.Sleep(1)
}`,
		"b_test.go": `package b
import t "time"
func TestB() {
	t.Sleep(1)
}`,
		"c_test.go": `package c
import "time"
func TestC() {
	// mtc:allow test_sleep reason
	time.Sleep(1)
}`,
		"d_test.go": `package d
import "time"
func TestD() {
	time.Sleep(1) // mtc:allow test_sleep
}`,
		"e_test.go": `// mtc:allow test_sleep
package e
import "time"
func TestE() {
	time.Sleep(1)
}`,
		"f_test.go": `package f
// time.Sleep
import "time"
func TestF() {
    _ = "time.Sleep"
}`,
	}

	for name, content := range files {
		if err := os.WriteFile(filepath.Join(tmpDir, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}

	rep, err := checkTestHygiene(tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	if rep.FilesChecked != 6 {
		t.Errorf("FilesChecked: got %d, want 6", rep.FilesChecked)
	}

	if rep.Suppressed != 3 {
		t.Errorf("Suppressed: got %d, want 3", rep.Suppressed)
	}

	if rep.Warnings != 2 {
		t.Errorf("Warnings: got %d, want 2", rep.Warnings)
	}

	if len(rep.Findings) != 2 {
		t.Errorf("Findings: got %d, want 2", len(rep.Findings))
	}

	expectedFiles := map[string]bool{
		"a_test.go": true,
		"b_test.go": true,
	}
	for _, f := range rep.Findings {
		if !expectedFiles[filepath.ToSlash(f.File)] {
			t.Errorf("Unexpected finding in file %s", f.File)
		}
	}
}
