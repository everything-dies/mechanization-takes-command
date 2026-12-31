package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestTrustedBase(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"go.mod":                     "module example.com/test\n\ngo 1.27\n",
		"features/calc/feature.json": `{"auth":{"kind":"none"}}`,
		"features/calc/contracts.go": `package calc
import ("example.com/test/lib/pricing"; "net/http")
//nolint:errcheck
func Apply() { pricing.Compute() }
func Authorize() error { return nil }
func Prepare() { ignored() }
func ignored() { httpOnly() }
func httpOnly() { http.Get("https://example.org") }
`,
		"lib/pricing/pricing.go": `package pricing
import "example.com/test/lib/clock"
func Compute() { clock.Wait() }
`,
		"lib/clock/clock.go": `package clock
import ("time"; "os"; "net/http"; "math/rand/v2")
func Wait() { time.Sleep(1); go func() {}(); os.Getenv("x"); http.Get("https://example.org"); rand.Int() }
`,
		"services/external/service.json": `{"protocol":"adapter","interface":"Gateway"}`,
	}
	for name, content := range files {
		filename := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(filename), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	items, err := loadAuditedFeatures(filepath.Join(root, "features"))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := collectTrustedBase(root, filepath.Join(root, "features"), items)
	if err != nil {
		t.Fatal(err)
	}
	categories := map[string]int{}
	effects := map[string]bool{}
	for _, e := range entries {
		categories[e.Category]++
		if filepath.IsAbs(e.File) || strings.Contains(e.File, "\\") {
			t.Fatalf("non-relative path: %+v", e)
		}
		if e.Category == "transitive_effect" {
			if len(e.Chain) != 4 || !reflect.DeepEqual(e.Chain[:3], []string{"features/calc.Apply", "lib/pricing.Compute", "lib/clock.Wait"}) {
				t.Fatalf("chain: %v", e.Chain)
			}
			effects[e.Chain[3]] = true
		}
	}
	for _, name := range []string{"nolint_directive", "adapter_boundary", "public_route", "authorize_noop"} {
		if categories[name] != 1 {
			t.Errorf("%s: %d", name, categories[name])
		}
	}
	for _, name := range []string{"time.Sleep", "go", "os.Getenv", "net/http.Get", "math/rand/v2.Int"} {
		if !effects[name] {
			t.Errorf("missing %s: %+v", name, entries)
		}
	}
	if len(effects) != 5 {
		t.Fatalf("effects: %v", effects)
	}
	first, _ := json.Marshal(entries)
	again, err := collectTrustedBase(root, filepath.Join(root, "features"), items)
	if err != nil {
		t.Fatal(err)
	}
	second, _ := json.Marshal(again)
	if !bytes.Equal(first, second) {
		t.Fatal("unstable ledger")
	}
	d := diffAnatomy(AnatomyModel{Audit: AuditReport{TrustedBase: entries[:1]}}, AnatomyModel{Audit: AuditReport{TrustedBase: entries[1:]}})
	if len(d.TrustedBase.Added) != len(entries)-1 || len(d.TrustedBase.Removed) != 1 {
		t.Fatalf("diff: %+v", d.TrustedBase)
	}
	var out bytes.Buffer
	if err := writeAnatomyDiffMarkdown(&out, d); err != nil || !strings.Contains(out.String(), "## Trusted base / escape hatches") {
		t.Fatalf("markdown: %v %s", err, out.String())
	}
}

func TestTrustedBaseHTTPClient(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "features", "route")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		filepath.Join(root, "go.mod"): "module example.test/http\n\ngo 1.26\n",
		filepath.Join(dir, "contracts.go"): `package route
import "net/http"
func Apply(c *http.Client, r *http.Request) { c.Do(r); http.DefaultClient.Get("https://example.org"); r.Header.Get("x") }
`,
	} {
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := collectTrustedBase(root, filepath.Join(root, "features"), []auditedFeature{{name: "route"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || !strings.Contains(entries[0].Detail, "net/http.Client.Do") || !strings.Contains(entries[1].Detail, "net/http.DefaultClient.Get") {
		t.Fatalf("unexpected entries: %+v", entries)
	}
}

func TestTrustedBaseConcreteMethod(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"go.mod":                      "module example.test/method\n\ngo 1.26\n",
		"features/route/contracts.go": "package route\nimport \"example.test/method/lib/helper\"\nfunc Apply(h helper.Helper) { h.Run() }\n",
		"lib/helper/helper.go":        "package helper\nimport \"time\"\ntype Helper struct{}\nfunc (h Helper) Run() { time.Now() }\n",
	}
	for name, content := range files {
		filename := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(filename), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := collectTrustedBase(root, filepath.Join(root, "features"), []auditedFeature{{name: "route"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !reflect.DeepEqual(entries[0].Chain, []string{"features/route.Apply", "lib/helper.Helper.Run", "time.Now"}) {
		t.Fatalf("unexpected method chain: %+v", entries)
	}
}
