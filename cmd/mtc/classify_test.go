package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestClassifyFields(t *testing.T) {
	for _, tc := range []struct {
		name, source, max string
		want              bool
	}{
		{"default", "type Output struct { Notes string `json:\"notes\" mtc:\"class=restricted\"` }", "", true},
		{"allowed", "type Output struct { Notes string `json:\"notes\" mtc:\"class=restricted\"` }", "restricted", false},
		{"hidden", "type Output struct { Notes string `json:\"-\" mtc:\"class=restricted\"` }", "", false},
		{"nested", "type Output struct { Items []*Item }; type Item struct { Notes string `mtc:\"class=restricted\"` }", "", true},
		{"map row", "type Row struct { Items map[string]*Item }; type Item struct { Notes string `mtc:\"class=restricted\"` }", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.test/classify\n\ngo 1.27\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(root, "features", "example")
			if err := os.MkdirAll(dir, 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "types.go"), []byte("package example\n"+tc.source), 0o600); err != nil {
				t.Fatal(err)
			}
			err := checkFieldClassification(root, []featureCheckTarget{{dir: dir, feature: &Feature{name: "example", MaxClass: tc.max}}})
			if (err != nil) != tc.want {
				t.Fatalf("got %v, want error %v", err, tc.want)
			}
			if err != nil && (!strings.Contains(err.Error(), "restricted") || !strings.Contains(err.Error(), "example") || !strings.Contains(err.Error(), "maxClass")) {
				t.Fatal(err)
			}
		})
	}
}

func TestClassifySharedCache(t *testing.T) {
	root := t.TempDir()
	policy, err := loadClassPolicy(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := policy.check(&Feature{AllowedClasses: []string{"public", "internal"}, Cache: &Cache{Scope: "shared"}}); err == nil {
		t.Fatal("internal shared cache accepted")
	}
	feature := &Feature{name: "example", MaxClass: "public", Access: "contextual", Cache: &Cache{Scope: "shared"}}
	if err := checkFieldClassification(t.TempDir(), []featureCheckTarget{{feature: feature}}); err == nil {
		t.Fatal("contextual shared cache accepted")
	}
}

func TestClassifyDeclaration(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "features", "example")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	declaration := `{"route":"GET /example","permission":"read","readonly":true,"cache":"shared","maxClass":"public","access":"contextual","accessAudit":true,"denyAgents":true}`
	path := filepath.Join(dir, "feature.json")
	if err := os.WriteFile(path, []byte(declaration), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := read(path, nil)
	if err == nil || !strings.Contains(err.Error(), "shared cache requires public maxClass and non-contextual access") {
		t.Fatalf("unexpected result: %v", err)
	}
	if strings.Contains(err.Error(), "unknown field") || strings.Contains(err.Error(), "does not apply") {
		t.Fatal(err)
	}
}

func TestClassifyAllowedClasses(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.test/classify\n\ngo 1.27\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "features", "example")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		class   string
		allowed []string
		want    bool
	}{
		{"restricted", nil, true},
		{"restricted", []string{"public", "internal", "restricted"}, false},
		{"secret", []string{"public", "internal", "restricted"}, true},
	} {
		source := "package example\ntype Output struct { Value bool `mtc:\"class=" + tc.class + "\"` }"
		if err := os.WriteFile(filepath.Join(dir, "types.go"), []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
		err := checkFieldClassification(root, []featureCheckTarget{{dir: "features/example", feature: &Feature{name: "example", AllowedClasses: tc.allowed}}})
		if (err != nil) != tc.want {
			t.Errorf("class %s allowed %v: %v", tc.class, tc.allowed, err)
		}
	}
}

func TestClassifyAllowedClassesDeclaration(t *testing.T) {
	root := filepath.Join(t.TempDir(), "example")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "feature.json")
	for _, tc := range []struct {
		declaration string
		want        bool
	}{
		{`{"route":"GET /example","permission":"read","readonly":true,"allowedClasses":["public","internal","restricted"]}`, false},
		{`{"route":"GET /example","permission":"read","readonly":true,"cache":"shared","allowedClasses":["public","restricted"]}`, true},
		{`{"route":"GET /example","permission":"read","readonly":true,"allowedClasses":["unknown"]}`, true},
	} {
		if err := os.WriteFile(path, []byte(tc.declaration), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := read(path, nil)
		if (err != nil) != tc.want {
			t.Errorf("declaration %s: %v", tc.declaration, err)
		}
	}
}

func TestConsumerClassPolicy(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "store"), 0o750); err != nil {
		t.Fatal(err)
	}
	data := `{"classes":["public","billing","pii","summary","sensitive_detail","secret"],"defaultAllowed":["public","billing"],"restricted":["pii","sensitive_detail","secret"]}`
	if err := os.WriteFile(filepath.Join(root, "store", "classes.json"), []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	policy, err := loadClassPolicy(root)
	if err != nil {
		t.Fatal(err)
	}
	feature := &Feature{}
	allowed, err := policy.allowed(feature)
	if err != nil || slices.Contains(allowed, "summary") {
		t.Fatalf("default: %v %v", allowed, err)
	}
	feature.AllowedClasses = []string{"public", "billing", "summary"}
	allowed, err = policy.allowed(feature)
	if err != nil || !slices.Contains(allowed, "summary") || slices.Contains(allowed, "sensitive_detail") {
		t.Fatalf("explicit: %v %v", allowed, err)
	}
	feature.AllowedClasses = nil
	feature.MaxClass = "summary"
	allowed, err = policy.allowed(feature)
	if err != nil || !slices.Contains(allowed, "summary") || slices.Contains(allowed, "sensitive_detail") {
		t.Fatalf("max: %v %v", allowed, err)
	}
}

func TestInvalidClassPolicies(t *testing.T) {
	for _, data := range []string{`{"classes":[]}`, `{"classes":["public"],"defaultAllowed":["missing"]}`, `{"classes":["public"],"restricted":["missing"]}`, `{"classes":["public"],"publicClass":"missing"}`, `{"classes":["public"],"extra":true}`} {
		root := t.TempDir()
		if err := os.Mkdir(filepath.Join(root, "store"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "store", "classes.json"), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadClassPolicy(root); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}

func TestClassifyRestrictedDeniesDelegation(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "features", "example", "feature.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		classes string
		deny    bool
	}{{`["public"]`, false}, {`["public","restricted"]`, true}} {
		declaration := `{"route":"GET /example","permission":"read","readonly":true,"allowedClasses":` + tc.classes + `}`
		if err := os.WriteFile(path, []byte(declaration), 0o600); err != nil {
			t.Fatal(err)
		}
		feature, err := read(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if feature.DenyDelegated != tc.deny {
			t.Fatalf("classes %s: deny delegated = %t", tc.classes, feature.DenyDelegated)
		}
	}
}
