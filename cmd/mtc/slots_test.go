package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func TestManifestIncludesOptionalSlotsWithoutReadingContracts(t *testing.T) {
	root := t.TempDir()
	writeFeature(t, root, "consume", `{"kind":"consumer","topic":"events"}`, "invalid Go")
	dir := filepath.Join(root, "features")
	if err := os.Mkdir(filepath.Clean(filepath.Join(dir, "request")), 0o750); err != nil {
		t.Fatal(err)
	}
	got, err := slotsManifest([]string{dir})
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(got[0].Slots))
	bodies := make([]string, 0, len(got[0].Slots))
	for _, slot := range got[0].Slots {
		names = append(names, slot.Name)
		bodies = append(bodies, slot.Stub)
	}
	if !reflect.DeepEqual(names, []string{"Identify", "Prepare", "Handle", "Poison", "Transient"}) || !got[0].Slots[1].Optional || !got[0].Slots[3].Optional || got[0].Slots[0].Optional {
		t.Fatalf("slots: %+v", got[0].Slots)
	}
	if want := []string{`return ""`, `return Prepared{}, errors.New("not decided yet")`,
		`return errors.New("not decided yet")`,
		`return errors.Is(err, platform.ErrRejected)`,
		`return errors.Is(err, platform.ErrUnavailable) || errors.Is(err, platform.ErrTimeout)`}; !reflect.DeepEqual(bodies, want) {
		t.Fatalf("stub bodies: %q, want %q", bodies, want)
	}
	if string(got[0].Feature) != `{"kind":"consumer","topic":"events"}` || got[1].Feature != nil {
		t.Fatalf("features: %+v", got)
	}
	if _, err := json.Marshal(got); err != nil {
		t.Fatal(err)
	}
	if _, statError := os.Stat(filepath.Clean(filepath.Join(dir, "consume", "zz_generated.go"))); !errors.Is(statError, os.ErrNotExist) {
		t.Fatal("manifest generated a file")
	}
}

func TestManifestSagaGroupAndProjectionOrder(t *testing.T) {
	root := t.TempDir()
	feature(t, root, "a-route", `{"route":"POST /x/{id}","permission":"write","resource":{"view":"v","param":"id"},"idempotent":true}`, "")
	feature(t, root, "z-view", `{"kind":"projection","topic":"events","view":"v"}`, "")
	feature(t, root, "saga", `{"kind":"saga","route":"POST /o","deadline":"5s","steps":[{"name":"reserve","undo":true}]}`, "")
	got, err := slotsManifest([]string{filepath.Join(root, "features")})
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Kind != "projection" {
		t.Fatalf("order: %+v", got)
	}
	if got[1].Slots[1].Name != "Authorize" || !reflect.DeepEqual(got[1].Groups, [][]string{{"Validate"}, {"CheckAccess"}, {"Authorize"}, {"Same"}, {"Steps"}, {"Transient"}}) {
		t.Fatalf("HTTP vocabulary or pipeline order: %+v", got[1])
	}
	want := [][]string{{"Validate"}, {"Authorize"}, {"Same"}, {"Begin", "StepReserve", "UndoReserve", "Finish"}, {"Transient"}}
	if !reflect.DeepEqual(got[2].Groups, want) {
		t.Fatalf("groups: %v", got[2].Groups)
	}
}

func TestSelectedFolderCanBeNamedFeatures(t *testing.T) {
	root := t.TempDir()
	feature(t, root, "features", `{"route":"GET /features"}`, "")
	path := filepath.Join(root, "features", "features")
	got, err := slotsManifest([]string{path + string(filepath.Separator)})
	if err != nil || len(got) != 1 || got[0].Kind != "http" {
		t.Fatalf("%+v: %v", got, err)
	}
	if removalError := os.Remove(filepath.Clean(filepath.Join(path, "feature.json"))); removalError != nil {
		t.Fatal(removalError)
	}
	got, err = slotsManifest([]string{path})
	if err != nil || len(got) != 1 || got[0].Feature != nil {
		t.Fatalf("request: %+v: %v", got, err)
	}
}

func TestSlotsMatchGeneratedStubs(test *testing.T) {
	root := test.TempDir()
	resource := `,"resource":{"table":"orders","param":"id"}`
	for _, fixture := range []struct{ name, declaration string }{
		{"steps", `{"route":"GET /steps","optional":true}`},
		{"resource-steps", `{"route":"GET /steps/{id}","optional":true` + resource + "}"},
		{"apply", `{"route":"PUT /apply/{id}","work":"apply","idempotent":true` + resource + "}"},
		{"claim", `{"route":"POST /claim/{id}","work":"claim"` + resource + "}"},
		{"process", `{"route":"POST /process","work":"process","capacity":{"waiting":1,"workers":1}}`},
		{"ask", `{"route":"POST /ask","work":"ask"}`},
		{"consumer", `{"kind":"consumer","topic":"events"}`},
		{"projection", `{"kind":"projection","topic":"orders","view":"orders"}`},
		{"saga", `{"kind":"saga","route":"POST /orders","deadline":"1s","steps":[{"name":"reserve","undo":true}]}`},
	} {
		feature(test, root, fixture.name, fixture.declaration, "")
	}
	manifest, err := slotsManifest([]string{filepath.Join(root, "features")})
	if err != nil {
		test.Fatal(err)
	}
	if err := run(test, root); err != nil {
		test.Fatal(err)
	}
	for _, entry := range manifest {
		test.Run(filepath.Base(entry.Folder), func(test *testing.T) {
			filename := filepath.Join(entry.Folder, "contracts.go")
			source, err := os.ReadFile(filepath.Clean(filename))
			if err != nil {
				test.Fatal(err)
			}
			if err := compareManifestStub(filename, source, entry); err != nil {
				test.Fatal(err)
			}
			if entry.Kind == "saga" {
				incomplete := bytes.Replace(source, []byte("type State struct{}"), nil, 1)
				expect(test, compareManifestStub(filename, incomplete, entry), "contracts.go", "stub is missing type State")

				incompleteManifest := entry
				incompleteManifest.Slots = slices.DeleteFunc(slices.Clone(entry.Slots), func(slot manifestSlot) bool {
					return slot.Name == "Finish"
				})
				expect(test, compareManifestStub(filename, source, incompleteManifest), "contracts.go", "unexpected stub declaration Finish")
			}
		})
	}
}

func compareManifestStub(filename string, source []byte, manifest manifestFolder) error {
	positions := token.NewFileSet()
	parsed, err := parser.ParseFile(positions, filename, source, parser.ParseComments)
	if err != nil {
		return err
	}
	expected := make(map[string]string, len(manifest.Types)+len(manifest.Slots))
	for _, each := range manifest.Types {
		expected[each.Name] = fmt.Sprintf("// %s\ntype %s struct{}\n", each.Comment, each.Name)
	}
	for _, slot := range manifest.Slots {
		if !slot.Optional {
			expected[slot.Name] = fmt.Sprintf("// %s\n%s {\n%s\n}\n", slot.Comment, slot.Signature, slot.Stub)
		}
	}
	for _, declaration := range parsed.Decls {
		var name string
		switch each := declaration.(type) {
		case *ast.FuncDecl:
			name = each.Name.Name
		case *ast.GenDecl:
			if each.Tok != token.TYPE {
				continue
			}
			name = each.Specs[0].(*ast.TypeSpec).Name.Name
		}
		want, ok := expected[name]
		if !ok {
			return fmt.Errorf("%s: unexpected stub declaration %s", filename, name)
		}
		formatted, err := format.Source([]byte(want))
		if err != nil {
			return fmt.Errorf("%s: invalid manifest declaration for %s: %w", filename, name, err)
		}
		var actual bytes.Buffer
		if err := format.Node(&actual, positions, declaration); err != nil {
			return err
		}
		if !bytes.Equal(bytes.TrimSpace(formatted), bytes.TrimSpace(actual.Bytes())) {
			return fmt.Errorf("%s: stub declaration %s differs from the manifest", filename, name)
		}
		delete(expected, name)
	}
	if len(expected) != 0 {
		missing := slices.Sorted(maps.Keys(expected))[0]
		return fmt.Errorf("%s: stub is missing %s", filename, bytes.SplitN([]byte(expected[missing]), []byte("\n"), 3)[1])
	}
	return nil
}
