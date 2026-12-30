// Package journey validates, diffs, and renders opt-in business journey declarations.
package journey

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sort"
	"strings"
)

type Journey struct {
	Format         string             `json:"format"`
	ID             string             `json:"id"`
	Version        string             `json:"version"`
	Origin         string             `json:"origin"`
	Initial        string             `json:"initial"`
	Owners         []string           `json:"owners"`
	Deadlines      []string           `json:"deadlines"`
	Evidence       []string           `json:"evidence"`
	Bindings       map[string]Binding `json:"bindings"`
	Steps          []Step             `json:"steps"`
	Terminals      map[string]string  `json:"terminals"`
	DeliveryClaims []DeliveryClaim    `json:"deliveryClaims"`
	Scenarios      []Scenario         `json:"scenarios"`
	SourcePath     string             `json:"-"`
	Digest         string             `json:"-"`
}
type Binding struct {
	Kind   string `json:"kind"`
	Target string `json:"target"`
	Basis  string `json:"basis,omitempty"`
}
type Step struct {
	ID       string `json:"id"`
	Human    bool   `json:"human,omitempty"`
	Owner    string `json:"owner,omitempty"`
	Deadline string `json:"deadline,omitempty"`
	Reason   string `json:"reason,omitempty"`
	Exits    []Exit `json:"exits"`
}
type Exit struct {
	Via      string   `json:"via"`
	Outcome  string   `json:"outcome"`
	Requires []string `json:"requires"`
	To       string   `json:"to"`
}
type DeliveryClaim struct {
	From               string `json:"from"`
	To                 string `json:"to"`
	Topic              string `json:"topic"`
	Required           bool   `json:"required"`
	ExpectedDiagnostic string `json:"expectedDiagnostic"`
	Remedy             string `json:"remedy"`
}
type Scenario struct {
	ID     string   `json:"id"`
	Path   []string `json:"path"`
	Expect string   `json:"expect"`
}
type Confidence string

const (
	Declared            Confidence = "declared"
	StructurallyChecked Confidence = "structurally_checked"
	ObservedInTest      Confidence = "observed_in_test"
	ExternallyConfirmed Confidence = "externally_confirmed"
)

type Snapshot struct {
	Features          map[string]FeatureInfo `json:"features"`
	RestrictedClasses []string               `json:"restrictedClasses"`
	Sinks             map[string]SinkInfo    `json:"sinks"`
}
type FeatureInfo struct {
	Name            string              `json:"name"`
	Kind            string              `json:"kind"`
	SourceFile      string              `json:"sourceFile"`
	PublishedTopics map[string][]string `json:"publishedTopics"`
	ConsumedTopic   string              `json:"consumedTopic"`
	AllowedClasses  []string            `json:"allowedClasses"`
	Access          string              `json:"access"`
}
type SinkInfo struct {
	Name   string   `json:"name"`
	Type   string   `json:"type"`
	Topics []string `json:"topics"`
}

// LoadAll loads journey definitions in stable path order.
func LoadAll(root string) ([]Journey, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	_, err = r.Stat("journeys")
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var paths []string
	err = fs.WalkDir(r.FS(), "journeys", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && entry.Name() == "journey.json" && len(strings.Split(path, "/")) == 4 {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(paths)
	var journeys []Journey
	for _, path := range paths {
		f, openErr := r.Open(path)
		if openErr != nil {
			return nil, openErr
		}
		var source bytes.Buffer
		dec := json.NewDecoder(io.TeeReader(f, &source))
		dec.DisallowUnknownFields()
		var j Journey
		decodeErr := dec.Decode(&j)
		if decodeErr == nil {
			var extra any
			trailingErr := dec.Decode(&extra)
			if !errors.Is(trailingErr, io.EOF) {
				if trailingErr == nil {
					trailingErr = errors.New("multiple JSON values")
				}
				decodeErr = trailingErr
			}
		}
		closeErr := f.Close()
		if decodeErr != nil {
			return nil, fmt.Errorf("%s: %w", path, decodeErr)
		}
		if closeErr != nil {
			return nil, closeErr
		}
		var value any
		canonicalDecoder := json.NewDecoder(&source)
		canonicalDecoder.UseNumber()
		if canonicalErr := canonicalDecoder.Decode(&value); canonicalErr != nil {
			return nil, canonicalErr
		}
		canonical, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			return nil, marshalErr
		}
		sum := sha256.Sum256(canonical)
		j.Digest = hex.EncodeToString(sum[:])
		j.SourcePath = path
		journeys = append(journeys, j)
	}
	return journeys, nil
}
