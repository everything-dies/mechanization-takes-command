// Package repro captures, sanitizes, and replays deterministic incident reproduction bundles for backend and frontend debugging.
package repro

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Bundle contains captured data and its sanitization status.
type Bundle struct {
	Version          int                         `json:"version"`
	TraceID          string                      `json:"traceId"`
	CapturedAt       time.Time                   `json:"capturedAt"`
	Clock            time.Time                   `json:"clock"`
	Feature          string                      `json:"feature"`
	Method           string                      `json:"method"`
	Path             string                      `json:"path"`
	Query            map[string]string           `json:"query,omitempty"`
	Request          HTTPMessage                 `json:"request"`
	Response         HTTPResponse                `json:"response"`
	ServiceCalls     []ServiceCall               `json:"serviceCalls,omitempty"`
	FlowState        json.RawMessage             `json:"flowState,omitempty"`
	Tables           map[string][]map[string]any `json:"tables,omitempty"`
	Sanitized        bool                        `json:"sanitized"`
	SanitizerVersion string                      `json:"sanitizerVersion,omitempty"`
}

// HTTPMessage contains captured request headers and JSON body.
type HTTPMessage struct {
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
}

// HTTPResponse contains a captured response.
type HTTPResponse struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
}

// ServiceCall contains a captured dependency invocation.
type ServiceCall struct {
	Dependency string          `json:"dependency"`
	Operation  string          `json:"operation"`
	Request    json.RawMessage `json:"request,omitempty"`
	Response   json.RawMessage `json:"response,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMs int64           `json:"durationMs"`
}

// Validate checks whether a bundle can be replayed.
func (b Bundle) Validate() error {
	if b.Version != 1 {
		return fmt.Errorf("unsupported bundle version: %d", b.Version)
	}
	if b.Method == "" || b.Path == "" {
		return errors.New("bundle method and path are required")
	}
	if !b.Sanitized {
		return errors.New("bundle is not sanitized")
	}
	return nil
}

// LoadBundle reads a JSON bundle from path.
func LoadBundle(path string) (Bundle, error) {
	var b Bundle
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return b, err
	}
	f, err := root.Open(filepath.Base(path))
	if err != nil {
		return b, errors.Join(err, root.Close())
	}
	err = json.NewDecoder(f).Decode(&b)
	return b, errors.Join(err, f.Close(), root.Close())
}

// SaveBundle writes a JSON bundle to path.
func SaveBundle(path string, bundle Bundle) error {
	data, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	err = root.WriteFile(filepath.Base(path), data, 0600)
	return errors.Join(err, root.Close())
}
