package factory

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func FuzzDecodeJSONLimit(f *testing.F) {
	f.Add([]byte(`{"name":"lisbon","value":42}`), int64(1024))
	f.Add([]byte(`{}`), int64(16))
	f.Add([]byte(``), int64(16))
	f.Add([]byte(`{"name":123}`), int64(1024))
	f.Add([]byte(`{"name":"oversized-payload-exceeding-limit"}`), int64(10))
	f.Add([]byte(`{"name":`), int64(64))
	f.Add([]byte(`null`), int64(64))
	f.Add([]byte(`[]`), int64(64))
	f.Add([]byte(`{"name":"ok"}`), int64(0))

	f.Fuzz(func(t *testing.T, raw []byte, limit int64) {
		if limit > 1<<20 {
			limit = 1 << 20
		}
		var out struct {
			Name  string `json:"name"`
			Value int    `json:"value"`
		}
		err := decodeJSONLimit(bytes.NewReader(raw), &out, limit)
		if limit <= 0 || int64(len(raw)) > limit {
			var status Status
			if !errors.As(err, &status) || status.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("limit=%d len=%d: want 413 Status, got %v", limit, len(raw), err)
			}
			return
		}
		if err != nil {
			var status Status
			var field platform.FieldError
			if !errors.As(err, &status) && !errors.As(err, &field) {
				t.Fatalf("unexpected non-contract error type %T: %v", err, err)
			}
		}
	})
}

func FuzzIfMatch(f *testing.F) {
	f.Add(`"1"`)
	f.Add(`42`)
	f.Add(`""`)
	f.Add(`   `)
	f.Add(`"0"`)
	f.Add(`"-1"`)
	f.Add(`W/"7"`)
	f.Add(`"9223372036854775807"`)
	f.Add(`"9223372036854775808"`)
	f.Add(`"not-a-number"`)

	f.Fuzz(func(t *testing.T, header string) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/items/1", nil)
		req.Header.Set("If-Match", header)
		version, err := IfMatch(req)
		if err == nil && version < 0 {
			t.Fatalf("header=%q produced negative version %d", header, version)
		}
		if err != nil {
			var status Status
			if !errors.As(err, &status) || (status.Code != http.StatusPreconditionRequired && status.Code != http.StatusBadRequest) {
				t.Fatalf("header=%q: want 428 or 400 Status, got %v", header, err)
			}
		}
	})
}
