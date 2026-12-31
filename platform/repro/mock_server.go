package repro

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
)

type route struct{ method, path string }

// NewMockHandler returns a handler that replays sanitized bundles in order.
func NewMockHandler(bundles ...Bundle) (http.Handler, error) {
	routes := make(map[route][]Bundle)
	for _, b := range bundles {
		if err := b.Validate(); err != nil {
			return nil, err
		}
		if b.Response.Status < 100 || b.Response.Status > 999 {
			return nil, fmt.Errorf("invalid response status: %d", b.Response.Status)
		}
		key := route{b.Method, b.Path}
		routes[key] = append(routes[key], b)
	}
	inventory := make([]map[string]string, 0, len(bundles))
	for _, b := range bundles {
		inventory = append(inventory, map[string]string{"method": b.Method, "path": b.Path, "traceId": b.TraceID, "feature": b.Feature})
	}
	var mu sync.Mutex
	offsets := make(map[route]int)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, Purpose, X-Trace-Id")
		w.Header().Set("Access-Control-Expose-Headers", "X-Trace-Id, X-MTC-Repro")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/__mtc_repro" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(inventory)
			return
		}
		key := route{r.Method, r.URL.Path}
		mu.Lock()
		index := offsets[key]
		entries := routes[key]
		found := index < len(entries)
		var b Bundle
		if found {
			b = entries[index]
			offsets[key] = index + 1
		}
		mu.Unlock()
		if !found {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "repro route not found", "method": r.Method, "path": r.URL.Path})
			return
		}
		for k, v := range b.Response.Headers {
			if !strings.EqualFold(k, "Content-Length") && !strings.HasPrefix(strings.ToLower(k), "access-control-") {
				w.Header().Set(k, v)
			}
		}
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.Header().Set("X-Trace-Id", b.TraceID)
		w.Header().Set("X-MTC-Repro", "1")
		w.WriteHeader(b.Response.Status)
		_, _ = w.Write(b.Response.Body)
	}), nil
}
