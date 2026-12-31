package repro

import (
	"encoding/json"
	"fmt"
	"io"
)

// WriteTSFixture writes a TypeScript fetch fixture for sanitized bundles.
func WriteTSFixture(w io.Writer, bundles ...Bundle) error {
	type entry struct {
		TraceID string            `json:"traceId"`
		Feature string            `json:"feature"`
		Method  string            `json:"method"`
		Path    string            `json:"path"`
		Status  int               `json:"status"`
		Headers map[string]string `json:"headers"`
		Body    json.RawMessage   `json:"body"`
	}
	entries := make([]entry, 0, len(bundles))
	for _, b := range bundles {
		if err := b.Validate(); err != nil {
			return err
		}
		headers := b.Response.Headers
		if headers == nil {
			headers = map[string]string{}
		}
		body := b.Response.Body
		if len(body) == 0 {
			body = json.RawMessage("null")
		}
		entries = append(entries, entry{b.TraceID, b.Feature, b.Method, b.Path, b.Response.Status, headers, body})
	}
	data, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, `export interface ReproEntry { traceId: string; feature: string; method: string; path: string; status: number; headers: Record<string, string>; body: unknown; }
export const reproBundle: readonly ReproEntry[] = %s;
export function createReproFetch(entries: readonly ReproEntry[] = reproBundle): typeof fetch {
  const offsets = new Map<string, number>();
  return async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const request = input instanceof Request ? input : undefined;
    const method = (init?.method ?? request?.method ?? "GET").toUpperCase();
    const url = new URL(request?.url ?? String(input), "http://localhost");
    const key = JSON.stringify([method, url.pathname]);
    const matches = entries.filter(entry => entry.method === method && entry.path === url.pathname);
    const index = offsets.get(key) ?? 0;
    const entry = matches[index];
    if (!entry) return new Response(JSON.stringify({ error: "repro route not found", method, path: url.pathname }), { status: 404, headers: { "Content-Type": "application/json" } });
    offsets.set(key, index + 1);
    const headers = new Headers(entry.headers);
    if (!headers.has("Content-Type")) headers.set("Content-Type", "application/json");
    headers.set("X-Trace-Id", entry.traceId);
    headers.set("X-MTC-Repro", "1");
    const body = [204, 205, 304].includes(entry.status) ? null : JSON.stringify(entry.body);
    return new Response(body, { status: entry.status, headers });
  };
}
`, data)
	return err
}
