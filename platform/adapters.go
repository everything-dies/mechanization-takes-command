package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"
)

// SlogLogger writes platform events with their trace ID.
type SlogLogger struct{ Logger *slog.Logger }

func (logger SlogLogger) Log(ctx context.Context, event string, fields map[string]any) {
	attributes := make([]slog.Attr, 0, len(fields)+1)
	attributes = append(attributes, slog.String("traceId", TraceID(ctx)))
	for key, value := range fields {
		attributes = append(attributes, slog.Any(key, value))
	}
	logger.Logger.LogAttrs(ctx, slog.LevelInfo, event, attributes...)
}

// LogRequest writes a structured HTTP request log without allocating a map.
func (logger SlogLogger) LogRequest(ctx context.Context, event, tenant string, status int, route, caller string) {
	logger.Logger.LogAttrs(ctx, slog.LevelInfo, event,
		slog.String("traceId", TraceID(ctx)),
		slog.String("tenant", tenant),
		slog.Int("status", status),
		slog.String("route", route),
		slog.String("caller", caller),
	)
}

// WallClock uses wall time and respects cancellation during waits.
type WallClock struct{}

func (WallClock) Now() time.Time { return time.Now() }

func (WallClock) Sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	return ctx.Err()
}

// FeatureSwitches enables the features whose values are true.
type FeatureSwitches map[string]bool

func (switches FeatureSwitches) FeatureEnabled(feature string) bool { return switches[feature] }

// PartnerDirectory reads partner credentials and webhook destinations from deployment JSON.
type PartnerDirectory struct {
	entries map[string]partnerEntry
	client  http.Client
}

type partnerEntry struct {
	PartnerCredentials
	WebhookURL string `json:"webhookURL"`
}

// ParsePartners loads a directory keyed by partner ID.
func ParsePartners(raw string) (*PartnerDirectory, error) {
	var entries map[string]partnerEntry
	if err := json.Unmarshal([]byte(raw), &entries); err != nil || entries == nil {
		return nil, errors.New("expected a JSON object of partner entries")
	}
	for id, entry := range entries {
		if id == "" || (entry.ID != "" && entry.ID != id) {
			return nil, errors.New("partner ID must match its directory key")
		}
		entry.ID = id
		if entry.WebhookURL != "" {
			endpoint, err := url.Parse(entry.WebhookURL)
			if err != nil || endpoint.Host == "" || endpoint.User != nil || (endpoint.Scheme != "https" && endpoint.Scheme != "http") {
				return nil, errors.New("partner webhookURL must be an HTTP(S) URL without user info")
			}
		}
		entries[id] = entry
	}
	return &PartnerDirectory{entries: entries, client: http.Client{
		Transport:     ServiceHTTPTransport(),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (directory *PartnerDirectory) Lookup(_ context.Context, id string) (PartnerCredentials, bool, error) {
	entry, found := directory.entries[id]
	return entry.PartnerCredentials, found, nil
}

func (directory *PartnerDirectory) Send(ctx context.Context, id string, webhook Webhook) error {
	entry := directory.entries[id]
	if !entry.Active || entry.WebhookURL == "" {
		return ErrNotFound
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, entry.WebhookURL, bytes.NewReader(webhook.Body))
	if err != nil {
		return ErrRejected
	}
	for name, value := range webhook.Headers {
		request.Header.Set(name, value)
	}
	response, err := directory.client.Do(request)
	if err != nil {
		return ErrUnavailable
	}
	defer func() { _ = response.Body.Close() }()
	switch {
	case response.StatusCode >= 200 && response.StatusCode < 300:
		return nil
	case response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500:
		return ErrUnavailable
	default:
		return ErrRejected
	}
}
