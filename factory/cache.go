package factory

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/maypok86/otter/v2"
	"go.opentelemetry.io/otel/attribute"
)

// CacheSettings bounds a feature's answer cache by age and entry count.
type CacheSettings struct {
	TTL     time.Duration
	Entries int
}

type answerKey struct {
	tenant string
	input  [sha256.Size]byte
}

type answerCache = otter.Cache[answerKey, json.RawMessage]

var errAnswerSnapshot = errors.New("post-transaction work needs output fields outside the cached JSON")

// AnswerCaches holds the replica's caches, one per feature.
type AnswerCaches struct {
	mutex    sync.Mutex
	features map[string]*answerCache
}

func (caches *AnswerCaches) register(feature string, settings CacheSettings, clock platform.Clock) *answerCache {
	caches.mutex.Lock()
	defer caches.mutex.Unlock()
	if caches.features == nil {
		caches.features = map[string]*answerCache{}
	}
	if caches.features[feature] == nil {
		caches.features[feature] = otter.Must(&otter.Options[answerKey, json.RawMessage]{
			MaximumSize:      settings.Entries,
			ExpiryCalculator: otter.ExpiryWriting[answerKey, json.RawMessage](settings.TTL),
			Clock:            cacheClock{clock},
		})
	}
	return caches.features[feature]
}

// Clear invalidates the cached answers of one feature.
func (caches *AnswerCaches) Clear(feature string) {
	caches.mutex.Lock()
	cache := caches.features[feature]
	caches.mutex.Unlock()
	if cache != nil {
		cache.InvalidateAll()
	}
}

func (runtime *Runtime) loadAnswer(ctx context.Context, cache *answerCache, tenant string, input any, request *http.Request, upload *File,
	load func() (json.RawMessage, error),
) (json.RawMessage, error) {
	if cache == nil {
		return load()
	}
	query := request.URL.RawQuery
	if query != "" {
		if values, err := url.ParseQuery(query); err == nil {
			query = values.Encode()
		}
	}
	// The request values preserve fields omitted from JSON by Bind or Parse, and the list's page and sort.
	raw, err := json.Marshal(struct {
		Input       any
		Path, Query string
		Form        url.Values
		Upload      *File
	}{input, request.URL.EscapedPath(), query, request.PostForm, upload})
	if err != nil {
		if runtime.Deps.Meter != nil {
			runtime.Count(ctx, "cache_requests_total", attribute.String("outcome", "error"))
		}
		return load()
	}
	key := answerKey{tenant: tenant, input: sha256.Sum256(raw)}
	outcome := "hit"
	answer, err := cache.Get(ctx, key, otter.LoaderFunc[answerKey, json.RawMessage](
		func(context.Context, answerKey) (json.RawMessage, error) {
			outcome = "load"
			return load()
		}))
	if err != nil {
		outcome = "error"
	}
	if runtime.Deps.Meter != nil {
		runtime.Count(ctx, "cache_requests_total", attribute.String("outcome", outcome))
	}
	return answer, err
}
