// Package flagsgoff loads flag datasets from the platform's files.
package flagsgoff

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag-in-process/pkg"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	featureflag "github.com/thomaspoignant/go-feature-flag"
	"github.com/thomaspoignant/go-feature-flag/modules/core/dto"
)

const revisionFlag = "service-contracts-dataset-revision"

// Client is an OpenFeature client backed by the in-process GO Feature Flag provider.
type Client struct {
	*openfeature.Client
	api    *openfeature.EvaluationAPI
	cancel context.CancelFunc
}

// Open validates the first dataset and starts provider-managed reloads of flags/dataset.json.
func Open(ctx context.Context, files platform.Files, interval time.Duration) (*Client, error) {
	pollContext, cancel := context.WithCancel(context.WithoutCancel(ctx))
	provider, err := gofeatureflag.NewProviderWithContext(ctx, gofeatureflag.ProviderOptions{
		GOFeatureFlagConfig: &featureflag.Config{
			// YAML decoding preserves integer types in the JSON dataset.
			Context: pollContext, FileFormat: "YAML", PollingInterval: interval,
			Retriever: &retriever{files: files, startup: ctx},
		},
	})
	if err != nil {
		cancel()
		return nil, err
	}
	api := isolated.NewAPI()
	if err := api.SetProviderAndWait(ctx, provider); err != nil {
		cancel()
		provider.Shutdown()
		return nil, err
	}
	return &Client{Client: api.NewClient(), api: api, cancel: cancel}, nil
}

// Revision identifies the dataset atomically published with the flags by the provider.
func (client *Client) Revision(ctx context.Context) (string, error) {
	return client.StringValue(ctx, revisionFlag, "", openfeature.NewEvaluationContext(revisionFlag, nil))
}

// Close stops the provider and its file reads.
func (client *Client) Close(ctx context.Context) error {
	client.cancel()
	return client.api.Shutdown(ctx)
}

type retriever struct {
	files    platform.Files
	startup  context.Context
	revision atomic.Uint64
}

// Retrieve loads a valid dataset and adds a revision marker to the same cache update.
func (source *retriever) Retrieve(ctx context.Context) ([]byte, error) {
	revision := source.revision.Add(1)
	if revision == 1 {
		ctx = source.startup
	}
	body, _, err := source.files.Open(ctx, "flags", "dataset.json")
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	var dataset map[string]*dto.DTO
	if err := json.Unmarshal(raw, &dataset); err != nil {
		return nil, err
	}
	if len(dataset) == 0 {
		return nil, errors.New("empty flag dataset")
	}
	if _, found := dataset[revisionFlag]; found {
		return nil, fmt.Errorf("flag %q is reserved", revisionFlag)
	}
	for name, definition := range dataset {
		flag := definition.Convert()
		if err := flag.IsValid(); err != nil {
			return nil, fmt.Errorf("flag %q: %w", name, err)
		}
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, err
	}
	document[revisionFlag] = json.RawMessage(`{"variations":{"revision":"` + strconv.FormatUint(revision, 10) + `"},"defaultRule":{"variation":"revision"}}`)
	return json.Marshal(document)
}
