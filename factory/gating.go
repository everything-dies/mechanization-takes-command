package factory

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type featureMount struct {
	name             string
	environments     []platform.Environment
	regionSwitch     bool
	topic            string
	hasFlags         bool
	partnerAuth      bool
	pushIngress      bool
	fileConsumer     bool
	skipMissingQueue bool
	mount            func(*Service) error
	skip             func()
}

func (service *Service) declare(feature featureMount, routes ...string) error {
	// Use a private mux to validate patterns and conflicts during Build.
	for _, route := range routes {
		if err := service.route(route, http.NotFound); err != nil {
			return err
		}
	}
	service.features = append(service.features, feature)
	return nil
}

func activateFeatures(ctx context.Context, deps platform.Dependencies, features []featureMount) (Service, []string, error) {
	environment := deps.Environment
	if environment == "" {
		environment = platform.EnvProd
	}
	enabled := make([]featureMount, 0, len(features))
	var skippedTopics []string
	for _, feature := range features {
		reason, err := feature.skipReason(ctx, deps, environment)
		if err != nil {
			return Service{}, nil, err
		}
		if reason == "" {
			enabled = append(enabled, feature)
			continue
		}
		if deps.Logger != nil {
			deps.Logger.Log(ctx, "feature.skipped", map[string]any{
				"feature": feature.name, "region": deps.Region, "environment": string(environment), "reason": reason,
			})
		}
		if feature.skip != nil {
			feature.skip()
		}
		if feature.topic != "" {
			skippedTopics = append(skippedTopics, feature.topic)
		}
	}
	active := Service{mux: http.NewServeMux(), flows: make(map[string]time.Duration)}
	for _, feature := range enabled {
		active.hasFlags = active.hasFlags || feature.hasFlags
		active.partnerAuth = active.partnerAuth || feature.partnerAuth
		active.pushIngress = active.pushIngress || feature.pushIngress
		active.consumer = active.consumer || feature.topic != ""
		if feature.mount != nil {
			if err := feature.mount(&active); err != nil {
				return Service{}, nil, err
			}
		}
	}
	return active, skippedTopics, nil
}

func (feature featureMount) skipReason(ctx context.Context, deps platform.Dependencies, environment platform.Environment) (string, error) {
	switch {
	case feature.fileConsumer && deps.Region == "":
		return "", fmt.Errorf("feature %q: a region is required for file consumption", feature.name)
	case feature.environments != nil && !slices.Contains(feature.environments, environment):
		return "environment", nil
	case feature.regionSwitch && (deps.Config == nil || !deps.Config.FeatureEnabled(feature.name)):
		return "region_disabled", nil
	case feature.topic == "" || feature.pushIngress:
		return "", nil
	case deps.Queue == nil:
		return "", fmt.Errorf("feature %q: a broker is required for topic %q", feature.name, feature.topic)
	}
	exists, err := deps.Queue.Exists(ctx, feature.topic)
	switch {
	case err != nil:
		return "", fmt.Errorf("feature %q: checking topic %q: %w", feature.name, feature.topic, err)
	case exists:
		return "", nil
	case feature.skipMissingQueue:
		return "queue_missing", nil
	default:
		return "", fmt.Errorf("feature %q: topic %q is missing", feature.name, feature.topic)
	}
}
