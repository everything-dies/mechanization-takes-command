package factory

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/flag"
	"github.com/open-feature/go-sdk/openfeature"
	"go.opentelemetry.io/otel/attribute"
)

// BoolFlag is the name of a generated boolean flag.
type BoolFlag = flag.Key[bool]

// TextFlag is the name of a generated text flag.
type TextFlag = flag.Key[string]

// NumberFlag is the name of a generated integer flag.
type NumberFlag = flag.Key[int64]

type flagValues map[string]any

func hasFlagRevision(client openfeature.IClient) bool {
	_, ok := client.(interface {
		Revision(context.Context) (string, error)
	})
	return ok
}

func (values flagValues) On(flag BoolFlag) bool {
	value, _ := values[flag.Name()].(bool)
	return value
}

func (values flagValues) Text(flag TextFlag) string {
	value, _ := values[flag.Name()].(string)
	return value
}

func (values flagValues) Number(flag NumberFlag) int64 {
	value, _ := values[flag.Name()].(int64)
	return value
}

func (runtime *Runtime) flags(ctx context.Context, tenant string, names []string) Flags {
	return runtime.captureFlags(ctx, tenant, names, runtime.FlagDefault)
}

func (runtime *Runtime) captureFlags(ctx context.Context, tenant string, names []string, defaultFor func(string) any) flagValues {
	if len(names) == 0 {
		return flagValues(nil)
	}
	targetingKey := tenant
	if targetingKey == "" {
		targetingKey = regionalTenant
	}
	target := openfeature.NewEvaluationContext(targetingKey, map[string]any{"tenant": tenant, "region": runtime.Deps.Region})
	client := runtime.Deps.Flags
	versioned, _ := client.(interface {
		Revision(context.Context) (string, error)
	})
	values := make(flagValues, len(names))
	for {
		var revision string
		var revisionError error
		if versioned != nil {
			revision, revisionError = versioned.Revision(ctx)
		}
		var defaults []string
		for _, name := range names {
			var fallback any
			if defaultFor != nil {
				fallback = defaultFor(name)
			}
			value, failed := fallback, true
			if client != nil && revisionError == nil && ctx.Err() == nil {
				value, failed = evaluateFlag(ctx, client, target, name, fallback)
			}
			values[name] = value
			if failed {
				defaults = append(defaults, name)
			}
		}
		if versioned != nil && revisionError == nil && ctx.Err() == nil {
			// A reload during capture can mix flags from two revisions.
			after, err := versioned.Revision(ctx)
			if err != nil || after != revision {
				continue
			}
		}
		runtime.flagDefaults.Add(int64(len(defaults)))
		for _, name := range defaults {
			runtime.Count(ctx, "flag_defaults_total", attribute.String("flag", name))
			runtime.recordAbsorbed(ctx, "flag-default")
		}
		return values
	}
}

func evaluateFlag(ctx context.Context, client openfeature.IClient, target openfeature.EvaluationContext, name string, fallback any) (any, bool) {
	switch value := fallback.(type) {
	case bool:
		details, err := client.BooleanValueDetails(ctx, name, value, target)
		return flagValue(details, err, value)
	case string:
		details, err := client.StringValueDetails(ctx, name, value, target)
		return flagValue(details, err, value)
	case int64:
		details, err := client.IntValueDetails(ctx, name, value, target)
		return flagValue(details, err, value)
	default:
		return fallback, true
	}
}

func flagValue[Value any](details openfeature.GenericEvaluationDetails[Value], err error, fallback Value) (Value, bool) {
	if err != nil {
		return fallback, true
	}
	if details.Reason == openfeature.DisabledReason {
		return fallback, false
	}
	return details.Value, false
}
