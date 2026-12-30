package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

type sinkDefinition struct {
	Type     string          `json:"type"`
	Topics   []string        `json:"topics"`
	Handle   string          `json:"handle"`
	Attempts int             `json:"attempts"`
	Workers  int             `json:"workers"`
	Timeout  json.RawMessage `json:"timeout"`
	Failures json.RawMessage `json:"failures"`
	Cooldown json.RawMessage `json:"cooldown"`
	timeout  time.Duration
	failures int
	cooldown time.Duration
}

type sinkCatalog map[string]sinkDefinition

func (feature *Feature) checkReplay() error {
	switch {
	case feature.Replay == nil || !sinkName.MatchString(feature.Replay.Sink) || feature.Replay.MaxItems < 1:
		return errors.New("replay requires a sink and positive maxItems")
	case feature.Replay.MaxAge != nil && !positiveDuration(*feature.Replay.MaxAge):
		return errors.New("replay.maxAge must be a positive duration")
	case feature.Work != "process" || feature.Tracked == nil || !feature.Idempotent:
		return errors.New("replay requires an idempotent tracked process")
	case feature.Permission != "write" || (feature.Tenant != nil && feature.Tenant.From == "none"):
		return errors.New("replay requires city write permission")
	case strings.TrimSpace(feature.Audit.Action) == "":
		return errors.New("replay requires an audit action")
	}
	return nil
}

func positiveDuration(value string) bool {
	duration, err := time.ParseDuration(value)
	return err == nil && duration > 0
}

func (catalog sinkCatalog) checkReplay(replay *Replay) error {
	if replay != nil {
		if _, ok := catalog[replay.Sink]; !ok {
			return fmt.Errorf("replay names unknown sink %q", replay.Sink)
		}
	}
	return nil
}

var (
	eventName   = regexp.MustCompile(`^[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*$`)
	sinkName    = regexp.MustCompile(`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`)
	topicHandle = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._-]*$`)
)

func readSinkCatalog(root string) (sinkCatalog, error) {
	path := filepath.Join(root, "outbox", "sinks.json")
	raw, err := os.ReadFile(filepath.Clean(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := declarationFields(raw); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	var catalog sinkCatalog
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&catalog); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	serviceHandles := serviceNames(root)
	handleTypes := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(catalog)) {
		sink := catalog[name]
		if len(name) > 64 || !sinkName.MatchString(name) {
			return nil, fmt.Errorf("%s: invalid sink name %q", path, name)
		}
		if err := sink.checkHandle(root, serviceHandles); err != nil {
			return nil, fmt.Errorf("%s: sink %q: %w", path, name, err)
		}
		if previous := handleTypes[sink.Handle]; previous != "" && previous != sink.Type {
			return nil, fmt.Errorf("%s: sink %q handle %q already has type %q", path, name, sink.Handle, previous)
		}
		handleTypes[sink.Handle] = sink.Type
		if sink.Attempts <= 0 || sink.Workers <= 0 {
			return nil, fmt.Errorf("%s: sink %q attempts and workers must be positive", path, name)
		}
		if sink.Type == "http" {
			if sink.Timeout != nil || sink.Failures != nil || sink.Cooldown != nil {
				return nil, fmt.Errorf("%s: http sink %q cannot set timeout, failures or cooldown", path, name)
			}
		} else {
			sink.timeout, sink.cooldown = sinkDuration(sink.Timeout), sinkDuration(sink.Cooldown)
			if sink.timeout <= 0 || sink.cooldown <= 0 ||
				json.Unmarshal(sink.Failures, &sink.failures) != nil || sink.failures <= 0 {
				return nil, fmt.Errorf("%s: sink %q requires positive timeout, failures and cooldown", path, name)
			}
			catalog[name] = sink
		}
	}
	return catalog, nil
}

func sinkDuration(raw json.RawMessage) time.Duration {
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return 0
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0
	}
	return duration
}

func (catalog sinkCatalog) policyWiring() string {
	code := []byte("\n// OutboxPolicies returns the transport policies for the declared sinks.\nfunc OutboxPolicies() map[string]factory.SinkPolicy {\nreturn map[string]factory.SinkPolicy{\n")
	for _, name := range slices.Sorted(maps.Keys(catalog)) {
		sink := catalog[name]
		code = fmt.Appendf(code, "%q: {Type: %q, Handle: %q", name, sink.Type, sink.Handle)
		if sink.Type != "http" {
			code = fmt.Appendf(code, ", Timeout: %d, Failures: %d, Cooldown: %d", sink.timeout, sink.failures, sink.cooldown)
		}
		code = append(code, "},\n"...)
	}
	return string(code) + "}\n}\n"
}

func (sink sinkDefinition) checkHandle(root string, serviceHandles []string) error {
	isService := slices.Contains(serviceHandles, sink.Handle)
	switch sink.Type {
	case "http":
		if isService {
			path := filepath.Join(root, "services", sink.Handle, "service.json")
			raw, err := os.ReadFile(filepath.Clean(path))
			if err != nil {
				return err
			}
			var service serviceConfig
			if err := json.Unmarshal(raw, &service); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			if service.Protocol == "http" {
				return nil
			}
		}
		return fmt.Errorf("http handle %q must name an HTTP services folder", sink.Handle)
	case "push", "broker":
		if !topicHandle.MatchString(sink.Handle) || isService {
			return fmt.Errorf("%s handle %q must name a deployment topic", sink.Type, sink.Handle)
		}
	default:
		return fmt.Errorf("invalid sink type %q", sink.Type)
	}
	return nil
}

func (catalog sinkCatalog) addPublish(routes, publish map[string][]string) error {
	for _, event := range slices.Sorted(maps.Keys(publish)) {
		if !eventName.MatchString(event) {
			return fmt.Errorf("invalid event name %q", event)
		}
		if _, exists := routes[event]; exists || event == "audit" {
			return fmt.Errorf("duplicate event %q", event)
		}
		sinks := publish[event]
		if sinks != nil && len(sinks) == 0 {
			return fmt.Errorf("event %q must name at least one sink", event)
		}
		seen := map[string]bool{}
		for _, name := range sinks {
			if seen[name] {
				return fmt.Errorf("event %q lists sink %q more than once", event, name)
			}
			if _, exists := catalog[name]; !exists {
				return fmt.Errorf("event %q names unknown sink %q", event, name)
			}
			seen[name] = true
		}
		routes[event] = sinks
	}
	return nil
}

func (feature *Feature) publishWiring() string {
	if feature.Publish == nil {
		return ""
	}
	events := slices.Sorted(maps.Keys(feature.Publish))
	code := fmt.Appendf(nil, "service.FeatureEvents[%q] = %s\n", feature.name, stringList(events, "string"))
	sinks := map[string]bool{}
	for _, event := range events {
		code = fmt.Appendf(code, "service.OutboxRoutes[%q] = %s\n", event, stringList(feature.Publish[event], "string"))
		for _, sink := range feature.Publish[event] {
			sinks[sink] = true
		}
	}
	for _, sink := range slices.Sorted(maps.Keys(sinks)) {
		settings := feature.publishCatalog[sink]
		code = fmt.Appendf(code, "service.OutboxAttempts[%q] = %d\nservice.%s[%q] = %d\n",
			sink, settings.Attempts, outboxWorkersField, sink, settings.Workers)
	}
	return string(code)
}
