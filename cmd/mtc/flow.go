package main

import (
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"
)

type FlowRoutes struct {
	Submit   string `json:"submit"`
	Status   string `json:"status"`
	Callback string `json:"callback"`
	Apply    string `json:"apply"`
	Discard  string `json:"discard"`
}

type FlowCallbackAuth struct {
	Kind    string `json:"kind"`
	Partner string `json:"partner"`
	MaxSkew string `json:"maxSkew"`
}

type FlowCallbackFile struct {
	Bucket   string   `json:"bucket"`
	MaxBytes int64    `json:"maxBytes"`
	Types    []string `json:"types"`
}

type FlowReview struct {
	MaxAge           string `json:"maxAge"`
	DistinctApprover bool   `json:"distinctApprover,omitempty"`
	DenyAgents       bool   `json:"denyAgents,omitempty"`
}

type FlowCompletion struct {
	Mode  string `json:"mode"`
	Topic string `json:"topic"`
}

type FlowDispatch struct {
	Attempts int    `json:"attempts"`
	Timeout  string `json:"timeout"`
	Workers  int    `json:"workers"`
}

func (feature *Feature) submitRoute() string {
	if feature.Kind == "flow" {
		return feature.Routes.Submit
	}
	return feature.Route
}

func (feature *Feature) hasDispatch() bool {
	return feature.Completion.Mode == "poll" || feature.Completion.Mode == "callback" && feature.Dispatch != (FlowDispatch{})
}

func (feature *Feature) flowProblems(fields []string) []string {
	var problems []string
	add := func(message string) { problems = append(problems, message) }
	switch feature.Completion.Mode {
	case "callback":
		if auth := feature.CallbackAuth; auth == nil {
			add("callbackAuth is required for callback completion")
		} else {
			if auth.Kind != "hmac" {
				add("callbackAuth.kind must be hmac")
			}
			if strings.TrimSpace(auth.Partner) == "" {
				add("callbackAuth.partner is required")
			}
			if skew, err := time.ParseDuration(auth.MaxSkew); err != nil || skew <= 0 {
				add("callbackAuth.maxSkew must be a positive duration")
			}
		}
	case "poll":
	case "event":
		if strings.TrimSpace(feature.Completion.Topic) == "" {
			add(`completion.mode "event" requires completion.topic`)
		}
		if feature.Attempts < 1 {
			add("attempts must be at least 1 for event completion")
		}
		single := false
		for _, sinks := range feature.Publish {
			single = single || len(sinks) == 1
		}
		if !single {
			add("event completion requires a publish event that names exactly one sink")
		}
		for _, field := range []string{"dispatch", "calls"} {
			if slices.Contains(fields, field) {
				add(field + " cannot be used with event completion")
			}
		}
	default:
		add(fmt.Sprintf("unsupported flow completion.mode %q: use poll, callback or event", feature.Completion.Mode))
	}
	if feature.Completion.Mode != "event" {
		for _, field := range []string{"completion.topic", "attempts"} {
			if slices.Contains(fields, field) {
				add(field + " requires event completion")
			}
		}
	}
	if feature.Completion.Mode != "callback" && slices.Contains(fields, "callbackAuth") {
		add("callbackAuth requires callback completion")
	}
	if slices.Contains(fields, "callbackFile") {
		switch file := feature.CallbackFile; {
		case feature.Completion.Mode != "callback":
			add("callbackFile requires callback completion")
		case file == nil:
			add("callbackFile must be an object")
		default:
			if strings.TrimSpace(file.Bucket) == "" {
				add("callbackFile.bucket is required")
			}
			if file.MaxBytes <= 0 {
				add("callbackFile.maxBytes must be positive")
			}
			if len(file.Types) == 0 {
				add("callbackFile.types must list at least one media type")
			}
			for _, candidate := range file.Types {
				mediaType, _, err := mime.ParseMediaType(candidate)
				if err != nil || !strings.Contains(mediaType, "/") || strings.Contains(mediaType, "*") {
					add(fmt.Sprintf("callbackFile.types contains invalid media type %q", candidate))
				}
			}
		}
	}
	if feature.Permission != "write" {
		add("flow permission must be write")
	}
	maxAge, maxAgeError := time.ParseDuration(feature.MaxAge)
	if maxAgeError != nil || maxAge <= 0 {
		add("maxAge must be a positive duration")
	}
	if retain, err := time.ParseDuration(feature.Retain); err != nil || retain <= 0 {
		add("retain must be a positive duration")
	}
	if feature.StateVersion < 1 {
		add("stateVersion must be at least 1")
	}
	if feature.Completion.Mode == "callback" && !slices.Contains(fields, "dispatch") {
		if slices.Contains(fields, "calls") {
			add("calls requires dispatch for callback completion")
		}
	} else if feature.Completion.Mode != "event" {
		if feature.Dispatch.Attempts < 1 {
			add("dispatch.attempts must be at least 1")
		}
		if feature.Dispatch.Workers < 1 {
			add("dispatch.workers must be at least 1")
		}
		switch timeout, err := time.ParseDuration(feature.Dispatch.Timeout); {
		case err != nil || timeout <= 0:
			add("dispatch.timeout must be a positive duration")
		case maxAge > 0 && timeout >= maxAge:
			add("dispatch.timeout must be shorter than maxAge")
		}
	}
	return append(problems, feature.flowRouteProblems(fields)...)
}

func (feature *Feature) flowRouteProblems(fields []string) []string {
	var problems []string
	submit, status := feature.Routes.Submit, feature.Routes.Status
	if !validFlowRoute(submit) || strings.HasPrefix(submit, "GET ") {
		problems = append(problems, "routes.submit must be a write route")
	}
	statusSegments := strings.Split(status, "/")
	if slices.Contains(fields, "routes.status") && (!validFlowRoute(status) || !strings.HasPrefix(status, "GET ") || !slices.Contains(statusSegments, "{runId}")) {
		problems = append(problems, "routes.status must be a GET route containing {runId}")
	}
	callback := feature.Routes.Callback
	if feature.Completion.Mode == "callback" {
		if !validFlowRoute(callback) || !strings.HasPrefix(callback, "POST ") {
			problems = append(problems, `completion.mode "callback" requires routes.callback as a POST route containing {runId} once or using CallbackRunID`)
		}
		for _, param := range paramPattern.FindAllString(callback, -1) {
			city := feature.Tenant != nil && feature.Tenant.From == "path" && param == "{"+feature.Tenant.Param+"}"
			if param != "{runId}" && !city {
				problems = append(problems, fmt.Sprintf("routes.callback parameter %s has no use: only {runId} and the city parameter have one", param))
			}
		}
	} else if slices.Contains(fields, "routes.callback") {
		problems = append(problems, "routes.callback requires callback completion")
	}
	if tenant := feature.Tenant; tenant != nil {
		switch {
		case tenant.From == "none":
			problems = append(problems, `a flow requires a city: tenant.from cannot be "none"`)
		case tenant.From == "path" && (tenant.Param == "runId" || status != "" && !slices.Contains(statusSegments, "{"+tenant.Param+"}")):
			problems = append(problems, "routes.status must use the same city path parameter as routes.submit")
		}
	}
	submitSegments := strings.Split(submit, "/")
	for _, param := range paramPattern.FindAllString(status, -1) {
		if param != "{runId}" && !slices.Contains(submitSegments, param) {
			problems = append(problems, fmt.Sprintf("routes.status parameter %s must also appear in routes.submit", param))
		}
	}
	if feature.Review == nil && slices.Contains(fields, "review") {
		problems = append(problems, "review must be an object with review.maxAge")
	}
	if feature.Review != nil {
		if age, err := time.ParseDuration(feature.Review.MaxAge); err != nil || age <= 0 {
			problems = append(problems, "review.maxAge must be a positive duration")
		}
	}
	for _, decision := range []struct{ field, route string }{
		{"routes.apply", feature.Routes.Apply}, {"routes.discard", feature.Routes.Discard},
	} {
		if feature.Review == nil {
			if slices.Contains(fields, decision.field) {
				problems = append(problems, decision.field+" requires review")
			}
			continue
		}
		if decision.field == "routes.discard" && !slices.Contains(fields, decision.field) {
			continue
		}
		segments := strings.Split(decision.route, "/")
		if !validFlowRoute(decision.route) || !strings.HasPrefix(decision.route, "POST ") || !slices.Contains(segments, "{runId}") {
			problems = append(problems, decision.field+" must be a POST route containing {runId}")
		}
		if tenant := feature.Tenant; tenant != nil && tenant.From == "path" && !slices.Contains(segments, "{"+tenant.Param+"}") {
			problems = append(problems, decision.field+" must use the same city path parameter as routes.submit")
		}
	}
	return problems
}

func validFlowRoute(route string) (valid bool) {
	if !routePattern.MatchString(route) {
		return false
	}
	defer func() {
		if recover() != nil {
			valid = false
		}
	}()
	http.NewServeMux().HandleFunc(route, http.NotFound)
	return true
}
