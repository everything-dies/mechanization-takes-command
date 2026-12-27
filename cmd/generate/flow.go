package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

type FlowRoutes struct {
	Submit  string `json:"submit"`
	Status  string `json:"status"`
	Apply   string `json:"apply"`
	Discard string `json:"discard"`
}

type FlowReview struct {
	MaxAge string `json:"maxAge"`
}

type FlowCompletion struct {
	Mode string `json:"mode"`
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

func (feature *Feature) flowProblems(fields []string) []string {
	var problems []string
	add := func(message string) { problems = append(problems, message) }
	if feature.Completion.Mode != "poll" {
		add(fmt.Sprintf("unsupported flow completion.mode %q: only poll is supported", feature.Completion.Mode))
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
	return append(problems, feature.flowRouteProblems(fields)...)
}

func (feature *Feature) flowRouteProblems(fields []string) []string {
	var problems []string
	submit, status := feature.Routes.Submit, feature.Routes.Status
	if !validFlowRoute(submit) || strings.HasPrefix(submit, "GET ") {
		problems = append(problems, "routes.submit must be a write route")
	}
	statusSegments := strings.Split(status, "/")
	if !validFlowRoute(status) || !strings.HasPrefix(status, "GET ") || !slices.Contains(statusSegments, "{runId}") {
		problems = append(problems, "routes.status must be a GET route containing {runId}")
	}
	if tenant := feature.Tenant; tenant != nil {
		switch {
		case tenant.From == "none":
			problems = append(problems, `a flow requires a city: tenant.from cannot be "none"`)
		case tenant.From == "path" && (tenant.Param == "runId" || !slices.Contains(statusSegments, "{"+tenant.Param+"}")):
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
