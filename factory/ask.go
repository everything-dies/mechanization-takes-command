package factory

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// AskEndpoint forwards a request to an outside service without a store transaction.
type AskEndpoint[I, O any] struct {
	Name         string
	Route        string
	Roles        []string
	Status       int
	Allowance    *Allowance
	Flags        []string
	Tenant       TenantSource
	Permission   string
	Environments []platform.Environment
	RegionSwitch bool
	Bind         func(*I, *http.Request) error
	Validate     func(I) error
	Restrict     func(Flags, I) error
	Authorize    func(platform.Identity, I) error
	Ask          func(context.Context, I) (O, error)

	RequireMFA     bool
	MaxAuthAge     time.Duration
	DenyDelegated  bool
	DenyAgents     bool
	PartnerMaxSkew time.Duration
}

// Ask registers a forwarding route that does not acquire a database connection.
func Ask[I, O any](runtime *Runtime, service *Service, endpoint AskEndpoint[I, O]) error {
	if endpoint.Validate == nil || endpoint.Authorize == nil || endpoint.Ask == nil || endpoint.Route == "" {
		return errors.New("an ask endpoint needs a route, Validate, Authorize and Ask")
	}
	if err := endpoint.Tenant.check(endpoint.Roles, endpoint.Permission); err != nil {
		return err
	}
	if endpoint.Allowance != nil && (endpoint.Allowance.Rate <= 0 || endpoint.Allowance.Burst < 1) {
		return errors.New("allowance needs a rate above 0 and a burst of 1 or more")
	}
	if endpoint.Status == 0 {
		endpoint.Status = http.StatusOK
	}

	var limiter *Limiter
	if endpoint.Allowance != nil {
		limiter = runtime.Limiter(endpoint.Name, endpoint.Allowance.Rate, endpoint.Allowance.Burst)
	}
	return service.declare(featureMount{
		name: endpoint.Name, environments: endpoint.Environments, regionSwitch: endpoint.RegionSwitch,
		partnerAuth: endpoint.PartnerMaxSkew != 0, hasFlags: len(endpoint.Flags) > 0,
		mount: func(active *Service) error {
			return active.route(endpoint.Route, func(writer http.ResponseWriter, request *http.Request) {
				started := time.Now()
				ctx := runtime.metricContext(Trace(request.Context(), request), featureScope{name: endpoint.Name})
				writer.Header().Set(platform.TraceHeader, platform.TraceID(ctx))
				var caller platform.Identity
				status := func() int {
					tracedRequest := request.WithContext(ctx)
					if err := runtime.routeCallerWithAuth(writer, tracedRequest, endpoint.PartnerMaxSkew, 0, endpoint.Roles, endpoint.Tenant, endpoint.Permission, &caller, endpoint.Name); err != nil {
						return Fail(writer, err)
					}
					if caller.IsDelegated() || endpoint.DenyDelegated || endpoint.DenyAgents || endpoint.RequireMFA || endpoint.MaxAuthAge > 0 {
						if err := runtime.enforceAccess(ctx, caller, endpoint.Name, tracedRequest, endpoint.DenyAgents, endpoint.DenyDelegated, nil, false, false, endpoint.RequireMFA, endpoint.MaxAuthAge); err != nil {
							return Fail(writer, err)
						}
					}
					if limiter != nil {
						if err := limiter.Allow(caller); err != nil {
							return Fail(writer, err)
						}
					}
					var input I
					if tracedRequest.Method == http.MethodPost || tracedRequest.Method == http.MethodPut || tracedRequest.Method == http.MethodPatch {
						if _, err := Decode(tracedRequest, &input); err != nil {
							return Fail(writer, err)
						}
					}
					if endpoint.MaxAuthAge > 0 {
						if freshErr := runtime.recheckAuthFreshness(ctx, caller, endpoint.Name, tracedRequest, false, endpoint.MaxAuthAge); freshErr != nil {
							return Fail(writer, freshErr)
						}
					}

					if endpoint.Bind != nil {
						if err := endpoint.Bind(&input, tracedRequest); err != nil {
							return Fail(writer, err)
						}
					}
					if err := endpoint.Validate(input); err != nil {
						return Fail(writer, err)
					}
					if endpoint.Restrict != nil {
						if err := endpoint.Restrict(runtime.flags(ctx, caller.Tenant, endpoint.Flags), input); err != nil {
							return Fail(writer, err)
						}
					}
					if err := endpoint.Authorize(caller, input); err != nil {
						return Fail(writer, err)
					}
					output, err := endpoint.Ask(ctx, input)
					if err != nil {
						return Fail(writer, err)
					}
					Reply(writer, endpoint.Status, output)
					return endpoint.Status
				}()
				runtime.recordRequest(ctx, started, status)
				runtime.Log(ctx, endpoint.Name, caller.Tenant, status, map[string]any{"route": endpoint.Route, "caller": caller.UserID})
			})
		},
	}, endpoint.Route)
}
