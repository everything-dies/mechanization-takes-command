package factory

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// TenantSource selects the city scope of an HTTP route. The zero value uses the token.
type TenantSource struct {
	From  string
	Param string
}

// Regional bookkeeping needs a database scope that city ingress cannot select.
const regionalTenant = platform.RegionalTenant

type featureScope struct {
	name        string
	regional    bool
	everyTenant bool
	shared      []string
	readOnly    bool
	scan        int
	isolation   platform.Isolation
	retries     int
}

type featureScopeKey struct{}

func (scope featureScope) context(ctx context.Context) context.Context {
	return context.WithValue(ctx, featureScopeKey{}, scope)
}

func (scope featureScope) storageTenant(tenant string) string {
	if scope.regional && tenant == "" {
		return regionalTenant
	}
	return tenant
}

func (source TenantSource) check(roles []string, permission string) error {
	switch source.From {
	case "", "token", "partner":
	case "path":
		if source.Param == "" || permission == "" {
			return errors.New("a path tenant needs a parameter and permission")
		}
	case "none":
		if len(roles) == 0 || slices.ContainsFunc(roles, func(role string) bool { return strings.TrimSpace(role) == "" }) {
			return errors.New("a regional route needs a global role")
		}
		if permission != "" {
			return errors.New("a regional route cannot require a city permission")
		}
	default:
		return fmt.Errorf("unsupported route tenant source %q", source.From)
	}
	switch permission {
	case "", "read", "write":
		return nil
	default:
		return fmt.Errorf("unknown tenant permission %q", permission)
	}
}

func (runtime *Runtime) routeCallerWithAuth(writer http.ResponseWriter, request *http.Request, partnerMaxSkew time.Duration, maxBytes int64,
	roles []string, source TenantSource, permission string, caller *platform.Identity) error {
	return runtime.routeCallerWithContext(request.Context(), writer, request, partnerMaxSkew, maxBytes, roles, source, permission, caller)
}

func (runtime *Runtime) routeCallerWithContext(ctx context.Context, writer http.ResponseWriter, request *http.Request, partnerMaxSkew time.Duration, maxBytes int64,
	roles []string, source TenantSource, permission string, caller *platform.Identity) error {
	if partnerMaxSkew == 0 {
		identity, err := runtime.identify(ctx, request)
		if err != nil {
			return err
		}
		return runtime.scopeCallerWithContext(ctx, request, roles, source, permission, caller, identity, false)
	}
	identity, err := runtime.identifyPartnerWithContext(ctx, writer, request, partnerMaxSkew, maxBytes)
	if err != nil {
		return err
	}
	return runtime.scopeCallerWithContext(ctx, request, roles, source, permission, caller, identity, true)
}

func (runtime *Runtime) routeCaller(request *http.Request, roles []string, source TenantSource, permission string, caller *platform.Identity) error {
	ctx := request.Context()
	identity, err := runtime.identify(ctx, request)
	if err != nil {
		return err
	}
	return runtime.scopeCallerWithContext(ctx, request, roles, source, permission, caller, identity, false)
}

func (runtime *Runtime) scopeCallerWithContext(ctx context.Context, request *http.Request, roles []string, source TenantSource, permission string,
	caller *platform.Identity, identity platform.Identity, signedPartner bool) error {
	*caller = identity
	if err := Require(identity, roles); err != nil {
		return err
	}

	switch source.From {
	case "none":
		caller.Tenant = ""
		return nil
	case "path":
		caller.Tenant = request.PathValue(source.Param)
	case "partner":
		if signedPartner {
			break
		}
		caller.Tenant = ""
		if caller.Partner == "" || runtime.Deps.Partners == nil {
			return Forbidden("a registered partner is required")
		}
		partner, found, err := runtime.Deps.Partners.Lookup(ctx, caller.Partner)
		if err != nil {
			return err
		}
		if !found || !partner.Active {
			return Forbidden("a registered partner is required")
		}
		caller.Tenant, caller.Grants = partner.Tenant, partner.Grants
	}
	if !validTenant(caller.Tenant) {
		if source.From == "path" {
			return platform.FieldError{Field: source.Param, Message: "must identify a city"}
		}
		return errReservedTenant
	}
	if permission != "" && !caller.Can(caller.Tenant, permission) {
		return Forbidden("this caller lacks the permission for this city")
	}
	return nil
}
