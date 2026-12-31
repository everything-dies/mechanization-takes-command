// Package jwtauth verifies bearer JWTs against a remote JSON Web Key Set.
package jwtauth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// Tokens verifies JWT signatures and maps their claims to platform identities.
type Tokens struct {
	keys         keyfunc.Keyfunc
	parser       *jwt.Parser
	agentIssuers []string
}

var _ platform.Tokens = (*Tokens)(nil)

type claims struct {
	jwt.RegisteredClaims
	SessionID   string              `json:"sid"`
	AuthMethods []string            `json:"amr"`
	AuthTime    *jwt.NumericDate    `json:"auth_time"`
	AgentID     string              `json:"agent_id"`
	TokenUse    string              `json:"token_use"`
	Tenant      string              `json:"tenant"`
	Roles       []string            `json:"roles"`
	Grants      map[string][]string `json:"tenant_grants"`
}

type refreshFailureKey struct{}

// New configures verification for one JWKS endpoint, issuer and audience.
// The context controls the lifetime of the key refresh.
func New(ctx context.Context, endpoint string, issuer string, audience string) (_ *Tokens, err error) {
	if endpoint == "" || issuer == "" || audience == "" {
		return nil, errors.New("JWKS endpoint, issuer and audience are required")
	}
	refreshContext, stopRefresh := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			stopRefresh()
		}
	}()
	ignoreInitialFailure := false
	remote, err := keyfunc.NewDefaultOverrideCtx(refreshContext, []string{endpoint}, keyfunc.Override{
		NoErrorReturnFirstHTTPReq: &ignoreInitialFailure,
		RefreshErrorHandlerFunc: func(string) func(context.Context, error) {
			return func(ctx context.Context, err error) {
				// The storage reports a failed refresh as a missing key after calling this handler.
				if failed, ok := ctx.Value(refreshFailureKey{}).(*bool); ok {
					*failed = true
				} else {
					slog.ErrorContext(ctx, "JWKS refresh failed", "error", err)
				}
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("configure JWKS: %w: %w", platform.ErrUnavailable, err)
	}
	keys, err := keyfunc.New(keyfunc.Options{Ctx: ctx, Storage: remote.Storage(), UseWhitelist: []jwkset.USE{jwkset.UseSig}})
	if err != nil {
		return nil, fmt.Errorf("configure signing keys: %w", err)
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg(), jwt.SigningMethodES256.Alg()}),
		jwt.WithExpirationRequired(), jwt.WithIssuer(issuer), jwt.WithAudience(audience),
	)
	return &Tokens{keys: keys, parser: parser}, nil
}

// SetAgentIssuers restricts agent tokens to the listed verified issuers.
func (tokens *Tokens) SetAgentIssuers(issuers []string) { tokens.agentIssuers = slices.Clone(issuers) }

// Verify authenticates the token and maps its sub, tenant, roles and tenant_grants claims.
func (tokens *Tokens) Verify(ctx context.Context, token string) (platform.Identity, error) {
	if ctx.Err() != nil {
		return platform.Identity{}, platform.ErrUnavailable
	}
	var verified claims
	var refreshFailed bool
	lookup := tokens.keys.KeyfuncCtx(context.WithValue(ctx, refreshFailureKey{}, &refreshFailed))
	_, err := tokens.parser.ParseWithClaims(token, &verified, lookup)
	if ctx.Err() != nil || refreshFailed {
		return platform.Identity{}, platform.ErrUnavailable
	}
	if err != nil {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	if strings.TrimSpace(verified.Subject) == "" || verified.Tenant == platform.EveryTenant {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	agentID := strings.TrimSpace(verified.AgentID)
	if (agentID != "" && verified.TokenUse != "agent") || (verified.TokenUse == "agent" && agentID == "") {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	if agentID != "" && len(tokens.agentIssuers) > 0 && !slices.Contains(tokens.agentIssuers, verified.Issuer) {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	for tenant, grants := range verified.Grants {
		if tenant == "" || tenant == platform.EveryTenant {
			return platform.Identity{}, platform.ErrUnauthenticated
		}
		for _, grant := range grants {
			if grant != "read" && grant != "write" {
				return platform.Identity{}, platform.ErrUnauthenticated
			}
		}
	}
	identity := platform.Identity{
		SessionID: strings.TrimSpace(verified.SessionID),
		AgentID:   agentID, UserID: verified.Subject, Tenant: verified.Tenant, Roles: verified.Roles, Grants: verified.Grants,
	}
	if len(verified.AuthMethods) > 0 {
		identity.AuthMethods = slices.Clone(verified.AuthMethods)
	}
	if verified.AuthTime != nil {
		identity.AuthTime = verified.AuthTime.UTC()
	}
	return identity, nil
}
