// Package jwtauth verifies bearer JWTs against a remote JSON Web Key Set.
package jwtauth

import (
	"context"
	"errors"
	"fmt"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Tokens verifies JWT signatures and maps their claims to platform identities.
type Tokens struct {
	keys   keyfunc.Keyfunc
	parser *jwt.Parser
}

var _ platform.Tokens = (*Tokens)(nil)

type claims struct {
	jwt.RegisteredClaims
	Tenant string              `json:"tenant"`
	Roles  []string            `json:"roles"`
	Grants map[string][]string `json:"tenant_grants"`
}

// New configures verification for one JWKS endpoint, issuer and audience.
// The context controls the lifetime of the key refresh.
func New(ctx context.Context, endpoint string, issuer string, audience string) (*Tokens, error) {
	if endpoint == "" || issuer == "" || audience == "" {
		return nil, errors.New("JWKS endpoint, issuer and audience are required")
	}
	keys, err := keyfunc.NewDefaultCtx(ctx, []string{endpoint})
	if err != nil {
		return nil, fmt.Errorf("configure JWKS: %w", err)
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg(), jwt.SigningMethodES256.Alg()}),
		jwt.WithExpirationRequired(), jwt.WithIssuer(issuer), jwt.WithAudience(audience),
	)
	return &Tokens{keys: keys, parser: parser}, nil
}

// Verify authenticates the token and maps its sub, tenant, roles and tenant_grants claims.
func (tokens *Tokens) Verify(ctx context.Context, token string) (platform.Identity, error) {
	if err := ctx.Err(); err != nil {
		return platform.Identity{}, err
	}
	var verified claims
	if _, err := tokens.parser.ParseWithClaims(token, &verified, tokens.keys.KeyfuncCtx(ctx)); err != nil {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	if verified.Tenant == platform.EveryTenant {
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
	return platform.Identity{
		UserID: verified.Subject, Tenant: verified.Tenant, Roles: verified.Roles, Grants: verified.Grants,
	}, nil
}
