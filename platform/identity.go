package platform

import (
	"context"
	"slices"
)

// Identity is the authenticated caller.
type Identity struct {
	UserID  string              `json:"userId"`
	Tenant  string              `json:"tenant,omitempty"`
	Roles   []string            `json:"roles"`
	Grants  map[string][]string `json:"grants,omitempty"`
	Partner string              `json:"partner,omitempty"`
	APIKey  string              `json:"apiKey,omitempty"`
}

// Has reports whether the caller has a role.
func (identity Identity) Has(role string) bool {
	for _, each := range identity.Roles {
		if each == role {
			return true
		}
	}
	return false
}

// Can reports whether the caller holds a grant for the tenant. A write grant also permits reads.
func (identity Identity) Can(tenant string, grant string) bool {
	if tenant == "" || grant == "" {
		return false
	}
	for _, scope := range []string{tenant, "*"} {
		grants := identity.Grants[scope]
		if slices.Contains(grants, grant) || (grant == "read" && slices.Contains(grants, "write")) {
			return true
		}
	}
	return false
}

// Tokens verifies bearer tokens and returns the authenticated identity.
type Tokens interface {
	Verify(ctx context.Context, token string) (Identity, error)
}
