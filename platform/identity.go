package platform

import (
	"context"
	"slices"
)

// Identity is the authenticated caller.
type Identity struct {
	AgentID string              `json:"agentId,omitempty"`
	OwnerID string              `json:"ownerId,omitempty"`
	UserID  string              `json:"userId"`
	Tenant  string              `json:"tenant,omitempty"`
	Roles   []string            `json:"roles"`
	Grants  map[string][]string `json:"grants,omitempty"`
	Partner string              `json:"partner,omitempty"`
	APIKey  string              `json:"apiKey,omitempty"`
}

// IsAgent reports whether the caller is an agent.
func (identity Identity) IsAgent() bool { return identity.AgentID != "" }

// Principal returns the caller's principal identifier.
func (identity Identity) Principal() string {
	if identity.AgentID != "" {
		return "agent:" + identity.AgentID
	}
	if identity.Partner != "" {
		return identity.Partner
	}
	return identity.UserID
}

// AgentCredentials is the live authorization scope for an agent.
type AgentCredentials struct {
	ID       string
	OwnerID  string
	Tenant   string
	Roles    []string
	Grants   map[string][]string
	Features []string
	Active   bool
}

// Agents resolves the current credentials of an agent.
type Agents interface {
	Lookup(ctx context.Context, agentID string) (AgentCredentials, bool, error)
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
	if tenant == "" || tenant == EveryTenant || (grant != "read" && grant != "write") {
		return false
	}
	grants := identity.Grants[tenant]
	return slices.Contains(grants, grant) || (grant == "read" && slices.Contains(grants, "write"))
}

// Tokens verifies bearer tokens and returns the authenticated identity.
type Tokens interface {
	Verify(ctx context.Context, token string) (Identity, error)
}
