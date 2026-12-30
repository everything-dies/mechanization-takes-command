package fake

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// Agents holds live agent credentials.
type Agents struct {
	mutex   sync.RWMutex
	entries map[string]platform.AgentCredentials
}

func copyAgent(agent platform.AgentCredentials) platform.AgentCredentials {
	agent.Roles = slices.Clone(agent.Roles)
	agent.Features = slices.Clone(agent.Features)
	agent.Grants = maps.Clone(agent.Grants)
	for tenant, grants := range agent.Grants {
		agent.Grants[tenant] = slices.Clone(grants)
	}
	return agent
}

// NewAgents creates a registry with the supplied credentials.
func NewAgents(entries ...platform.AgentCredentials) *Agents {
	agents := &Agents{entries: make(map[string]platform.AgentCredentials, len(entries))}
	for _, entry := range entries {
		agents.entries[entry.ID] = copyAgent(entry)
	}
	return agents
}

// Lookup returns an independent copy of the current credentials.
func (agents *Agents) Lookup(ctx context.Context, agentID string) (platform.AgentCredentials, bool, error) {
	if err := ctx.Err(); err != nil {
		return platform.AgentCredentials{}, false, err
	}
	agents.mutex.RLock()
	defer agents.mutex.RUnlock()
	agent, found := agents.entries[agentID]
	return copyAgent(agent), found, nil
}

// Revoke disables an existing agent.
func (agents *Agents) Revoke(agentID string) { agents.setActive(agentID, false) }

// Restore enables an existing agent.
func (agents *Agents) Restore(agentID string) { agents.setActive(agentID, true) }

func (agents *Agents) setActive(agentID string, active bool) {
	agents.mutex.Lock()
	defer agents.mutex.Unlock()
	if agent, found := agents.entries[agentID]; found {
		agent.Active = active
		agents.entries[agentID] = agent
	}
}
