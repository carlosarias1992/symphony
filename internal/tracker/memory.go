package tracker

import (
	"context"
	"sync"
)

// MemoryClient is an in-memory Client for development and tests.
type MemoryClient struct {
	mu             sync.Mutex
	issues         []Issue
	activeStates   []string
	terminalStates []string
}

func NewMemoryClient(active, terminal []string, seed []Issue) *MemoryClient {
	return &MemoryClient{
		activeStates:   active,
		terminalStates: terminal,
		issues:         append([]Issue(nil), seed...),
	}
}

func (c *MemoryClient) FetchCandidates(ctx context.Context) ([]Issue, error) {
	return c.fetchByStates(c.activeStates), nil
}

func (c *MemoryClient) FetchByStates(ctx context.Context, states []string) ([]Issue, error) {
	return c.fetchByStates(states), nil
}

func (c *MemoryClient) FetchStatesByIDs(ctx context.Context, ids []string) ([]StateRef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	want := make(map[string]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	out := make([]StateRef, 0, len(ids))
	for _, iss := range c.issues {
		if want[iss.ID] {
			out = append(out, StateRef{ID: iss.ID, State: iss.State})
		}
	}
	return out, nil
}

// SetState transitions the issue with the given identifier to a new state.
// Useful for simulating tracker state changes in dev/tests.
func (c *MemoryClient) SetState(identifier, state string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.issues {
		if c.issues[i].Identifier == identifier {
			c.issues[i].State = state
			return
		}
	}
}

func (c *MemoryClient) fetchByStates(states []string) []Issue {
	c.mu.Lock()
	defer c.mu.Unlock()
	set := make(map[string]bool, len(states))
	for _, s := range states {
		set[s] = true
	}
	var out []Issue
	for _, iss := range c.issues {
		if set[iss.State] {
			out = append(out, iss)
		}
	}
	return out
}

var _ Client = (*MemoryClient)(nil)
