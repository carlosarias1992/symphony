// Package tracker defines the issue tracker contract Symphony orchestrates
// against. Implementations live in subpackages (e.g. buganizer).
package tracker

import (
	"context"
	"time"
)

// Issue is the normalized issue model. Spec: SPEC.md §4.1.1.
type Issue struct {
	ID          string
	Identifier  string
	Title       string
	Description string
	Priority    *int
	State       string
	Labels      []string
	BlockedBy   []Blocker
	BranchName  string
	URL         string
	CreatedAt   *time.Time
	UpdatedAt   *time.Time
}

type Blocker struct {
	ID         string
	Identifier string
	State      string
}

type StateRef struct {
	ID    string
	State string
}

// Client is the tracker contract. Spec: SPEC.md §11.1.
type Client interface {
	FetchCandidates(ctx context.Context) ([]Issue, error)
	FetchByStates(ctx context.Context, states []string) ([]Issue, error)
	FetchStatesByIDs(ctx context.Context, ids []string) ([]StateRef, error)
}
