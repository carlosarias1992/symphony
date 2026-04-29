// Package buganizer is the Buganizer adapter for tracker.Client.
// The actual auth, RPC stub, and status-name mapping are intentionally
// unimplemented and left for the user to fill in.
package buganizer

import (
	"context"
	"errors"

	"symphony/internal/tracker"
)

type Client struct{}

func New() *Client {
	return &Client{}
}

func (c *Client) FetchCandidates(ctx context.Context) ([]tracker.Issue, error) {
	return nil, errors.New("buganizer: FetchCandidates not implemented")
}

func (c *Client) FetchByStates(ctx context.Context, states []string) ([]tracker.Issue, error) {
	return nil, errors.New("buganizer: FetchByStates not implemented")
}

func (c *Client) FetchStatesByIDs(ctx context.Context, ids []string) ([]tracker.StateRef, error) {
	return nil, errors.New("buganizer: FetchStatesByIDs not implemented")
}

var _ tracker.Client = (*Client)(nil)
