// Package agent defines the contract Symphony uses to drive any coding agent
// (Codex App Server, Gemini CLI, etc.). Spec: SPEC.md §10.
package agent

import (
	"context"
	"time"

	"symphony/internal/tracker"
)

// EventType enumerates streamed event categories. Spec: SPEC.md §10.4.
type EventType string

const (
	EventSessionStarted    EventType = "session_started"
	EventStartupFailed     EventType = "startup_failed"
	EventTurnStarted       EventType = "turn_started"
	EventTurnCompleted     EventType = "turn_completed"
	EventTurnFailed        EventType = "turn_failed"
	EventTurnCancelled     EventType = "turn_cancelled"
	EventTurnInputRequired EventType = "turn_input_required"
	EventNotification      EventType = "notification"
	EventOther             EventType = "other_message"
	EventMalformed         EventType = "malformed"
)

// TokenUsage is a snapshot of cumulative token counts for a session.
type TokenUsage struct {
	Input  int64
	Output int64
	Total  int64
}

// Event is the observable unit emitted by an agent session.
type Event struct {
	Type      EventType
	Timestamp time.Time
	Message   string
	Usage     *TokenUsage
	Err       error
}

// StartParams carries the inputs needed to start an agent session for one issue.
type StartParams struct {
	Issue         tracker.Issue
	WorkspacePath string
	Prompt        string
	Attempt       int
	// Resume requests that the runner continue the workspace's most recent
	// agent session (same thread/context) rather than starting fresh. The
	// orchestrator sets this to true for continuation runs after a clean
	// turn exit; false for first attempts and post-failure retries.
	Resume bool
}

// Session is one in-progress agent run.
type Session interface {
	Events() <-chan Event
	Continue(ctx context.Context, prompt string) error
	Stop() error
}

// Runner constructs Sessions. Implementations adapt a specific coding agent
// to Symphony's lifecycle.
type Runner interface {
	Start(ctx context.Context, p StartParams) (Session, error)
}
