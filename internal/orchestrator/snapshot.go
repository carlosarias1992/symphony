package orchestrator

import (
	"context"
	"time"
)

// Snapshot is a point-in-time view of orchestrator state suitable for
// dashboards or monitoring. Spec: SPEC.md §13.3.
type Snapshot struct {
	Timestamp time.Time          `json:"timestamp"`
	Running   []RunningSnapshot  `json:"running"`
	Retrying  []RetrySnapshot    `json:"retrying"`
}

type RunningSnapshot struct {
	IssueID         string    `json:"issue_id"`
	IssueIdentifier string    `json:"issue_identifier"`
	State           string    `json:"state"`
	Attempt         int       `json:"attempt"`
	StartedAt       time.Time `json:"started_at"`
	LastActivity    time.Time `json:"last_activity"`
}

type RetrySnapshot struct {
	IssueID         string `json:"issue_id"`
	IssueIdentifier string `json:"issue_identifier"`
	Attempt         int    `json:"attempt"`
	IsContinuation  bool   `json:"is_continuation"`
	LastError       string `json:"last_error,omitempty"`
}

type snapshotRequest struct {
	reply chan Snapshot
}

type subscribeRequest struct {
	ch  chan Snapshot
	ctx context.Context
}

type subscriberEntry struct {
	ch  chan Snapshot
	ctx context.Context
}

// Subscribe returns a channel that receives a Snapshot every time
// orchestrator state changes (plus an immediate one on subscribe).
// The channel is closed when ctx is canceled. Slow subscribers drop
// snapshots — buffer size 4, latest-wins semantics.
func (o *Orchestrator) Subscribe(ctx context.Context) <-chan Snapshot {
	ch := make(chan Snapshot, 4)
	select {
	case o.subscribeReq <- subscribeRequest{ch: ch, ctx: ctx}:
	case <-ctx.Done():
		close(ch)
	}
	return ch
}

// addSubscriber runs on the Run goroutine. Pushes initial snapshot.
func (o *Orchestrator) addSubscriber(req subscribeRequest) {
	o.subscribers = append(o.subscribers, &subscriberEntry{ch: req.ch, ctx: req.ctx})
	initial := o.captureSnapshot()
	select {
	case req.ch <- initial:
	default:
	}
}

// broadcast pushes a fresh snapshot to all live subscribers and prunes any
// whose ctx is done. Runs on the Run goroutine after every state-changing
// loop iteration.
func (o *Orchestrator) broadcast() {
	if len(o.subscribers) == 0 {
		return
	}
	snap := o.captureSnapshot()
	alive := o.subscribers[:0]
	for _, s := range o.subscribers {
		if s.ctx.Err() != nil {
			close(s.ch)
			continue
		}
		select {
		case s.ch <- snap:
		default:
		}
		alive = append(alive, s)
	}
	o.subscribers = alive
}

func (o *Orchestrator) closeSubscribers() {
	for _, s := range o.subscribers {
		close(s.ch)
	}
	o.subscribers = nil
}

// Snapshot returns a point-in-time view. Safe to call from any goroutine;
// the request is serialized through the Run goroutine.
func (o *Orchestrator) Snapshot(ctx context.Context) (Snapshot, error) {
	req := snapshotRequest{reply: make(chan Snapshot, 1)}
	select {
	case o.snapshotReq <- req:
	case <-ctx.Done():
		return Snapshot{}, ctx.Err()
	}
	select {
	case snap := <-req.reply:
		return snap, nil
	case <-ctx.Done():
		return Snapshot{}, ctx.Err()
	}
}

func (o *Orchestrator) captureSnapshot() Snapshot {
	now := time.Now()
	out := Snapshot{Timestamp: now}
	for _, e := range o.running {
		out.Running = append(out.Running, RunningSnapshot{
			IssueID:         e.Issue.ID,
			IssueIdentifier: e.Issue.Identifier,
			State:           e.Issue.State,
			Attempt:         e.Attempt,
			StartedAt:       e.StartedAt,
			LastActivity:    e.lastActivity(),
		})
	}
	for _, r := range o.retries {
		var errStr string
		if r.LastError != nil {
			errStr = r.LastError.Error()
		}
		out.Retrying = append(out.Retrying, RetrySnapshot{
			IssueID:         r.IssueID,
			IssueIdentifier: r.Identifier,
			Attempt:         r.Attempt,
			IsContinuation:  r.IsContinuation,
			LastError:       errStr,
		})
	}
	return out
}
