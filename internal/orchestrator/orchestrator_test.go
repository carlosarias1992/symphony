package orchestrator

import (
	"context"
	"sync"
	"testing"
	"time"

	"symphony/internal/agent"
	"symphony/internal/config"
	"symphony/internal/tracker"
	"symphony/internal/workspace"
)

// recordingRunner records every Start call for assertions and returns a
// session that completes immediately with EventTurnCompleted.
type recordingRunner struct {
	mu     sync.Mutex
	starts []agent.StartParams
}

func (r *recordingRunner) Start(_ context.Context, p agent.StartParams) (agent.Session, error) {
	r.mu.Lock()
	r.starts = append(r.starts, p)
	r.mu.Unlock()

	events := make(chan agent.Event, 4)
	go func() {
		defer close(events)
		events <- agent.Event{Type: agent.EventTurnCompleted, Timestamp: time.Now()}
	}()
	return &fakeSession{events: events}, nil
}

func (r *recordingRunner) Started() []agent.StartParams {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]agent.StartParams, len(r.starts))
	copy(out, r.starts)
	return out
}

type fakeSession struct{ events chan agent.Event }

func (s *fakeSession) Events() <-chan agent.Event                  { return s.events }
func (s *fakeSession) Continue(_ context.Context, _ string) error  { return nil }
func (s *fakeSession) Stop() error                                 { return nil }

func newTestOrchestrator(t *testing.T, seed []tracker.Issue) (*Orchestrator, *recordingRunner) {
	t.Helper()
	cfg, err := config.Load([]byte(`tracker:
  kind: memory
polling:
  interval_ms: 50
agent:
  max_concurrent_agents: 3
runner:
  stall_timeout_ms: -1
`))
	if err != nil {
		t.Fatalf("config load: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config validate: %v", err)
	}

	trk := tracker.NewMemoryClient(cfg.Tracker.ActiveStates, cfg.Tracker.TerminalStates, seed)
	runner := &recordingRunner{}
	mgr := workspace.New(t.TempDir(), workspace.Hooks{}, time.Second)
	return New(cfg, trk, runner, mgr, "", ""), runner
}

func TestDispatchesEligible(t *testing.T) {
	seed := []tracker.Issue{
		{ID: "1", Identifier: "A-1", Title: "task 1", State: "Todo"},
		{ID: "2", Identifier: "A-2", Title: "task 2", State: "Todo"},
	}
	orch, runner := newTestOrchestrator(t, seed)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = orch.Run(ctx)

	starts := runner.Started()
	seen := map[string]bool{}
	for _, s := range starts {
		seen[s.Issue.Identifier] = true
	}
	if !seen["A-1"] {
		t.Error("expected A-1 dispatched")
	}
	if !seen["A-2"] {
		t.Error("expected A-2 dispatched")
	}
}

func TestBlockerSkipsTodo(t *testing.T) {
	seed := []tracker.Issue{
		{ID: "1", Identifier: "A-1", Title: "blocker", State: "Todo"},
		{ID: "2", Identifier: "A-2", Title: "blocked", State: "Todo",
			BlockedBy: []tracker.Blocker{{ID: "1", State: "Todo"}}},
	}
	orch, runner := newTestOrchestrator(t, seed)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = orch.Run(ctx)

	seen := map[string]bool{}
	for _, s := range runner.Started() {
		seen[s.Issue.Identifier] = true
	}
	if !seen["A-1"] {
		t.Error("A-1 should be dispatched")
	}
	if seen["A-2"] {
		t.Error("A-2 should NOT be dispatched (blocker is non-terminal)")
	}
}

func TestBlockerTerminalAllowsTodo(t *testing.T) {
	seed := []tracker.Issue{
		{ID: "2", Identifier: "A-2", Title: "unblocked", State: "Todo",
			BlockedBy: []tracker.Blocker{{ID: "1", State: "Done"}}},
	}
	orch, runner := newTestOrchestrator(t, seed)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = orch.Run(ctx)

	seen := map[string]bool{}
	for _, s := range runner.Started() {
		seen[s.Issue.Identifier] = true
	}
	if !seen["A-2"] {
		t.Error("A-2 should be dispatched (blocker is terminal)")
	}
}

func TestContinuationUsesResume(t *testing.T) {
	seed := []tracker.Issue{
		{ID: "1", Identifier: "A-1", Title: "task", State: "Todo"},
	}
	orch, runner := newTestOrchestrator(t, seed)

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	_ = orch.Run(ctx)

	starts := runner.Started()
	if len(starts) < 2 {
		t.Fatalf("expected >=2 starts (initial + continuation), got %d", len(starts))
	}
	if starts[0].Resume {
		t.Error("first dispatch should have Resume=false")
	}
	if !starts[1].Resume {
		t.Error("continuation should have Resume=true")
	}
	if starts[1].Attempt != 1 {
		t.Errorf("continuation attempt: got %d, want 1", starts[1].Attempt)
	}
}

func TestConcurrencyCap(t *testing.T) {
	// Build five Todo issues; cap is 3. Use a stalling runner so we can
	// observe live concurrency.
	seed := []tracker.Issue{
		{ID: "1", Identifier: "A-1", Title: "1", State: "Todo"},
		{ID: "2", Identifier: "A-2", Title: "2", State: "Todo"},
		{ID: "3", Identifier: "A-3", Title: "3", State: "Todo"},
		{ID: "4", Identifier: "A-4", Title: "4", State: "Todo"},
		{ID: "5", Identifier: "A-5", Title: "5", State: "Todo"},
	}
	cfg, _ := config.Load([]byte(`tracker:
  kind: memory
polling:
  interval_ms: 50
agent:
  max_concurrent_agents: 3
runner:
  stall_timeout_ms: -1
`))
	trk := tracker.NewMemoryClient(cfg.Tracker.ActiveStates, cfg.Tracker.TerminalStates, seed)
	runner := &stallingRunner{}
	mgr := workspace.New(t.TempDir(), workspace.Hooks{}, time.Second)
	orch := New(cfg, trk, runner, mgr, "", "")

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		_ = orch.Run(ctx)
	}()

	// Wait for orchestrator to dispatch up to its cap; sample concurrency.
	time.Sleep(150 * time.Millisecond)
	if got := runner.Active(); got > 3 {
		t.Errorf("concurrent dispatch exceeded cap: got %d, want <=3", got)
	}
	if got := runner.Active(); got < 1 {
		t.Errorf("expected at least 1 active, got %d", got)
	}
}

// stallingRunner returns sessions that never emit a turn-completed event,
// pinning a slot until the session's context is canceled.
type stallingRunner struct {
	mu     sync.Mutex
	active int
}

func (r *stallingRunner) Start(ctx context.Context, _ agent.StartParams) (agent.Session, error) {
	r.mu.Lock()
	r.active++
	r.mu.Unlock()

	events := make(chan agent.Event)
	go func() {
		defer close(events)
		<-ctx.Done()
		r.mu.Lock()
		r.active--
		r.mu.Unlock()
	}()
	return &fakeSession{events: events}, nil
}

func (r *stallingRunner) Active() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.active
}
