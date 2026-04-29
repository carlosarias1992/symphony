// Package orchestrator owns Symphony's poll loop, dispatch, retries, and
// reconciliation. Spec: SPEC.md §7, §8.
//
// All scheduling state lives on the Orchestrator struct and is mutated only
// from the Run goroutine. Workers run in their own goroutines and report
// outcomes via the results channel; retry timers signal via the retried
// channel. No mutex needed for internal state.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"symphony/internal/agent"
	"symphony/internal/config"
	"symphony/internal/prompt"
	"symphony/internal/tracker"
	"symphony/internal/workflow"
	"symphony/internal/workspace"
)

type Orchestrator struct {
	cfg            *config.Config
	tracker        tracker.Client
	runner         agent.Runner
	ws             *workspace.Manager
	promptTemplate string

	workflowPath    string
	lastWorkflowMod time.Time
	ticker          *time.Ticker
	pollInterval    time.Duration

	running map[string]*runningEntry
	claimed map[string]bool
	retries map[string]*retryEntry

	results      chan workerResult
	retried      chan string
	snapshotReq  chan snapshotRequest
	subscribeReq chan subscribeRequest
	subscribers  []*subscriberEntry
}

type runningEntry struct {
	Issue              tracker.Issue
	StartedAt          time.Time
	Attempt            int
	Cancel             context.CancelFunc
	CanceledByTerminal bool

	lastEventNS atomic.Int64
}

func (e *runningEntry) markEvent() {
	e.lastEventNS.Store(time.Now().UnixNano())
}

func (e *runningEntry) lastActivity() time.Time {
	ns := e.lastEventNS.Load()
	if ns == 0 {
		return e.StartedAt
	}
	return time.Unix(0, ns)
}

type retryEntry struct {
	IssueID        string
	Identifier     string
	Attempt        int
	Timer          *time.Timer
	LastError      error
	IsContinuation bool
}

type workerResult struct {
	IssueID    string
	Identifier string
	Attempt    int
	Err        error
	Duration   time.Duration
}

func New(cfg *config.Config, tr tracker.Client, runner agent.Runner, ws *workspace.Manager, promptTemplate, workflowPath string) *Orchestrator {
	var initialMod time.Time
	if info, err := os.Stat(workflowPath); err == nil {
		initialMod = info.ModTime()
	}
	return &Orchestrator{
		cfg:             cfg,
		tracker:         tr,
		runner:          runner,
		ws:              ws,
		promptTemplate:  promptTemplate,
		workflowPath:    workflowPath,
		lastWorkflowMod: initialMod,
		running:         map[string]*runningEntry{},
		claimed:         map[string]bool{},
		retries:         map[string]*retryEntry{},
		results:         make(chan workerResult, 64),
		retried:         make(chan string, 64),
		snapshotReq:     make(chan snapshotRequest, 8),
		subscribeReq:    make(chan subscribeRequest, 8),
	}
}

func (o *Orchestrator) Run(ctx context.Context) error {
	slog.Info("orchestrator starting",
		"poll", o.cfg.PollInterval(),
		"max_concurrent", o.cfg.Agent.MaxConcurrent)

	o.startupCleanup(ctx)
	o.tick(ctx)

	o.pollInterval = o.cfg.PollInterval()
	o.ticker = time.NewTicker(o.pollInterval)
	defer o.ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("orchestrator shutting down")
			o.closeSubscribers()
			o.shutdown()
			o.drainResults()
			return ctx.Err()
		case <-o.ticker.C:
			o.tick(ctx)
		case res := <-o.results:
			o.handleResult(ctx, res)
		case id := <-o.retried:
			o.handleRetry(ctx, id)
		case req := <-o.snapshotReq:
			req.reply <- o.captureSnapshot()
			continue
		case req := <-o.subscribeReq:
			o.addSubscriber(req)
			continue
		}
		o.broadcast()
	}
}

func (o *Orchestrator) shutdown() {
	for _, entry := range o.running {
		entry.Cancel()
	}
	for _, ret := range o.retries {
		if ret.Timer != nil {
			ret.Timer.Stop()
		}
	}
}

// maybeReload re-reads WORKFLOW.md if its mtime advanced and swaps in the
// new config + prompt template. Hook scripts and workspace root keep their
// startup values (changes there require a restart). Spec: §6.2.
func (o *Orchestrator) maybeReload() {
	if o.workflowPath == "" {
		return
	}
	info, err := os.Stat(o.workflowPath)
	if err != nil {
		return
	}
	if !info.ModTime().After(o.lastWorkflowMod) {
		return
	}

	yamlBytes, prompt, err := workflow.Load(o.workflowPath)
	if err != nil {
		slog.Warn("workflow reload: load failed", "err", err)
		return
	}
	cfg, err := config.Load(yamlBytes)
	if err != nil {
		slog.Warn("workflow reload: parse failed", "err", err)
		return
	}
	if err := cfg.Validate(); err != nil {
		slog.Warn("workflow reload: validation failed; keeping previous", "err", err)
		return
	}

	o.cfg = cfg
	o.promptTemplate = prompt
	o.lastWorkflowMod = info.ModTime()

	if newInterval := cfg.PollInterval(); newInterval != o.pollInterval && o.ticker != nil {
		o.ticker.Reset(newInterval)
		o.pollInterval = newInterval
	}

	slog.Info("workflow reloaded",
		"poll", cfg.PollInterval(),
		"max_concurrent", cfg.Agent.MaxConcurrent,
		"prompt_template_bytes", len(prompt))
}

// startupCleanup removes workspaces for issues already in terminal states.
// Failures are logged and ignored — startup proceeds. Spec: §8.6.
func (o *Orchestrator) startupCleanup(ctx context.Context) {
	issues, err := o.tracker.FetchByStates(ctx, o.cfg.Tracker.TerminalStates)
	if err != nil {
		slog.Warn("startup terminal-cleanup fetch failed", "err", err)
		return
	}
	for _, iss := range issues {
		if err := o.ws.Remove(ctx, iss.Identifier); err != nil {
			slog.Warn("startup cleanup failed",
				"issue_identifier", iss.Identifier, "err", err)
		}
	}
	if len(issues) > 0 {
		slog.Info("startup cleanup processed", "terminal_issue_count", len(issues))
	}
}

// drainResults waits briefly for in-flight workers to report so shutdown
// logs reflect their final outcomes. Runs after shutdown(), so workers
// already received cancel signals.
func (o *Orchestrator) drainResults() {
	deadline := time.Now().Add(3 * time.Second)
	bg := context.Background()
	for len(o.running) > 0 && time.Now().Before(deadline) {
		select {
		case res := <-o.results:
			o.handleResult(bg, res)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (o *Orchestrator) tick(ctx context.Context) {
	o.maybeReload()
	o.reconcile(ctx)

	if err := o.cfg.Validate(); err != nil {
		slog.Warn("config invalid; skipping dispatch", "err", err)
		return
	}

	candidates, err := o.tracker.FetchCandidates(ctx)
	if err != nil {
		slog.Warn("fetch candidates failed", "err", err)
		return
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		ap, bp := priorityKey(a.Priority), priorityKey(b.Priority)
		if ap != bp {
			return ap < bp
		}
		at, bt := timeKey(a.CreatedAt), timeKey(b.CreatedAt)
		if !at.Equal(bt) {
			return at.Before(bt)
		}
		return a.Identifier < b.Identifier
	})

	for _, iss := range candidates {
		if !o.eligible(iss, false) {
			continue
		}
		if !o.hasSlot(iss.State) {
			break
		}
		o.dispatch(ctx, iss, 0, false)
	}
}

func (o *Orchestrator) reconcile(ctx context.Context) {
	if len(o.running) == 0 {
		return
	}

	stallTimeout := time.Duration(o.cfg.Runner.StallTimeoutMS) * time.Millisecond
	if stallTimeout > 0 {
		now := time.Now()
		for _, entry := range o.running {
			elapsed := now.Sub(entry.lastActivity())
			if elapsed > stallTimeout {
				slog.Warn("worker stalled; canceling",
					"issue_identifier", entry.Issue.Identifier,
					"elapsed", elapsed.Round(time.Second))
				entry.Cancel()
			}
		}
	}

	ids := make([]string, 0, len(o.running))
	for id := range o.running {
		ids = append(ids, id)
	}
	refs, err := o.tracker.FetchStatesByIDs(ctx, ids)
	if err != nil {
		slog.Warn("state-refresh failed", "err", err)
		return
	}
	terminal := setOf(o.cfg.Tracker.TerminalStates)
	active := setOf(o.cfg.Tracker.ActiveStates)
	for _, r := range refs {
		entry, ok := o.running[r.ID]
		if !ok {
			continue
		}
		switch {
		case terminal[r.State]:
			slog.Info("issue reached terminal state; canceling",
				"issue_identifier", entry.Issue.Identifier, "state", r.State)
			entry.CanceledByTerminal = true
			entry.Cancel()
		case active[r.State]:
			entry.Issue.State = r.State
		default:
			slog.Warn("issue state neither active nor terminal; canceling",
				"issue_identifier", entry.Issue.Identifier, "state", r.State)
			entry.Cancel()
		}
	}
}

// eligible reports whether iss may be dispatched. forRetry skips the claimed
// check because the orchestrator already holds the claim for the issue being
// retried. Spec: SPEC.md §8.2.
func (o *Orchestrator) eligible(iss tracker.Issue, forRetry bool) bool {
	if iss.ID == "" || iss.Identifier == "" || iss.Title == "" || iss.State == "" {
		return false
	}
	active := setOf(o.cfg.Tracker.ActiveStates)
	terminal := setOf(o.cfg.Tracker.TerminalStates)
	if !active[iss.State] || terminal[iss.State] {
		return false
	}
	if _, running := o.running[iss.ID]; running {
		return false
	}
	if !forRetry && o.claimed[iss.ID] {
		return false
	}
	if iss.State == "Todo" {
		for _, b := range iss.BlockedBy {
			if !terminal[b.State] {
				return false
			}
		}
	}
	return true
}

// hasSlot enforces the global concurrency cap and any per-state cap from
// agent.max_concurrent_agents_by_state. Spec: §8.3.
func (o *Orchestrator) hasSlot(state string) bool {
	if len(o.running) >= o.cfg.Agent.MaxConcurrent {
		return false
	}
	perState, ok := o.cfg.Agent.MaxConcurrentByState[strings.ToLower(state)]
	if !ok {
		return true
	}
	count := 0
	for _, e := range o.running {
		if strings.EqualFold(e.Issue.State, state) {
			count++
		}
	}
	return count < perState
}

func (o *Orchestrator) dispatch(ctx context.Context, iss tracker.Issue, attempt int, resume bool) {
	wctx, cancel := context.WithCancel(ctx)
	entry := &runningEntry{
		Issue:     iss,
		StartedAt: time.Now(),
		Attempt:   attempt,
		Cancel:    cancel,
	}
	o.running[iss.ID] = entry
	o.claimed[iss.ID] = true
	if existing := o.retries[iss.ID]; existing != nil && existing.Timer != nil {
		existing.Timer.Stop()
	}
	delete(o.retries, iss.ID)

	slog.Info("dispatch",
		"issue_id", iss.ID,
		"issue_identifier", iss.Identifier,
		"state", iss.State,
		"attempt", attempt,
		"resume", resume)

	go func() {
		started := time.Now()
		err := o.executeOne(wctx, iss, attempt, entry, resume)
		select {
		case o.results <- workerResult{
			IssueID:    iss.ID,
			Identifier: iss.Identifier,
			Attempt:    attempt,
			Err:        err,
			Duration:   time.Since(started),
		}:
		case <-time.After(5 * time.Second):
			slog.Warn("gave up writing result", "issue_identifier", iss.Identifier)
		}
	}()
}

func (o *Orchestrator) executeOne(ctx context.Context, iss tracker.Issue, attempt int, entry *runningEntry, resume bool) error {
	ws, err := o.ws.Ensure(ctx, iss.Identifier)
	if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	if err := o.ws.BeforeRun(ctx, ws); err != nil {
		o.ws.AfterRun(ctx, ws)
		return fmt.Errorf("before_run: %w", err)
	}
	defer o.ws.AfterRun(ctx, ws)

	rendered, err := prompt.Render(o.promptTemplate, iss, attempt)
	if err != nil {
		return fmt.Errorf("render prompt: %w", err)
	}

	session, err := o.runner.Start(ctx, agent.StartParams{
		Issue:         iss,
		WorkspacePath: ws.Path,
		Prompt:        rendered,
		Attempt:       attempt,
		Resume:        resume,
	})
	if err != nil {
		return fmt.Errorf("agent start: %w", err)
	}
	defer session.Stop()

	for ev := range session.Events() {
		entry.markEvent()
		switch ev.Type {
		case agent.EventTurnCompleted:
			return nil
		case agent.EventTurnFailed, agent.EventTurnCancelled, agent.EventStartupFailed:
			return fmt.Errorf("agent: %s: %s", ev.Type, ev.Message)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("agent: events channel closed without completion")
}

func (o *Orchestrator) handleResult(ctx context.Context, res workerResult) {
	entry := o.running[res.IssueID]
	delete(o.running, res.IssueID)

	identifier := res.Identifier
	if entry != nil && entry.CanceledByTerminal {
		slog.Info("issue released (terminal); cleaning workspace",
			"issue_identifier", identifier)
		delete(o.claimed, res.IssueID)
		if err := o.ws.Remove(ctx, identifier); err != nil {
			slog.Warn("workspace cleanup failed",
				"issue_identifier", identifier, "err", err)
		}
		return
	}

	if res.Err != nil {
		nextAttempt := res.Attempt + 1
		delay := backoff(nextAttempt, time.Duration(o.cfg.Agent.MaxRetryBackoffMS)*time.Millisecond)
		slog.Warn("worker failed; scheduling retry",
			"issue_identifier", identifier,
			"attempt", res.Attempt,
			"duration", res.Duration,
			"err", res.Err,
			"retry_in", delay)
		o.scheduleRetry(res.IssueID, identifier, nextAttempt, delay, res.Err, false)
		return
	}

	slog.Info("worker succeeded; scheduling continuation",
		"issue_identifier", identifier,
		"duration", res.Duration,
		"retry_in", time.Second)
	o.scheduleRetry(res.IssueID, identifier, 1, time.Second, nil, true)
}

func (o *Orchestrator) scheduleRetry(id, identifier string, attempt int, delay time.Duration, lastErr error, isContinuation bool) {
	if existing := o.retries[id]; existing != nil && existing.Timer != nil {
		existing.Timer.Stop()
	}
	retry := &retryEntry{
		IssueID:        id,
		Identifier:     identifier,
		Attempt:        attempt,
		LastError:      lastErr,
		IsContinuation: isContinuation,
	}
	retry.Timer = time.AfterFunc(delay, func() {
		select {
		case o.retried <- id:
		default:
		}
	})
	o.retries[id] = retry
}

func (o *Orchestrator) handleRetry(ctx context.Context, id string) {
	retry, ok := o.retries[id]
	if !ok {
		return
	}
	delete(o.retries, id)

	candidates, err := o.tracker.FetchCandidates(ctx)
	if err != nil {
		slog.Warn("retry fetch failed; requeue",
			"issue_identifier", retry.Identifier, "err", err)
		o.scheduleRetry(id, retry.Identifier, retry.Attempt, time.Second, err, retry.IsContinuation)
		return
	}
	for _, iss := range candidates {
		if iss.ID != id {
			continue
		}
		if !o.eligible(iss, true) {
			slog.Info("retry no longer eligible; releasing",
				"issue_identifier", retry.Identifier)
			delete(o.claimed, id)
			return
		}
		if !o.hasSlot(iss.State) {
			slog.Info("retry no slot available; requeue",
				"issue_identifier", retry.Identifier)
			o.scheduleRetry(id, retry.Identifier, retry.Attempt, time.Second, errors.New("no available orchestrator slots"), retry.IsContinuation)
			return
		}
		o.dispatch(ctx, iss, retry.Attempt, retry.IsContinuation)
		return
	}
	slog.Info("retry not in active candidates; releasing",
		"issue_identifier", retry.Identifier)
	delete(o.claimed, id)
}

func backoff(attempt int, max time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	exp := math.Pow(2, float64(attempt-1))
	delay := time.Duration(10000*exp) * time.Millisecond
	if delay > max {
		delay = max
	}
	return delay
}

func priorityKey(p *int) int {
	if p == nil {
		return math.MaxInt32
	}
	return *p
}

func timeKey(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

func setOf(s []string) map[string]bool {
	out := make(map[string]bool, len(s))
	for _, v := range s {
		out[v] = true
	}
	return out
}
