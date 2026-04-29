// Package acp drives Gemini CLI in ACP (Agent Client Protocol) mode.
//
// Wire protocol: JSON-RPC 2.0 over line-delimited stdio.
// Spec: https://agentclientprotocol.com
//
// Each Symphony agent.Session here corresponds to one `gemini --acp`
// subprocess plus one ACP session inside it. The Runner advertises a minimal
// fs proxy (read/write) and auto-approves any session/request_permission.
//
// Not implemented in v1: terminal/* proxy, multi-turn-on-same-thread (the
// orchestrator's Resume flag is currently ignored — every Start opens a fresh
// session via session/new). MCP server registration is also out of scope.
package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"symphony/internal/agent"
)

const protocolVersion = 1

type Runner struct {
	Command string
	Args    []string
}

func New(command string) *Runner {
	return &Runner{
		Command: command,
		Args:    []string{"--acp"},
	}
}

func (r *Runner) Start(ctx context.Context, p agent.StartParams) (agent.Session, error) {
	sctx, cancel := context.WithCancel(ctx)

	cmd := exec.CommandContext(sctx, r.Command, r.Args...)
	cmd.Dir = p.WorkspacePath

	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start %s: %w", r.Command, err)
	}

	c := &client{
		stdin:  stdin,
		stdout: stdout,
		closer: func() error {
			_ = cmd.Process.Kill()
			return cmd.Wait()
		},
		writer:    bufio.NewWriter(stdin),
		pending:   map[int64]chan *rawMessage{},
		terminals: map[string]*terminal{},
		ws:        p.WorkspacePath,
		issue:     p.Issue.Identifier,
	}

	s := &session{
		client: c,
		events: make(chan agent.Event, 32),
		cancel: cancel,
		done:   make(chan struct{}),
		issue:  p.Issue.Identifier,
	}

	go drainStderr(stderr, p.Issue.Identifier)
	go s.run(sctx, p.Prompt, p.Resume)

	return s, nil
}

var _ agent.Runner = (*Runner)(nil)

// --- Session ---

type session struct {
	client *client
	events chan agent.Event
	cancel context.CancelFunc
	done   chan struct{}
	issue  string
}

func (s *session) Events() <-chan agent.Event { return s.events }

func (s *session) Continue(_ context.Context, _ string) error {
	return errors.New("acp: in-session continuation not implemented")
}

func (s *session) Stop() error {
	s.cancel()
	<-s.done
	return nil
}

func (s *session) run(ctx context.Context, prompt string, resume bool) {
	defer close(s.done)
	defer close(s.events)

	s.send(agent.Event{Type: agent.EventSessionStarted, Timestamp: time.Now(), Message: s.issue})

	go s.client.readLoop(ctx, s)

	if err := s.client.initialize(ctx); err != nil {
		s.terminate(ctx, agent.EventStartupFailed, fmt.Errorf("initialize: %w", err))
		return
	}

	sessionID, fresh, err := s.client.openSession(ctx, resume)
	if err != nil {
		s.terminate(ctx, agent.EventStartupFailed, fmt.Errorf("open session: %w", err))
		return
	}
	s.client.sessionID.Store(&sessionID)
	if fresh {
		_ = writeSessionID(s.client.ws, sessionID)
	}

	// Switch to YOLO mode so the agent auto-approves its own tool calls;
	// permission callbacks are still handled if anything slips through.
	if err := s.client.setMode(ctx, sessionID, "yolo"); err != nil {
		slog.Warn("acp: set_mode yolo failed; relying on permission callbacks",
			"issue_identifier", s.issue, "err", err)
	}

	stopReason, err := s.client.prompt(ctx, sessionID, prompt)
	if err != nil {
		if ctx.Err() != nil {
			s.terminate(ctx, agent.EventTurnCancelled, err)
		} else {
			s.terminate(ctx, agent.EventTurnFailed, err)
		}
		return
	}

	switch stopReason {
	case "end_turn":
		s.send(agent.Event{Type: agent.EventTurnCompleted, Timestamp: time.Now(), Message: stopReason})
	case "cancelled":
		s.send(agent.Event{Type: agent.EventTurnCancelled, Timestamp: time.Now(), Message: stopReason})
	default:
		s.send(agent.Event{Type: agent.EventTurnFailed, Timestamp: time.Now(), Message: "stop_reason: " + stopReason})
	}

	s.client.shutdown()
}

func (s *session) send(ev agent.Event) {
	select {
	case s.events <- ev:
	default:
		// Drop on full buffer rather than block; orchestrator only reacts to
		// terminal events anyway.
	}
}

func (s *session) terminate(ctx context.Context, ev agent.EventType, err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	s.send(agent.Event{Type: ev, Timestamp: time.Now(), Message: msg})
	s.client.shutdown()
}

func drainStderr(r io.ReadCloser, issue string) {
	defer r.Close()
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 10*1024*1024)
	for sc.Scan() {
		fmt.Fprintf(os.Stderr, "[%s] %s\n", issue, sc.Text())
	}
}

// --- JSON-RPC client ---

type client struct {
	stdin  io.WriteCloser
	stdout io.ReadCloser
	closer func() error
	writer *bufio.Writer
	writeM sync.Mutex

	nextID  atomic.Int64
	pending map[int64]chan *rawMessage
	pendM   sync.Mutex

	ws        string
	issue     string
	sessionID atomic.Pointer[string]

	terminals    map[string]*terminal
	terminalsMu  sync.Mutex
	nextTermID   atomic.Int64

	shutdownOnce sync.Once
}

type rawMessage struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      *json.RawMessage `json:"id,omitempty"`
	Method  string           `json:"method,omitempty"`
	Params  json.RawMessage  `json:"params,omitempty"`
	Result  json.RawMessage  `json:"result,omitempty"`
	Error   *rpcError        `json:"error,omitempty"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

func (c *client) writeRaw(b []byte) error {
	c.writeM.Lock()
	defer c.writeM.Unlock()
	if _, err := c.writer.Write(b); err != nil {
		return err
	}
	if err := c.writer.WriteByte('\n'); err != nil {
		return err
	}
	return c.writer.Flush()
}

func (c *client) call(ctx context.Context, method string, params any, result any) error {
	id := c.nextID.Add(1)
	reply := make(chan *rawMessage, 1)

	c.pendM.Lock()
	c.pending[id] = reply
	c.pendM.Unlock()
	defer func() {
		c.pendM.Lock()
		delete(c.pending, id)
		c.pendM.Unlock()
	}()

	rawParams, err := json.Marshal(params)
	if err != nil {
		return fmt.Errorf("marshal params: %w", err)
	}

	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  json.RawMessage(rawParams),
	})
	if err != nil {
		return fmt.Errorf("marshal request: %w", err)
	}
	if err := c.writeRaw(body); err != nil {
		return fmt.Errorf("write request: %w", err)
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case msg := <-reply:
		if msg.Error != nil {
			return msg.Error
		}
		if result != nil && len(msg.Result) > 0 {
			if err := json.Unmarshal(msg.Result, result); err != nil {
				return fmt.Errorf("unmarshal result: %w", err)
			}
		}
		return nil
	}
}

func (c *client) notify(method string, params any) error {
	rawParams, err := json.Marshal(params)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  json.RawMessage(rawParams),
	})
	if err != nil {
		return err
	}
	return c.writeRaw(body)
}

func (c *client) respond(id json.RawMessage, result any, rpcErr *rpcError) error {
	body := map[string]any{
		"jsonrpc": "2.0",
		"id":      json.RawMessage(id),
	}
	if rpcErr != nil {
		body["error"] = rpcErr
	} else {
		raw, err := json.Marshal(result)
		if err != nil {
			return err
		}
		body["result"] = json.RawMessage(raw)
	}
	out, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return c.writeRaw(out)
}

func (c *client) shutdown() {
	c.shutdownOnce.Do(func() {
		c.killAllTerminals()
		_ = c.stdin.Close()
		if c.closer != nil {
			_ = c.closer()
		}
	})
}

func (c *client) readLoop(ctx context.Context, s *session) {
	sc := bufio.NewScanner(c.stdout)
	sc.Buffer(make([]byte, 64*1024), 10*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		trimmed := strings.TrimSpace(string(line))
		// gemini --acp interleaves debug logs with JSON-RPC on stdout. Only
		// dispatch lines that look like a JSON object; mirror everything
		// else to stderr for operator visibility.
		if !strings.HasPrefix(trimmed, "{") {
			if trimmed != "" {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", c.issue, trimmed)
			}
			continue
		}
		var msg rawMessage
		if err := json.Unmarshal(line, &msg); err != nil {
			fmt.Fprintf(os.Stderr, "[%s] %s\n", c.issue, trimmed)
			continue
		}
		if msg.JSONRPC != "2.0" {
			fmt.Fprintf(os.Stderr, "[%s] %s\n", c.issue, trimmed)
			continue
		}
		c.dispatch(ctx, &msg, s)
	}
}

func (c *client) dispatch(ctx context.Context, msg *rawMessage, s *session) {
	// Response: has id and (result or error), no method.
	if msg.ID != nil && msg.Method == "" {
		var id int64
		if err := json.Unmarshal(*msg.ID, &id); err != nil {
			slog.Warn("acp: response id not int", "id", string(*msg.ID))
			return
		}
		c.pendM.Lock()
		ch := c.pending[id]
		c.pendM.Unlock()
		if ch != nil {
			ch <- msg
		}
		return
	}

	// Request from agent: has id and method.
	if msg.ID != nil && msg.Method != "" {
		go c.handleRequest(ctx, msg, s)
		return
	}

	// Notification: no id, has method.
	if msg.ID == nil && msg.Method != "" {
		c.handleNotification(msg, s)
	}
}

func (c *client) handleRequest(ctx context.Context, msg *rawMessage, s *session) {
	switch msg.Method {
	case "fs/read_text_file":
		c.handleFsRead(msg)
	case "fs/write_text_file":
		c.handleFsWrite(msg)
	case "session/request_permission":
		c.handleRequestPermission(msg)
	case "terminal/create":
		c.handleTerminalCreate(msg)
	case "terminal/output":
		c.handleTerminalOutput(msg)
	case "terminal/wait_for_exit":
		c.handleTerminalWaitForExit(ctx, msg)
	case "terminal/kill":
		c.handleTerminalKill(msg)
	case "terminal/release":
		c.handleTerminalRelease(msg)
	default:
		_ = c.respond(*msg.ID, nil, &rpcError{
			Code: -32601, Message: "method not found: " + msg.Method,
		})
	}
}

func (c *client) handleNotification(msg *rawMessage, s *session) {
	if msg.Method == "session/update" {
		s.send(agent.Event{
			Type:      agent.EventNotification,
			Timestamp: time.Now(),
			Message:   string(msg.Params),
		})
		// Brief human-readable mirror for operator visibility.
		var n struct {
			Update json.RawMessage `json:"update"`
		}
		if err := json.Unmarshal(msg.Params, &n); err == nil {
			var probe struct{ SessionUpdate string `json:"sessionUpdate"` }
			_ = json.Unmarshal(n.Update, &probe)
			if probe.SessionUpdate != "" {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", c.issue, probe.SessionUpdate)
			}
		}
	}
}

// --- Inbound handlers ---

func (c *client) handleFsRead(msg *rawMessage) {
	var p struct {
		SessionID string `json:"sessionId"`
		Path      string `json:"path"`
		Line      *int   `json:"line"`
		Limit     *int   `json:"limit"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	if !c.pathInWorkspace(p.Path) {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "path outside workspace"})
		return
	}
	data, err := os.ReadFile(p.Path)
	if err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: err.Error()})
		return
	}
	content := string(data)
	if p.Line != nil || p.Limit != nil {
		content = sliceLines(content, p.Line, p.Limit)
	}
	_ = c.respond(*msg.ID, map[string]any{"content": content}, nil)
}

func (c *client) handleFsWrite(msg *rawMessage) {
	var p struct {
		SessionID string `json:"sessionId"`
		Path      string `json:"path"`
		Content   string `json:"content"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	if !c.pathInWorkspace(p.Path) {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "path outside workspace"})
		return
	}
	if err := os.MkdirAll(filepath.Dir(p.Path), 0o755); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: err.Error()})
		return
	}
	if err := os.WriteFile(p.Path, []byte(p.Content), 0o644); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: err.Error()})
		return
	}
	_ = c.respond(*msg.ID, map[string]any{}, nil)
}

func (c *client) handleRequestPermission(msg *rawMessage) {
	var p struct {
		Options []struct {
			OptionID string `json:"optionId"`
			Name     string `json:"name"`
			Kind     string `json:"kind"`
		} `json:"options"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	// Pick the most permissive allow option, falling back to the first option.
	pick := ""
	for _, o := range p.Options {
		if o.Kind == "allow_always" {
			pick = o.OptionID
			break
		}
		if o.Kind == "allow_once" && pick == "" {
			pick = o.OptionID
		}
	}
	if pick == "" && len(p.Options) > 0 {
		pick = p.Options[0].OptionID
	}
	out := map[string]any{
		"outcome": map[string]any{"outcome": "selected", "optionId": pick},
	}
	_ = c.respond(*msg.ID, out, nil)
}

func (c *client) pathInWorkspace(p string) bool {
	abs, err := filepath.Abs(p)
	if err != nil {
		return false
	}
	root, err := filepath.Abs(c.ws)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(root, abs)
	if err != nil {
		return false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

// --- High-level RPCs ---

func (c *client) initialize(ctx context.Context) error {
	params := map[string]any{
		"protocolVersion": protocolVersion,
		"clientCapabilities": map[string]any{
			"fs": map[string]any{
				"readTextFile":  true,
				"writeTextFile": true,
			},
			"terminal": true,
		},
		"clientInfo": map[string]any{
			"name":    "symphony",
			"title":   "Symphony Orchestrator",
			"version": "0.1.0",
		},
	}
	var result struct {
		ProtocolVersion int `json:"protocolVersion"`
	}
	return c.call(ctx, "initialize", params, &result)
}

func (c *client) newSession(ctx context.Context, cwd string) (string, error) {
	params := map[string]any{
		"cwd":        cwd,
		"mcpServers": []any{},
	}
	var result struct {
		SessionID string `json:"sessionId"`
	}
	if err := c.call(ctx, "session/new", params, &result); err != nil {
		return "", err
	}
	if result.SessionID == "" {
		return "", errors.New("session/new returned empty sessionId")
	}
	return result.SessionID, nil
}

// openSession returns a sessionId, attempting session/load when resume is
// requested and a stored id exists. Returns fresh=true when session/new was
// used (caller should persist the id).
func (c *client) openSession(ctx context.Context, resume bool) (string, bool, error) {
	if resume {
		if existing, err := readSessionID(c.ws); err == nil && existing != "" {
			if err := c.loadSession(ctx, existing); err == nil {
				return existing, false, nil
			} else {
				slog.Warn("acp: session/load failed; opening fresh session",
					"issue_identifier", c.issue, "err", err)
			}
		}
	}
	id, err := c.newSession(ctx, c.ws)
	if err != nil {
		return "", false, err
	}
	return id, true, nil
}

func (c *client) loadSession(ctx context.Context, sessionID string) error {
	params := map[string]any{
		"sessionId":  sessionID,
		"cwd":        c.ws,
		"mcpServers": []any{},
	}
	return c.call(ctx, "session/load", params, nil)
}

func (c *client) setMode(ctx context.Context, sessionID, modeID string) error {
	params := map[string]any{
		"sessionId": sessionID,
		"modeId":    modeID,
	}
	return c.call(ctx, "session/set_mode", params, nil)
}

func (c *client) prompt(ctx context.Context, sessionID, text string) (string, error) {
	params := map[string]any{
		"sessionId": sessionID,
		"prompt": []any{
			map[string]any{"type": "text", "text": text},
		},
	}
	var result struct {
		StopReason string `json:"stopReason"`
	}
	if err := c.call(ctx, "session/prompt", params, &result); err != nil {
		return "", err
	}
	return result.StopReason, nil
}

// --- Helpers ---

func sessionIDPath(ws string) string {
	return filepath.Join(ws, ".symphony", "acp_session_id")
}

func readSessionID(ws string) (string, error) {
	data, err := os.ReadFile(sessionIDPath(ws))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func writeSessionID(ws, id string) error {
	p := sessionIDPath(ws)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	return os.WriteFile(p, []byte(id), 0o644)
}

func sliceLines(content string, line, limit *int) string {
	lines := strings.Split(content, "\n")
	start := 0
	if line != nil && *line > 0 {
		start = *line - 1
	}
	if start > len(lines) {
		start = len(lines)
	}
	end := len(lines)
	if limit != nil && *limit > 0 && start+*limit < end {
		end = start + *limit
	}
	return strings.Join(lines[start:end], "\n")
}
