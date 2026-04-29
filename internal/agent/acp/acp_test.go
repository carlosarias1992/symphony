package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"symphony/internal/agent"
)

// fakeAgent simulates a JSON-RPC agent on the other end of the pipes.
type fakeAgent struct {
	r       *io.PipeReader
	w       *io.PipeWriter
	decoder *json.Decoder
	encoder *json.Encoder
	idGen   int
}

func (f *fakeAgent) Recv(t *testing.T) *rawMessage {
	t.Helper()
	var msg rawMessage
	if err := f.decoder.Decode(&msg); err != nil {
		t.Fatalf("fake recv: %v", err)
	}
	return &msg
}

func (f *fakeAgent) Send(t *testing.T, v any) {
	t.Helper()
	if err := f.encoder.Encode(v); err != nil {
		t.Fatalf("fake send: %v", err)
	}
}

func (f *fakeAgent) RespondOK(t *testing.T, id json.RawMessage, result any) {
	if result == nil {
		result = map[string]any{}
	}
	f.Send(t, map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
}

func (f *fakeAgent) RespondErr(t *testing.T, id json.RawMessage, code int, msg string) {
	f.Send(t, map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": code, "message": msg},
	})
}

func (f *fakeAgent) Notify(t *testing.T, method string, params any) {
	f.Send(t, map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (f *fakeAgent) AskClient(t *testing.T, method string, params any) int {
	f.idGen++
	id := f.idGen
	f.Send(t, map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	return id
}

func (f *fakeAgent) WriteRaw(t *testing.T, line string) {
	t.Helper()
	if _, err := io.WriteString(f.w, line+"\n"); err != nil {
		t.Fatalf("fake write raw: %v", err)
	}
}

// newTestClient wires a client to in-memory pipes plus a fakeAgent driving
// the other end. cleanup must be deferred.
func newTestClient(t *testing.T) (*client, *fakeAgent, string, func()) {
	t.Helper()
	ws := t.TempDir()

	fakeReadR, clientWriteW := io.Pipe()
	clientReadR, fakeWriteW := io.Pipe()

	c := &client{
		stdin:     clientWriteW,
		stdout:    clientReadR,
		writer:    bufio.NewWriter(clientWriteW),
		pending:   map[int64]chan *rawMessage{},
		terminals: map[string]*terminal{},
		ws:        ws,
		issue:     "TEST-1",
	}

	fa := &fakeAgent{
		r:       fakeReadR,
		w:       fakeWriteW,
		decoder: json.NewDecoder(fakeReadR),
		encoder: json.NewEncoder(fakeWriteW),
	}

	cleanup := func() {
		_ = clientWriteW.Close()
		_ = fakeWriteW.Close()
	}
	return c, fa, ws, cleanup
}

func newTestSession(c *client) *session {
	return &session{
		client: c,
		events: make(chan agent.Event, 32),
		cancel: func() {},
		done:   make(chan struct{}),
		issue:  c.issue,
	}
}

func TestInitialize(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s := newTestSession(c)
	go c.readLoop(ctx, s)

	go func() {
		msg := fa.Recv(t)
		if msg.Method != "initialize" {
			t.Errorf("got method %q, want initialize", msg.Method)
		}
		var p struct {
			ProtocolVersion int `json:"protocolVersion"`
		}
		if err := json.Unmarshal(msg.Params, &p); err != nil {
			t.Errorf("unmarshal params: %v", err)
		}
		if p.ProtocolVersion != 1 {
			t.Errorf("got protocolVersion %d, want 1", p.ProtocolVersion)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{
			"protocolVersion":   1,
			"agentCapabilities": map[string]any{"loadSession": true},
			"agentInfo":         map[string]any{"name": "fake"},
			"authMethods":       []any{},
		})
	}()

	if err := c.initialize(ctx); err != nil {
		t.Fatalf("initialize: %v", err)
	}
}

func TestNewSessionReturnsID(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	go func() {
		msg := fa.Recv(t)
		if msg.Method != "session/new" {
			t.Errorf("got method %q, want session/new", msg.Method)
		}
		var p struct {
			Cwd string `json:"cwd"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		if p.Cwd != ws {
			t.Errorf("cwd: got %q, want %q", p.Cwd, ws)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{"sessionId": "sess-xyz"})
	}()

	id, err := c.newSession(ctx, ws)
	if err != nil {
		t.Fatalf("newSession: %v", err)
	}
	if id != "sess-xyz" {
		t.Errorf("got sessionId %q, want sess-xyz", id)
	}
}

func TestPromptReturnsStopReason(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	go func() {
		msg := fa.Recv(t)
		if msg.Method != "session/prompt" {
			t.Errorf("got method %q, want session/prompt", msg.Method)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{"stopReason": "end_turn"})
	}()

	got, err := c.prompt(ctx, "sess-1", "hello")
	if err != nil {
		t.Fatalf("prompt: %v", err)
	}
	if got != "end_turn" {
		t.Errorf("got stopReason %q, want end_turn", got)
	}
}

func TestRequestPermissionPicksAllow(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "session/request_permission", map[string]any{
		"sessionId": "sess-1",
		"toolCall":  map[string]any{},
		"options": []map[string]any{
			{"optionId": "deny", "name": "Deny", "kind": "reject_once"},
			{"optionId": "allow_once_id", "name": "Allow once", "kind": "allow_once"},
			{"optionId": "always", "name": "Allow always", "kind": "allow_always"},
		},
	})

	resp := fa.Recv(t)
	if resp.Result == nil {
		t.Fatalf("expected result, got error: %+v", resp.Error)
	}
	var r struct {
		Outcome struct {
			Outcome  string `json:"outcome"`
			OptionID string `json:"optionId"`
		} `json:"outcome"`
	}
	if err := json.Unmarshal(resp.Result, &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if r.Outcome.Outcome != "selected" {
		t.Errorf("outcome: got %q, want selected", r.Outcome.Outcome)
	}
	if r.Outcome.OptionID != "always" {
		t.Errorf("picked %q, want allow_always (most permissive)", r.Outcome.OptionID)
	}
}

func TestFsReadProxy(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	target := filepath.Join(ws, "hello.txt")
	if err := os.WriteFile(target, []byte("world"), 0o644); err != nil {
		t.Fatal(err)
	}

	fa.AskClient(t, "fs/read_text_file", map[string]any{
		"sessionId": "sess-1",
		"path":      target,
	})

	resp := fa.Recv(t)
	if resp.Error != nil {
		t.Fatalf("expected success, got error: %+v", resp.Error)
	}
	var r struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(resp.Result, &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if r.Content != "world" {
		t.Errorf("content: got %q, want %q", r.Content, "world")
	}
}

func TestFsReadOutsideWorkspaceRejected(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "fs/read_text_file", map[string]any{
		"sessionId": "sess-1",
		"path":      "/etc/passwd",
	})

	resp := fa.Recv(t)
	if resp.Error == nil {
		t.Fatalf("expected error for path outside workspace, got result %s", resp.Result)
	}
	if !strings.Contains(resp.Error.Message, "outside workspace") {
		t.Errorf("error message: got %q, want substring 'outside workspace'", resp.Error.Message)
	}
}

func TestFsWriteProxy(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	target := filepath.Join(ws, "out.txt")
	fa.AskClient(t, "fs/write_text_file", map[string]any{
		"sessionId": "sess-1",
		"path":      target,
		"content":   "abc",
	})

	resp := fa.Recv(t)
	if resp.Error != nil {
		t.Fatalf("expected success, got error: %+v", resp.Error)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "abc" {
		t.Errorf("file content: got %q, want %q", string(got), "abc")
	}
}

func TestSessionUpdateBecomesEvent(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s := newTestSession(c)
	go c.readLoop(ctx, s)

	fa.Notify(t, "session/update", map[string]any{
		"sessionId": "sess-1",
		"update": map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "hello"},
		},
	})

	select {
	case ev := <-s.events:
		if ev.Type != agent.EventNotification {
			t.Errorf("event type: got %v, want notification", ev.Type)
		}
		if !strings.Contains(ev.Message, "agent_message_chunk") {
			t.Errorf("event message should embed update payload, got %q", ev.Message)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for event")
	}
}

func TestTolerantOfNonJSON(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	// First send a debug log line, then a real response. The client should
	// skip the debug noise and dispatch the response.
	fa.WriteRaw(t, "[DEBUG] some noisy gemini log line")
	go func() {
		msg := fa.Recv(t)
		fa.RespondOK(t, *msg.ID, map[string]any{"sessionId": "abc"})
	}()
	id, err := c.newSession(ctx, "/tmp")
	if err != nil {
		t.Fatalf("newSession: %v", err)
	}
	if id != "abc" {
		t.Errorf("sessionId: got %q, want abc", id)
	}
}

func TestRunFullSessionLifecycle(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	s := newTestSession(c)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		s.run(ctx, "do the thing", false)
	}()

	go func() {
		// initialize
		msg := fa.Recv(t)
		if msg.Method != "initialize" {
			t.Errorf("step 1: got method %q, want initialize", msg.Method)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{
			"protocolVersion":   1,
			"agentCapabilities": map[string]any{"loadSession": true},
			"agentInfo":         map[string]any{"name": "fake"},
			"authMethods":       []any{},
		})

		// session/new (resume=false)
		msg = fa.Recv(t)
		if msg.Method != "session/new" {
			t.Errorf("step 2: got method %q, want session/new", msg.Method)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{"sessionId": "sess-1"})

		// session/set_mode
		msg = fa.Recv(t)
		if msg.Method != "session/set_mode" {
			t.Errorf("step 3: got method %q, want session/set_mode", msg.Method)
		}
		fa.RespondOK(t, *msg.ID, nil)

		// session/prompt
		msg = fa.Recv(t)
		if msg.Method != "session/prompt" {
			t.Errorf("step 4: got method %q, want session/prompt", msg.Method)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{"stopReason": "end_turn"})
	}()

	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("session.run did not complete")
	}

	var lastTerminal agent.EventType
	for ev := range s.events {
		switch ev.Type {
		case agent.EventTurnCompleted, agent.EventTurnFailed, agent.EventTurnCancelled, agent.EventStartupFailed:
			lastTerminal = ev.Type
		}
	}
	if lastTerminal != agent.EventTurnCompleted {
		t.Errorf("expected TurnCompleted, got %v", lastTerminal)
	}

	// Verify sessionId was persisted to the workspace marker.
	got, err := readSessionID(c.ws)
	if err != nil {
		t.Errorf("expected sessionId persisted, got read error: %v", err)
	}
	if got != "sess-1" {
		t.Errorf("persisted sessionId: got %q, want sess-1", got)
	}
}

func TestRunResumeUsesLoadSession(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	// Pre-seed a stored sessionId so resume path triggers session/load.
	if err := writeSessionID(ws, "prev-sess"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	s := newTestSession(c)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		s.run(ctx, "continue please", true)
	}()

	go func() {
		// initialize
		msg := fa.Recv(t)
		fa.RespondOK(t, *msg.ID, map[string]any{
			"protocolVersion":   1,
			"agentCapabilities": map[string]any{"loadSession": true},
			"agentInfo":         map[string]any{"name": "fake"},
			"authMethods":       []any{},
		})

		// session/load (because resume=true and sessionId stored)
		msg = fa.Recv(t)
		if msg.Method != "session/load" {
			t.Errorf("expected session/load on resume, got %q", msg.Method)
		}
		var p struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		if p.SessionID != "prev-sess" {
			t.Errorf("session/load sessionId: got %q, want prev-sess", p.SessionID)
		}
		fa.RespondOK(t, *msg.ID, map[string]any{})

		// set_mode
		msg = fa.Recv(t)
		fa.RespondOK(t, *msg.ID, nil)

		// prompt
		msg = fa.Recv(t)
		fa.RespondOK(t, *msg.ID, map[string]any{"stopReason": "end_turn"})
	}()

	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("session.run did not complete")
	}
}
