package acp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestTerminalCreateAndOutput(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "terminal/create", map[string]any{
		"sessionId": "sess-1",
		"command":   "/bin/sh",
		"args":      []string{"-c", "echo hello"},
		"cwd":       ws,
	})
	resp := fa.Recv(t)
	if resp.Error != nil {
		t.Fatalf("create error: %+v", resp.Error)
	}
	var created struct {
		TerminalID string `json:"terminalId"`
	}
	if err := json.Unmarshal(resp.Result, &created); err != nil {
		t.Fatal(err)
	}
	if created.TerminalID == "" {
		t.Fatal("expected non-empty terminalId")
	}

	// Wait for exit so output is final.
	fa.AskClient(t, "terminal/wait_for_exit", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	wresp := fa.Recv(t)
	if wresp.Error != nil {
		t.Fatalf("wait error: %+v", wresp.Error)
	}
	var wait struct {
		ExitCode *int    `json:"exitCode"`
		Signal   *string `json:"signal"`
	}
	if err := json.Unmarshal(wresp.Result, &wait); err != nil {
		t.Fatal(err)
	}
	if wait.ExitCode == nil || *wait.ExitCode != 0 {
		t.Errorf("exit code: got %v, want 0", wait.ExitCode)
	}

	fa.AskClient(t, "terminal/output", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	oresp := fa.Recv(t)
	if oresp.Error != nil {
		t.Fatalf("output error: %+v", oresp.Error)
	}
	var out struct {
		Output     string `json:"output"`
		Truncated  bool   `json:"truncated"`
		ExitStatus *struct {
			ExitCode *int    `json:"exitCode"`
			Signal   *string `json:"signal"`
		} `json:"exitStatus"`
	}
	if err := json.Unmarshal(oresp.Result, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.Output, "hello") {
		t.Errorf("output: got %q, want substring 'hello'", out.Output)
	}
	if out.Truncated {
		t.Errorf("did not expect truncation for tiny output")
	}
	if out.ExitStatus == nil || out.ExitStatus.ExitCode == nil || *out.ExitStatus.ExitCode != 0 {
		t.Errorf("exitStatus: got %+v, want exitCode 0", out.ExitStatus)
	}
}

func TestTerminalCreateRejectsCwdOutsideWorkspace(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "terminal/create", map[string]any{
		"sessionId": "sess-1",
		"command":   "/bin/echo",
		"cwd":       "/etc",
	})
	resp := fa.Recv(t)
	if resp.Error == nil {
		t.Fatalf("expected error for cwd outside workspace, got result %s", resp.Result)
	}
	if !strings.Contains(resp.Error.Message, "outside workspace") {
		t.Errorf("error message: got %q, want 'outside workspace'", resp.Error.Message)
	}
}

func TestTerminalKill(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	// Spawn a long-lived sleep.
	fa.AskClient(t, "terminal/create", map[string]any{
		"sessionId": "sess-1",
		"command":   "/bin/sh",
		"args":      []string{"-c", "sleep 30"},
		"cwd":       ws,
	})
	resp := fa.Recv(t)
	if resp.Error != nil {
		t.Fatalf("create: %+v", resp.Error)
	}
	var created struct {
		TerminalID string `json:"terminalId"`
	}
	_ = json.Unmarshal(resp.Result, &created)

	fa.AskClient(t, "terminal/kill", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	if r := fa.Recv(t); r.Error != nil {
		t.Fatalf("kill error: %+v", r.Error)
	}

	// wait_for_exit should now return promptly with a signal.
	fa.AskClient(t, "terminal/wait_for_exit", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	wresp := fa.Recv(t)
	if wresp.Error != nil {
		t.Fatalf("wait error: %+v", wresp.Error)
	}
	var wait struct {
		ExitCode *int    `json:"exitCode"`
		Signal   *string `json:"signal"`
	}
	_ = json.Unmarshal(wresp.Result, &wait)
	if wait.Signal == nil {
		t.Errorf("expected signal field set, got %+v", wait)
	}
}

func TestTerminalRelease(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "terminal/create", map[string]any{
		"sessionId": "sess-1",
		"command":   "/bin/sh",
		"args":      []string{"-c", "sleep 30"},
		"cwd":       ws,
	})
	resp := fa.Recv(t)
	var created struct {
		TerminalID string `json:"terminalId"`
	}
	_ = json.Unmarshal(resp.Result, &created)

	fa.AskClient(t, "terminal/release", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	if r := fa.Recv(t); r.Error != nil {
		t.Fatalf("release error: %+v", r.Error)
	}

	if got := c.lookupTerminal(created.TerminalID); got != nil {
		t.Errorf("terminal should have been removed from registry")
	}
}

func TestTerminalOutputTruncation(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	// Generate ~200 bytes but cap output at 50 → truncated=true.
	fa.AskClient(t, "terminal/create", map[string]any{
		"sessionId":       "sess-1",
		"command":         "/bin/sh",
		"args":            []string{"-c", "printf 'x%.0s' $(seq 1 200)"},
		"cwd":             ws,
		"outputByteLimit": 50,
	})
	resp := fa.Recv(t)
	if resp.Error != nil {
		t.Fatalf("create: %+v", resp.Error)
	}
	var created struct {
		TerminalID string `json:"terminalId"`
	}
	_ = json.Unmarshal(resp.Result, &created)

	fa.AskClient(t, "terminal/wait_for_exit", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	_ = fa.Recv(t)

	fa.AskClient(t, "terminal/output", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": created.TerminalID,
	})
	oresp := fa.Recv(t)
	var out struct {
		Output    string `json:"output"`
		Truncated bool   `json:"truncated"`
	}
	_ = json.Unmarshal(oresp.Result, &out)
	if !out.Truncated {
		t.Errorf("expected truncated=true; got false (output len=%d)", len(out.Output))
	}
	if len(out.Output) > 50 {
		t.Errorf("buffer len %d exceeds limit 50", len(out.Output))
	}
}

func TestTerminalNotFound(t *testing.T) {
	c, fa, _, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "terminal/output", map[string]any{
		"sessionId":  "sess-1",
		"terminalId": "term-does-not-exist",
	})
	resp := fa.Recv(t)
	if resp.Error == nil {
		t.Fatalf("expected error for unknown terminalId")
	}
	if !strings.Contains(resp.Error.Message, "not found") {
		t.Errorf("error message: got %q, want substring 'not found'", resp.Error.Message)
	}
}

func TestKillAllTerminalsOnShutdown(t *testing.T) {
	c, fa, ws, cleanup := newTestClient(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go c.readLoop(ctx, newTestSession(c))

	fa.AskClient(t, "terminal/create", map[string]any{
		"sessionId": "sess-1",
		"command":   "/bin/sh",
		"args":      []string{"-c", "sleep 30"},
		"cwd":       ws,
	})
	resp := fa.Recv(t)
	var created struct {
		TerminalID string `json:"terminalId"`
	}
	_ = json.Unmarshal(resp.Result, &created)

	t1 := c.lookupTerminal(created.TerminalID)
	if t1 == nil {
		t.Fatal("expected terminal registered")
	}

	c.killAllTerminals()

	// The wait goroutine should fire promptly.
	select {
	case <-t1.waitDone:
	case <-time.After(2 * time.Second):
		t.Error("terminal did not exit after killAllTerminals")
	}

	if got := c.lookupTerminal(created.TerminalID); got != nil {
		t.Errorf("terminal should have been removed from registry after killAll")
	}
}
