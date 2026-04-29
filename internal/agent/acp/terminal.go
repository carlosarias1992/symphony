package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
)

// defaultOutputByteLimit caps per-terminal accumulated output when the agent
// did not specify outputByteLimit. Older bytes are dropped on overflow and
// truncated=true is set in subsequent terminal/output responses.
const defaultOutputByteLimit = 1 << 20 // 1 MiB

type terminal struct {
	cmd *exec.Cmd

	mu        sync.Mutex
	buffer    []byte
	limit     int
	truncated bool
	finished  bool

	waitDone chan struct{}
}

type exitStatus struct {
	ExitCode *int    `json:"exitCode"`
	Signal   *string `json:"signal"`
}

func (t *terminal) appendOutput(p []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(p) >= t.limit {
		t.buffer = append(t.buffer[:0], p[len(p)-t.limit:]...)
		t.truncated = true
		return
	}
	if len(t.buffer)+len(p) > t.limit {
		drop := len(t.buffer) + len(p) - t.limit
		t.buffer = t.buffer[drop:]
		t.truncated = true
	}
	t.buffer = append(t.buffer, p...)
}

func (t *terminal) snapshot() (string, bool, *exitStatus) {
	t.mu.Lock()
	out := string(t.buffer)
	trunc := t.truncated
	finished := t.finished
	t.mu.Unlock()

	if !finished {
		return out, trunc, nil
	}
	es := processExitStatus(t.cmd.ProcessState)
	return out, trunc, &es
}

func processExitStatus(ps *os.ProcessState) exitStatus {
	if ps == nil {
		return exitStatus{}
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		sig := ws.Signal().String()
		return exitStatus{Signal: &sig}
	}
	code := ps.ExitCode()
	return exitStatus{ExitCode: &code}
}

// terminalWriter forwards subprocess pipe bytes into the terminal's bounded buffer.
type terminalWriter struct{ t *terminal }

func (w terminalWriter) Write(p []byte) (int, error) {
	w.t.appendOutput(p)
	return len(p), nil
}

func (c *client) registerTerminal(t *terminal) string {
	id := fmt.Sprintf("term-%d", c.nextTermID.Add(1))
	c.terminalsMu.Lock()
	c.terminals[id] = t
	c.terminalsMu.Unlock()
	return id
}

func (c *client) lookupTerminal(id string) *terminal {
	c.terminalsMu.Lock()
	defer c.terminalsMu.Unlock()
	return c.terminals[id]
}

func (c *client) removeTerminal(id string) *terminal {
	c.terminalsMu.Lock()
	defer c.terminalsMu.Unlock()
	t := c.terminals[id]
	delete(c.terminals, id)
	return t
}

func (c *client) killAllTerminals() {
	c.terminalsMu.Lock()
	terms := make([]*terminal, 0, len(c.terminals))
	for _, t := range c.terminals {
		terms = append(terms, t)
	}
	c.terminals = map[string]*terminal{}
	c.terminalsMu.Unlock()
	for _, t := range terms {
		if t.cmd != nil && t.cmd.Process != nil {
			_ = t.cmd.Process.Kill()
		}
	}
}

// --- handlers ---

func (c *client) handleTerminalCreate(msg *rawMessage) {
	var p struct {
		SessionID       string  `json:"sessionId"`
		Command         string  `json:"command"`
		Args            []string `json:"args"`
		Cwd             *string `json:"cwd"`
		Env             []struct {
			Name  string `json:"name"`
			Value string `json:"value"`
		} `json:"env"`
		OutputByteLimit *int `json:"outputByteLimit"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	if p.Command == "" {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: "command required"})
		return
	}

	cwd := c.ws
	if p.Cwd != nil && *p.Cwd != "" {
		cwd = *p.Cwd
	}
	if !c.pathInWorkspace(cwd) {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "cwd outside workspace"})
		return
	}

	limit := defaultOutputByteLimit
	if p.OutputByteLimit != nil && *p.OutputByteLimit > 0 {
		limit = *p.OutputByteLimit
	}

	cmd := exec.Command(p.Command, p.Args...)
	cmd.Dir = cwd
	if len(p.Env) > 0 {
		env := append([]string(nil), os.Environ()...)
		for _, e := range p.Env {
			env = append(env, e.Name+"="+e.Value)
		}
		cmd.Env = env
	}

	t := &terminal{
		cmd:      cmd,
		limit:    limit,
		waitDone: make(chan struct{}),
	}
	cmd.Stdout = terminalWriter{t}
	cmd.Stderr = terminalWriter{t}

	if err := cmd.Start(); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: err.Error()})
		return
	}

	id := c.registerTerminal(t)
	go func() {
		_ = cmd.Wait()
		t.mu.Lock()
		t.finished = true
		t.mu.Unlock()
		close(t.waitDone)
	}()

	_ = c.respond(*msg.ID, map[string]any{"terminalId": id}, nil)
}

func (c *client) handleTerminalOutput(msg *rawMessage) {
	var p struct {
		TerminalID string `json:"terminalId"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	t := c.lookupTerminal(p.TerminalID)
	if t == nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "terminal not found: " + p.TerminalID})
		return
	}
	out, trunc, es := t.snapshot()
	resp := map[string]any{
		"output":    out,
		"truncated": trunc,
	}
	if es != nil {
		resp["exitStatus"] = es
	}
	_ = c.respond(*msg.ID, resp, nil)
}

func (c *client) handleTerminalWaitForExit(ctx context.Context, msg *rawMessage) {
	var p struct {
		TerminalID string `json:"terminalId"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	t := c.lookupTerminal(p.TerminalID)
	if t == nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "terminal not found: " + p.TerminalID})
		return
	}
	select {
	case <-t.waitDone:
		es := processExitStatus(t.cmd.ProcessState)
		_ = c.respond(*msg.ID, es, nil)
	case <-ctx.Done():
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "session canceled"})
	}
}

func (c *client) handleTerminalKill(msg *rawMessage) {
	var p struct {
		TerminalID string `json:"terminalId"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	t := c.lookupTerminal(p.TerminalID)
	if t == nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32000, Message: "terminal not found: " + p.TerminalID})
		return
	}
	if t.cmd != nil && t.cmd.Process != nil {
		_ = t.cmd.Process.Kill()
	}
	_ = c.respond(*msg.ID, map[string]any{}, nil)
}

func (c *client) handleTerminalRelease(msg *rawMessage) {
	var p struct {
		TerminalID string `json:"terminalId"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		_ = c.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	t := c.removeTerminal(p.TerminalID)
	if t == nil {
		// Per spec, releasing an unknown terminal is not necessarily an
		// error. Respond OK to be lenient.
		_ = c.respond(*msg.ID, map[string]any{}, nil)
		return
	}
	if t.cmd != nil && t.cmd.Process != nil {
		_ = t.cmd.Process.Kill()
	}
	_ = c.respond(*msg.ID, map[string]any{}, nil)
}

// terminalCommandLine renders the command + args for log mirroring.
func terminalCommandLine(command string, args []string) string {
	if len(args) == 0 {
		return command
	}
	return command + " " + strings.Join(args, " ")
}
