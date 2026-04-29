// Package gemini drives the Gemini CLI as a subprocess to satisfy agent.Runner.
//
// Approach: each Start spawns one `gemini` invocation in the workspace dir,
// passes the rendered prompt as the final argv, and streams stdout+stderr
// lines back as events. Multi-turn continuation within a single subprocess is
// not implemented; the orchestrator handles continuation by scheduling a fresh
// dispatch after a successful turn (Spec §7.1).
package gemini

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"symphony/internal/agent"
)

type Runner struct {
	// Command is the gemini binary, e.g. "gemini" or "/usr/local/bin/gemini".
	Command string
	// Args precede the prompt in argv. Default ["-p"]. Customize for flags
	// like "--yolo" or "--no-confirm".
	Args []string
	// Mirror, when set, receives a copy of every stdout/stderr line so the
	// operator can see what gemini is doing live. Default os.Stderr.
	Mirror io.Writer
}

func New(command string) *Runner {
	return &Runner{
		Command: command,
		Args:    []string{"--yolo", "-p"},
		Mirror:  os.Stderr,
	}
}

func (r *Runner) Start(ctx context.Context, p agent.StartParams) (agent.Session, error) {
	sctx, cancel := context.WithCancel(ctx)

	var argv []string
	if p.Resume {
		argv = append(argv, "-r", "latest")
	}
	argv = append(argv, r.Args...)
	argv = append(argv, p.Prompt)
	cmd := exec.CommandContext(sctx, r.Command, argv...)
	cmd.Dir = p.WorkspacePath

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

	s := &session{
		events: make(chan agent.Event, 32),
		cmd:    cmd,
		cancel: cancel,
		mirror: r.Mirror,
		issue:  p.Issue.Identifier,
		done:   make(chan struct{}),
	}

	s.streamWG.Add(2)
	go s.streamLines(sctx, stdout, agent.EventNotification)
	go s.streamLines(sctx, stderr, agent.EventOther)

	go s.shepherd(sctx)

	s.send(sctx, agent.Event{
		Type:      agent.EventSessionStarted,
		Timestamp: time.Now(),
		Message:   p.Issue.Identifier,
	})

	return s, nil
}

type session struct {
	events chan agent.Event
	cmd    *exec.Cmd
	cancel context.CancelFunc
	mirror io.Writer
	issue  string

	streamWG sync.WaitGroup
	done     chan struct{}
}

func (s *session) Events() <-chan agent.Event { return s.events }

func (s *session) Continue(ctx context.Context, prompt string) error {
	return errors.New("gemini: in-session continuation not implemented; orchestrator handles continuation via fresh dispatch")
}

func (s *session) Stop() error {
	s.cancel()
	<-s.done
	return nil
}

func (s *session) streamLines(ctx context.Context, r io.ReadCloser, evt agent.EventType) {
	defer s.streamWG.Done()
	defer r.Close()

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 10*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if s.mirror != nil {
			fmt.Fprintf(s.mirror, "[%s] %s\n", s.issue, line)
		}
		s.send(ctx, agent.Event{Type: evt, Timestamp: time.Now(), Message: line})
	}
}

func (s *session) shepherd(ctx context.Context) {
	defer close(s.done)
	defer close(s.events)

	waitErr := s.cmd.Wait()
	s.streamWG.Wait()

	var ev agent.Event
	switch {
	case waitErr == nil:
		ev = agent.Event{Type: agent.EventTurnCompleted, Timestamp: time.Now()}
	case ctx.Err() != nil:
		ev = agent.Event{Type: agent.EventTurnCancelled, Timestamp: time.Now(), Message: ctx.Err().Error()}
	default:
		ev = agent.Event{Type: agent.EventTurnFailed, Timestamp: time.Now(), Message: waitErr.Error()}
	}
	s.send(ctx, ev)
}

func (s *session) send(ctx context.Context, ev agent.Event) {
	select {
	case s.events <- ev:
	case <-ctx.Done():
	}
}

var _ agent.Runner = (*Runner)(nil)
