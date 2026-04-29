// Package noop is a no-op agent.Runner useful for orchestrator dev and tests
// without a real coding agent.
package noop

import (
	"context"
	"errors"
	"sync"
	"time"

	"symphony/internal/agent"
)

type Runner struct {
	Duration time.Duration
}

func New(duration time.Duration) *Runner {
	return &Runner{Duration: duration}
}

func (r *Runner) Start(ctx context.Context, p agent.StartParams) (agent.Session, error) {
	sctx, cancel := context.WithCancel(ctx)
	s := &session{
		events: make(chan agent.Event, 4),
		cancel: cancel,
	}
	s.wg.Add(1)
	go s.run(sctx, p, r.Duration)
	return s, nil
}

type session struct {
	events chan agent.Event
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (s *session) Events() <-chan agent.Event { return s.events }

func (s *session) Continue(ctx context.Context, prompt string) error {
	return errors.New("noop: continuation not supported")
}

func (s *session) Stop() error {
	s.cancel()
	s.wg.Wait()
	return nil
}

func (s *session) run(ctx context.Context, p agent.StartParams, duration time.Duration) {
	defer s.wg.Done()
	defer close(s.events)

	s.send(ctx, agent.Event{Type: agent.EventSessionStarted, Timestamp: time.Now(), Message: p.Issue.Identifier})

	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		s.send(ctx, agent.Event{Type: agent.EventTurnCancelled, Timestamp: time.Now()})
		return
	case <-timer.C:
	}

	s.send(ctx, agent.Event{Type: agent.EventTurnCompleted, Timestamp: time.Now(), Message: "noop done"})
}

func (s *session) send(ctx context.Context, ev agent.Event) {
	select {
	case s.events <- ev:
	case <-ctx.Done():
	}
}

var _ agent.Runner = (*Runner)(nil)
