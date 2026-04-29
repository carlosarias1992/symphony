package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"symphony/internal/agent"
	"symphony/internal/agent/acp"
	"symphony/internal/agent/gemini"
	"symphony/internal/agent/noop"
	"symphony/internal/config"
	"symphony/internal/orchestrator"
	"symphony/internal/statusrpc"
	"symphony/internal/tracker"
	"symphony/internal/workflow"
	"symphony/internal/workspace"
)

func main() {
	duration := flag.Duration("duration", 0, "stop after this duration; 0 = run until SIGINT")
	runnerKind := flag.String("runner", "noop", "agent runner: noop, gemini, or acp")
	grpcPort := flag.Int("grpc-port", 0, "expose StatusService gRPC on this port; 0 disables")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	yamlBytes, prompt, err := workflow.Load("WORKFLOW.md")
	if err != nil {
		fatal("load workflow", err)
	}
	cfg, err := config.Load(yamlBytes)
	if err != nil {
		fatal("load config", err)
	}
	if err := cfg.Validate(); err != nil {
		fatal("validate config", err)
	}
	slog.Info("config loaded",
		"tracker", cfg.Tracker.Kind,
		"poll", cfg.PollInterval(),
		"max_concurrent", cfg.Agent.MaxConcurrent,
		"runner", cfg.Runner.Command,
		"prompt_template_bytes", len(prompt))

	seed := []tracker.Issue{
		{ID: "demo-1", Identifier: "DEMO-1", Title: "First demo task", State: "Todo"},
		{ID: "demo-2", Identifier: "DEMO-2", Title: "Second demo task", State: "Todo"},
		{
			ID: "demo-3", Identifier: "DEMO-3", Title: "Blocked task", State: "Todo",
			BlockedBy: []tracker.Blocker{{ID: "demo-1", Identifier: "DEMO-1", State: "Todo"}},
		},
	}
	trk := tracker.NewMemoryClient(cfg.Tracker.ActiveStates, cfg.Tracker.TerminalStates, seed)

	mgr := workspace.New(cfg.Workspace.Root, workspace.Hooks{
		AfterCreate:  cfg.Hooks.AfterCreate,
		BeforeRun:    cfg.Hooks.BeforeRun,
		AfterRun:     cfg.Hooks.AfterRun,
		BeforeRemove: cfg.Hooks.BeforeRemove,
	}, time.Duration(cfg.Hooks.TimeoutMS)*time.Millisecond)

	var runner agent.Runner
	switch *runnerKind {
	case "noop":
		runner = noop.New(500 * time.Millisecond)
	case "gemini":
		runner = gemini.New(cfg.Runner.Command)
		slog.Info("runner selected", "kind", "gemini", "command", cfg.Runner.Command)
	case "acp":
		runner = acp.New(cfg.Runner.Command)
		slog.Info("runner selected", "kind", "acp", "command", cfg.Runner.Command)
	default:
		fatal("unknown runner", errors.New(*runnerKind))
	}

	orch := orchestrator.New(cfg, trk, runner, mgr, prompt, "WORKFLOW.md")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	serverDone := make(chan struct{})
	if *grpcPort > 0 {
		go func() {
			defer close(serverDone)
			if err := statusrpc.Serve(ctx, fmt.Sprintf(":%d", *grpcPort), orch); err != nil {
				slog.Error("grpc status server", "err", err)
			}
		}()
	} else {
		close(serverDone)
	}

	err = orch.Run(ctx)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		fatal("orchestrator", err)
	}
	<-serverDone
	slog.Info("orchestrator stopped")
}

func fatal(msg string, err error) {
	slog.Error(msg, "err", err)
	os.Exit(1)
}
