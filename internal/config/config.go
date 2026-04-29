// Package config exposes the typed runtime config derived from WORKFLOW.md
// front matter. Defaults and env expansion are applied here.
// Spec: SPEC.md §5.3, §6.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Tracker struct {
	Kind           string   `yaml:"kind"`
	Endpoint       string   `yaml:"endpoint"`
	APIKey         string   `yaml:"api_key"`
	ProjectSlug    string   `yaml:"project_slug"`
	ActiveStates   []string `yaml:"active_states"`
	TerminalStates []string `yaml:"terminal_states"`
}

type Polling struct {
	IntervalMS int `yaml:"interval_ms"`
}

type Workspace struct {
	Root string `yaml:"root"`
}

type Hooks struct {
	AfterCreate  string `yaml:"after_create"`
	BeforeRun    string `yaml:"before_run"`
	AfterRun     string `yaml:"after_run"`
	BeforeRemove string `yaml:"before_remove"`
	TimeoutMS    int    `yaml:"timeout_ms"`
}

type Agent struct {
	MaxConcurrent        int            `yaml:"max_concurrent_agents"`
	MaxRetryBackoffMS    int            `yaml:"max_retry_backoff_ms"`
	MaxConcurrentByState map[string]int `yaml:"max_concurrent_agents_by_state"`
	MaxTurns             int            `yaml:"max_turns"`
}

// Runner is the agent driver config. Renamed from spec's `codex` since this
// implementation is agent-agnostic.
type Runner struct {
	Command        string `yaml:"command"`
	TurnTimeoutMS  int    `yaml:"turn_timeout_ms"`
	ReadTimeoutMS  int    `yaml:"read_timeout_ms"`
	StallTimeoutMS int    `yaml:"stall_timeout_ms"`
}

type Config struct {
	Tracker   Tracker   `yaml:"tracker"`
	Polling   Polling   `yaml:"polling"`
	Workspace Workspace `yaml:"workspace"`
	Hooks     Hooks     `yaml:"hooks"`
	Agent     Agent     `yaml:"agent"`
	Runner    Runner    `yaml:"runner"`
}

// Load parses YAML front matter bytes into a Config, applies defaults, and
// resolves $VAR/~ expansion on path-typed fields and the tracker API key.
func Load(yamlBytes []byte) (*Config, error) {
	var c Config
	if len(yamlBytes) > 0 {
		if err := yaml.Unmarshal(yamlBytes, &c); err != nil {
			return nil, fmt.Errorf("config parse: %w", err)
		}
	}
	c.applyDefaults()
	c.resolveEnv()
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Tracker.Kind == "linear" && c.Tracker.Endpoint == "" {
		c.Tracker.Endpoint = "https://api.linear.app/graphql"
	}
	if len(c.Tracker.ActiveStates) == 0 {
		c.Tracker.ActiveStates = []string{"Todo", "In Progress"}
	}
	if len(c.Tracker.TerminalStates) == 0 {
		c.Tracker.TerminalStates = []string{"Closed", "Cancelled", "Canceled", "Duplicate", "Done"}
	}
	if c.Polling.IntervalMS == 0 {
		c.Polling.IntervalMS = 30000
	}
	if c.Workspace.Root == "" {
		c.Workspace.Root = filepath.Join(os.TempDir(), "symphony_workspaces")
	}
	if c.Hooks.TimeoutMS <= 0 {
		c.Hooks.TimeoutMS = 60000
	}
	if c.Agent.MaxConcurrent == 0 {
		c.Agent.MaxConcurrent = 10
	}
	if c.Agent.MaxRetryBackoffMS == 0 {
		c.Agent.MaxRetryBackoffMS = 300000
	}
	if c.Agent.MaxTurns == 0 {
		c.Agent.MaxTurns = 20
	}
	if c.Agent.MaxConcurrentByState == nil {
		c.Agent.MaxConcurrentByState = map[string]int{}
	}
	if c.Runner.Command == "" {
		c.Runner.Command = "gemini"
	}
	if c.Runner.TurnTimeoutMS == 0 {
		c.Runner.TurnTimeoutMS = 3600000
	}
	if c.Runner.ReadTimeoutMS == 0 {
		c.Runner.ReadTimeoutMS = 5000
	}
	if c.Runner.StallTimeoutMS == 0 {
		c.Runner.StallTimeoutMS = 300000
	}
}

func (c *Config) resolveEnv() {
	c.Tracker.APIKey = expandSingleVar(c.Tracker.APIKey)
	c.Workspace.Root = expandPath(c.Workspace.Root)
}

// expandSingleVar resolves a literal `$VAR_NAME` reference to the env value.
// A non-`$`-prefixed string is returned unchanged. Spec: §5.3.1.
func expandSingleVar(v string) string {
	if !strings.HasPrefix(v, "$") {
		return v
	}
	return os.Getenv(strings.TrimPrefix(v, "$"))
}

func expandPath(p string) string {
	if p == "" {
		return p
	}
	switch {
	case p == "~":
		if home, err := os.UserHomeDir(); err == nil {
			p = home
		}
	case strings.HasPrefix(p, "~/"):
		if home, err := os.UserHomeDir(); err == nil {
			p = filepath.Join(home, p[2:])
		}
	}
	return os.ExpandEnv(p)
}

func (c *Config) PollInterval() time.Duration {
	return time.Duration(c.Polling.IntervalMS) * time.Millisecond
}

var (
	ErrMissingTrackerKind     = errors.New("tracker.kind is required")
	ErrUnsupportedTrackerKind = errors.New("tracker.kind unsupported")
	ErrMissingTrackerAPIKey   = errors.New("tracker.api_key is required")
	ErrMissingProjectSlug     = errors.New("tracker.project_slug is required")
	ErrMissingRunnerCommand   = errors.New("runner.command is required")
)

// Validate runs the dispatch preflight checks. Spec: SPEC.md §6.3.
func (c *Config) Validate() error {
	if c.Tracker.Kind == "" {
		return ErrMissingTrackerKind
	}
	switch c.Tracker.Kind {
	case "memory", "buganizer", "linear":
	default:
		return fmt.Errorf("%w: %s", ErrUnsupportedTrackerKind, c.Tracker.Kind)
	}
	if c.Tracker.Kind != "memory" {
		if c.Tracker.APIKey == "" {
			return ErrMissingTrackerAPIKey
		}
		if c.Tracker.ProjectSlug == "" {
			return ErrMissingProjectSlug
		}
	}
	if c.Runner.Command == "" {
		return ErrMissingRunnerCommand
	}
	return nil
}
