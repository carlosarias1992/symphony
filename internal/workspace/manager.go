// Package workspace manages per-issue workspace directories and lifecycle hooks.
// Spec: SPEC.md §9.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type Hooks struct {
	AfterCreate  string
	BeforeRun    string
	AfterRun     string
	BeforeRemove string
}

type Manager struct {
	root        string
	hooks       Hooks
	hookTimeout time.Duration
}

type Workspace struct {
	Path       string
	Key        string
	CreatedNow bool
}

func New(root string, hooks Hooks, hookTimeout time.Duration) *Manager {
	return &Manager{root: root, hooks: hooks, hookTimeout: hookTimeout}
}

// Sanitize converts an issue identifier to a workspace directory name.
// Replaces any character outside [A-Za-z0-9._-] with _. Spec: §9.5.
func Sanitize(identifier string) string {
	var b strings.Builder
	b.Grow(len(identifier))
	for _, r := range identifier {
		switch {
		case r >= 'A' && r <= 'Z',
			r >= 'a' && r <= 'z',
			r >= '0' && r <= '9',
			r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}

// Ensure creates or reuses the per-issue workspace, running after_create
// when newly created. Spec: §9.2.
func (m *Manager) Ensure(ctx context.Context, identifier string) (*Workspace, error) {
	key, err := m.makeKey(identifier)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(m.root, key)
	if err := m.validatePath(path); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(m.root, 0o755); err != nil {
		return nil, fmt.Errorf("create workspace root: %w", err)
	}

	createdNow := false
	info, err := os.Stat(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("stat workspace: %w", err)
		}
		if err := os.Mkdir(path, 0o755); err != nil {
			return nil, fmt.Errorf("create workspace: %w", err)
		}
		createdNow = true
	} else if !info.IsDir() {
		return nil, fmt.Errorf("workspace path exists but is not a directory: %s", path)
	}

	ws := &Workspace{Path: path, Key: key, CreatedNow: createdNow}

	if createdNow && m.hooks.AfterCreate != "" {
		if err := m.runHook(ctx, ws, "after_create", m.hooks.AfterCreate); err != nil {
			_ = os.RemoveAll(path)
			return nil, fmt.Errorf("after_create hook: %w", err)
		}
	}
	return ws, nil
}

// BeforeRun runs the before_run hook. Failure is fatal to the run attempt. Spec: §9.4.
func (m *Manager) BeforeRun(ctx context.Context, ws *Workspace) error {
	if m.hooks.BeforeRun == "" {
		return nil
	}
	return m.runHook(ctx, ws, "before_run", m.hooks.BeforeRun)
}

// AfterRun runs the after_run hook. Failures are logged and ignored. Spec: §9.4.
func (m *Manager) AfterRun(ctx context.Context, ws *Workspace) {
	if m.hooks.AfterRun == "" {
		return
	}
	if err := m.runHook(ctx, ws, "after_run", m.hooks.AfterRun); err != nil {
		slog.Warn("after_run hook failed", "workspace_key", ws.Key, "err", err)
	}
}

// Remove tears down a workspace, running before_remove first. Used for
// terminal-state cleanup. Spec: §9.4 (before_remove), §8.6.
func (m *Manager) Remove(ctx context.Context, identifier string) error {
	key, err := m.makeKey(identifier)
	if err != nil {
		return err
	}
	path := filepath.Join(m.root, key)
	if err := m.validatePath(path); err != nil {
		return err
	}

	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat workspace: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("workspace path is not a directory: %s", path)
	}

	ws := &Workspace{Path: path, Key: key}
	if m.hooks.BeforeRemove != "" {
		if err := m.runHook(ctx, ws, "before_remove", m.hooks.BeforeRemove); err != nil {
			slog.Warn("before_remove hook failed", "workspace_key", key, "err", err)
		}
	}
	if err := os.RemoveAll(path); err != nil {
		return fmt.Errorf("remove workspace: %w", err)
	}
	return nil
}

func (m *Manager) makeKey(identifier string) (string, error) {
	key := Sanitize(identifier)
	if key == "" || key == "." || key == ".." {
		return "", fmt.Errorf("invalid workspace key from identifier %q", identifier)
	}
	return key, nil
}

func (m *Manager) validatePath(path string) error {
	absRoot, err := filepath.Abs(m.root)
	if err != nil {
		return fmt.Errorf("resolve root: %w", err)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve path: %w", err)
	}
	rel, err := filepath.Rel(absRoot, absPath)
	if err != nil {
		return fmt.Errorf("path %q outside root %q: %w", absPath, absRoot, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("path %q escapes root %q", absPath, absRoot)
	}
	return nil
}

func (m *Manager) runHook(ctx context.Context, ws *Workspace, name, script string) error {
	timeoutCtx, cancel := context.WithTimeout(ctx, m.hookTimeout)
	defer cancel()

	cmd := exec.CommandContext(timeoutCtx, "bash", "-lc", script)
	cmd.Dir = ws.Path

	out, err := cmd.CombinedOutput()
	if err != nil {
		if errors.Is(timeoutCtx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("%s timed out after %s: %s", name, m.hookTimeout, strings.TrimSpace(string(out)))
		}
		return fmt.Errorf("%s: %w (output: %s)", name, err, strings.TrimSpace(string(out)))
	}
	return nil
}
