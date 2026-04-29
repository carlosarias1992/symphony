package workspace

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSanitize(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"ABC-123", "ABC-123"},
		{"foo bar", "foo_bar"},
		{"a/b", "a_b"},
		{"x.y_z-1", "x.y_z-1"},
		{"中文", "__"},
		{"DEMO!@#$%", "DEMO_____"},
	}
	for _, c := range cases {
		got := Sanitize(c.in)
		if got != c.want {
			t.Errorf("Sanitize(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestEnsureRejectsDotDot(t *testing.T) {
	m := New(t.TempDir(), Hooks{}, time.Second)
	if _, err := m.Ensure(context.Background(), ".."); err == nil {
		t.Fatal("expected error for '..' identifier")
	}
}

func TestEnsureRejectsEmpty(t *testing.T) {
	m := New(t.TempDir(), Hooks{}, time.Second)
	if _, err := m.Ensure(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty identifier")
	}
}

func TestEnsureCreatesAndReuses(t *testing.T) {
	root := t.TempDir()
	m := New(root, Hooks{}, time.Second)

	ws, err := m.Ensure(context.Background(), "ABC-123")
	if err != nil {
		t.Fatal(err)
	}
	if !ws.CreatedNow {
		t.Error("expected CreatedNow=true on first call")
	}
	want := filepath.Join(root, "ABC-123")
	if ws.Path != want {
		t.Errorf("path: got %q, want %q", ws.Path, want)
	}
	if _, err := os.Stat(ws.Path); err != nil {
		t.Errorf("workspace dir not created: %v", err)
	}

	ws2, err := m.Ensure(context.Background(), "ABC-123")
	if err != nil {
		t.Fatal(err)
	}
	if ws2.CreatedNow {
		t.Error("expected CreatedNow=false on second call")
	}
}

func TestEnsureSanitizesUnsafeIdentifier(t *testing.T) {
	root := t.TempDir()
	m := New(root, Hooks{}, time.Second)

	ws, err := m.Ensure(context.Background(), "foo/bar")
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(root, "foo_bar")
	if ws.Path != want {
		t.Errorf("sanitized path: got %q, want %q", ws.Path, want)
	}
}

func TestRemoveCleansUp(t *testing.T) {
	root := t.TempDir()
	m := New(root, Hooks{}, time.Second)

	ws, err := m.Ensure(context.Background(), "X-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Remove(context.Background(), "X-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ws.Path); !os.IsNotExist(err) {
		t.Errorf("expected workspace removed; stat err = %v", err)
	}
}

func TestAfterCreateHookFires(t *testing.T) {
	root := t.TempDir()
	marker := filepath.Join(root, "marker")
	m := New(root, Hooks{
		AfterCreate: "touch " + marker,
	}, 5*time.Second)

	if _, err := m.Ensure(context.Background(), "Y-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Errorf("after_create did not create marker: %v", err)
	}
}

func TestAfterCreateFailureAborts(t *testing.T) {
	root := t.TempDir()
	m := New(root, Hooks{
		AfterCreate: "exit 1",
	}, 5*time.Second)

	if _, err := m.Ensure(context.Background(), "Z-1"); err == nil {
		t.Fatal("expected after_create failure to abort")
	}
	// Workspace should be cleaned up
	if _, err := os.Stat(filepath.Join(root, "Z-1")); !os.IsNotExist(err) {
		t.Errorf("expected workspace removed after hook failure; stat err = %v", err)
	}
}
