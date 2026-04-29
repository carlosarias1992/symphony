package config

import (
	"errors"
	"testing"
)

func TestDefaults(t *testing.T) {
	c, err := Load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Polling.IntervalMS != 30000 {
		t.Errorf("polling default: got %d, want 30000", c.Polling.IntervalMS)
	}
	if c.Agent.MaxConcurrent != 10 {
		t.Errorf("max_concurrent default: got %d, want 10", c.Agent.MaxConcurrent)
	}
	if c.Runner.Command != "gemini" {
		t.Errorf("runner.command default: got %q, want gemini", c.Runner.Command)
	}
	if got, want := len(c.Tracker.ActiveStates), 2; got != want {
		t.Errorf("active_states default len: got %d, want %d", got, want)
	}
	if c.Hooks.TimeoutMS != 60000 {
		t.Errorf("hooks.timeout_ms default: got %d, want 60000", c.Hooks.TimeoutMS)
	}
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("TEST_API_KEY", "secret-token")
	yaml := []byte(`tracker:
  kind: linear
  api_key: $TEST_API_KEY
  project_slug: foo
`)
	c, err := Load(yaml)
	if err != nil {
		t.Fatal(err)
	}
	if c.Tracker.APIKey != "secret-token" {
		t.Errorf("api_key: got %q, want %q", c.Tracker.APIKey, "secret-token")
	}
}

func TestEnvExpansionMissingVar(t *testing.T) {
	yaml := []byte(`tracker:
  kind: linear
  api_key: $UNSET_VAR
  project_slug: foo
`)
	c, err := Load(yaml)
	if err != nil {
		t.Fatal(err)
	}
	if c.Tracker.APIKey != "" {
		t.Errorf("unset var should expand to empty, got %q", c.Tracker.APIKey)
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantErr error
	}{
		{"missing kind", ``, ErrMissingTrackerKind},
		{"unsupported kind", "tracker:\n  kind: jira\n", ErrUnsupportedTrackerKind},
		{"linear missing key", "tracker:\n  kind: linear\n  project_slug: x\n", ErrMissingTrackerAPIKey},
		{"linear missing slug", "tracker:\n  kind: linear\n  api_key: tok\n", ErrMissingProjectSlug},
		{"memory ok", "tracker:\n  kind: memory\n", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := Load([]byte(tc.yaml))
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			err = c.Validate()
			if tc.wantErr == nil {
				if err != nil {
					t.Errorf("got error %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("got %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestPathExpansion(t *testing.T) {
	t.Setenv("HOME", "/home/test")
	yaml := []byte(`workspace:
  root: ~/symphony_ws
`)
	c, err := Load(yaml)
	if err != nil {
		t.Fatal(err)
	}
	if c.Workspace.Root != "/home/test/symphony_ws" {
		t.Errorf("got %q, want /home/test/symphony_ws", c.Workspace.Root)
	}
}
