package prompt

import (
	"strings"
	"testing"

	"symphony/internal/tracker"
)

func TestRenderBasic(t *testing.T) {
	iss := tracker.Issue{
		Identifier:  "ABC-1",
		Title:       "foo",
		Description: "bar",
	}
	out, err := Render("[{{ issue.identifier }}] {{ issue.title }}\n\n{{ issue.description }}", iss, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := "[ABC-1] foo\n\nbar"
	if out != want {
		t.Errorf("got %q, want %q", out, want)
	}
}

func TestRenderUnknownIssueField(t *testing.T) {
	_, err := Render("{{ issue.bogus }}", tracker.Issue{}, 0)
	if err == nil {
		t.Fatal("expected error for unknown issue field")
	}
}

func TestRenderUnknownVariable(t *testing.T) {
	_, err := Render("{{ bogus }}", tracker.Issue{}, 0)
	if err == nil {
		t.Fatal("expected error for unknown top-level variable")
	}
}

func TestRenderEmptyTemplateUsesFallback(t *testing.T) {
	out, err := Render("", tracker.Issue{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "tracker") {
		t.Errorf("expected fallback prompt, got %q", out)
	}
}

func TestRenderRejectsBlockTags(t *testing.T) {
	_, err := Render("{% if foo %}x{% endif %}", tracker.Issue{}, 0)
	if err == nil {
		t.Fatal("expected error for {% block %} tags")
	}
}

func TestRenderRejectsFilters(t *testing.T) {
	_, err := Render("{{ issue.title | upcase }}", tracker.Issue{}, 0)
	if err == nil {
		t.Fatal("expected error for filter pipeline")
	}
}

func TestRenderAttempt(t *testing.T) {
	out, err := Render("attempt={{ attempt }}", tracker.Issue{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if out != "attempt=" {
		t.Errorf("attempt 0 should render empty, got %q", out)
	}
	out, _ = Render("attempt={{ attempt }}", tracker.Issue{}, 3)
	if out != "attempt=3" {
		t.Errorf("attempt 3 should render '3', got %q", out)
	}
}

func TestRenderLabels(t *testing.T) {
	iss := tracker.Issue{Labels: []string{"backend", "urgent"}}
	out, err := Render("{{ issue.labels }}", iss, 0)
	if err != nil {
		t.Fatal(err)
	}
	if out != "backend, urgent" {
		t.Errorf("got %q, want 'backend, urgent'", out)
	}
}
