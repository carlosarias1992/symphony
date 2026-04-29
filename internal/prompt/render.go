// Package prompt renders the WORKFLOW.md template body into a per-issue prompt.
// Spec: SPEC.md §5.4, §12.
//
// This is a minimal {{ var }} substituter, not a full Liquid engine. It
// supports {{ issue.<field> }} and {{ attempt }} placeholders with strict
// variable checking. {% block %} tags and pipeline filters are rejected.
package prompt

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"symphony/internal/tracker"
)

const fallbackTemplate = "You are working on an issue from the tracker."

var placeholderRe = regexp.MustCompile(`\{\{\s*([^{}]+?)\s*\}\}`)

// Render applies template to (iss, attempt) and returns the rendered prompt.
// Empty templates fall back to a minimal default. Spec: §5.4.
func Render(template string, iss tracker.Issue, attempt int) (string, error) {
	if strings.TrimSpace(template) == "" {
		return fallbackTemplate, nil
	}
	if strings.Contains(template, "{%") {
		return "", errors.New("template: {% block tags not supported")
	}

	var renderErr error
	out := placeholderRe.ReplaceAllStringFunc(template, func(match string) string {
		if renderErr != nil {
			return match
		}
		sub := placeholderRe.FindStringSubmatch(match)
		val, err := resolve(sub[1], iss, attempt)
		if err != nil {
			renderErr = err
			return match
		}
		return val
	})
	if renderErr != nil {
		return "", renderErr
	}
	return out, nil
}

func resolve(expr string, iss tracker.Issue, attempt int) (string, error) {
	if strings.Contains(expr, "|") {
		return "", fmt.Errorf("template: filters not supported in %q", expr)
	}
	parts := strings.Split(expr, ".")
	switch parts[0] {
	case "attempt":
		if len(parts) > 1 {
			return "", fmt.Errorf("template: attempt has no fields, got %q", expr)
		}
		if attempt <= 0 {
			return "", nil
		}
		return fmt.Sprintf("%d", attempt), nil
	case "issue":
		if len(parts) != 2 {
			return "", fmt.Errorf("template: bad issue field reference %q", expr)
		}
		return resolveIssue(parts[1], iss)
	default:
		return "", fmt.Errorf("template: unknown variable %q", expr)
	}
}

func resolveIssue(field string, iss tracker.Issue) (string, error) {
	switch field {
	case "id":
		return iss.ID, nil
	case "identifier":
		return iss.Identifier, nil
	case "title":
		return iss.Title, nil
	case "description":
		return iss.Description, nil
	case "state":
		return iss.State, nil
	case "url":
		return iss.URL, nil
	case "branch_name":
		return iss.BranchName, nil
	case "priority":
		if iss.Priority == nil {
			return "", nil
		}
		return fmt.Sprintf("%d", *iss.Priority), nil
	case "labels":
		return strings.Join(iss.Labels, ", "), nil
	default:
		return "", fmt.Errorf("template: unknown issue field %q", field)
	}
}
