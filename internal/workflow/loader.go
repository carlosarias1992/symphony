// Package workflow loads WORKFLOW.md: YAML front matter + Markdown prompt body.
// Spec: SPEC.md §5.
package workflow

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

var (
	ErrMissing = errors.New("missing_workflow_file")
	ErrParse   = errors.New("workflow_parse_error")
)

// Load reads WORKFLOW.md at path and splits it into front-matter YAML bytes
// and the trimmed Markdown prompt body. The YAML bytes are passed to the
// config layer for typed parsing.
func Load(path string) (frontMatter []byte, prompt string, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, "", fmt.Errorf("%w: %s", ErrMissing, path)
		}
		return nil, "", fmt.Errorf("read workflow: %w", err)
	}
	return Split(data)
}

// Split is the pure version of Load that operates on already-read bytes.
func Split(data []byte) (frontMatter []byte, prompt string, err error) {
	content := string(data)
	if !strings.HasPrefix(content, "---") {
		return nil, strings.TrimSpace(content), nil
	}
	rest := strings.TrimPrefix(content, "---")
	rest = strings.TrimPrefix(rest, "\n")
	end := strings.Index(rest, "\n---")
	if end < 0 {
		return nil, "", fmt.Errorf("%w: front matter not closed", ErrParse)
	}
	yamlPart := rest[:end]
	body := rest[end+len("\n---"):]
	body = strings.TrimPrefix(body, "\n")
	return []byte(yamlPart), strings.TrimSpace(body), nil
}
