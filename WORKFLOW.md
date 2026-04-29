---
tracker:
  kind: memory
  active_states: ["Todo", "In Progress"]
  terminal_states: ["Closed", "Done", "Cancelled"]
polling:
  interval_ms: 2000
workspace:
  root: /tmp/symphony_workspaces
hooks:
  timeout_ms: 60000
agent:
  max_concurrent_agents: 3
  max_retry_backoff_ms: 300000
runner:
  command: gemini
  turn_timeout_ms: 3600000
  read_timeout_ms: 5000
  stall_timeout_ms: 300000
---

# Issue: {{ issue.identifier }} — {{ issue.title }}

You are working on the following issue:

**Title:** {{ issue.title }}

**Description:**

{{ issue.description }}

When you are done, leave the issue in the `Human Review` state with a link to the PR.
