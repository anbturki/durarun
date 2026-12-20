package domain

import "encoding/json"

// ForkSpec is the one declared change a fork-compare run applies: on the named AI Step, a
// different Model and/or Prompt and/or Params (a {temperature, maxTokens, ...} object the
// SDK merges into the generate opts). At least Step is set. The change is applied
// runner-side: it rides the invoke ctx to the SDK, which overrides the matching step when it
// re-executes. Presence of a ForkSpec on a run marks it a SHADOW fork: its outbound side
// effects (emit / webhook / child spawn) render as steps but do not deliver, so re-running a
// finished run to compare a change is safe.
//
// Prompt IS persisted, in workflow_run.fork_spec - a documented, bounded exception to the
// rule that no prompt text is stored, which every other prompt-carrying field honours. It has to be: the orchestrator rebuilds
// the override from the stored row on every pass (invoke_request.go forkOverride), so a run
// that outlives one pass would otherwise re-execute unchanged. It is not served to clients -
// forkDTO reports only that a prompt changed.
type ForkSpec struct {
	Step   string          `json:"step"`
	Model  string          `json:"model,omitempty"`
	Prompt string          `json:"prompt,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
}
