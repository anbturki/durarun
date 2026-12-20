// Package celfilter adapts cel-go (cel.dev/cel-go) to domain.EventFilter, whose expression
// sees `event` (`event.name`, `event.data`). Programs compile through a bounded cache and
// evaluate under a cost limit, so a hostile payload can't exhaust CPU.
package celfilter

import (
	"encoding/json"
	"fmt"

	"cel.dev/cel-go/cel"
)

// evalCostLimit bounds a single Eval. The wire caps an event at 1 MiB, so this
// is ample for any honest filter while still halting an adversarial one (e.g. a
// comprehension over a giant attacker-supplied array).
const evalCostLimit = 1_000_000

type Filter struct{ programs *programCache }

func New() (*Filter, error) {
	env, err := cel.NewEnv(cel.Variable("event", cel.MapType(cel.StringType, cel.DynType)))
	if err != nil {
		return nil, fmt.Errorf("cel env: %w", err)
	}
	programs, err := newProgramCache(env)
	if err != nil {
		return nil, err
	}
	return &Filter{programs: programs}, nil
}

// CachedPrograms is how many compiled programs the cache currently holds, so a test can
// assert the bound rather than trust the constant.
func (f *Filter) CachedPrograms() int { return f.programs.len() }

func (f *Filter) Valid(expr string) error {
	if expr == "" {
		return nil
	}
	_, err := f.programs.compile(expr)
	return err
}

func (f *Filter) Eval(expr, eventName string, eventData []byte) (bool, error) {
	if expr == "" {
		return true, nil
	}
	prg, err := f.programs.compile(expr)
	if err != nil {
		return false, err
	}
	var data any
	if len(eventData) > 0 {
		if err := json.Unmarshal(eventData, &data); err != nil {
			return false, fmt.Errorf("decode event data: %w", err)
		}
	}
	out, _, err := prg.Eval(map[string]any{"event": map[string]any{"name": eventName, "data": data}})
	if err != nil {
		return false, fmt.Errorf("eval filter: %w", err)
	}
	return boolResult(out)
}
