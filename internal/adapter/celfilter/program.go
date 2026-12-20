package celfilter

import (
	"fmt"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"github.com/maypok86/otter/v2"
)

// programCacheSize bounds the compiled programs one env holds. A trigger filter used to
// come only from a registered workflow, a finite admin-controlled set, so an
// unbounded map was safe. An approval rule comes from a form, where every save
// of an edited rule is a new key that would never be collected, and the Builder will
// register triggers the same way - so both envs evict.
const programCacheSize = 1024

// programCache compiles an expression against one env and keeps the hot programs. Every
// entry is derived from its key, so evicting one costs a recompile and nothing else.
type programCache struct {
	env      *cel.Env
	compiled *otter.Cache[string, cel.Program]
}

func newProgramCache(env *cel.Env) (*programCache, error) {
	compiled, err := otter.New(&otter.Options[string, cel.Program]{MaximumSize: programCacheSize})
	if err != nil {
		return nil, fmt.Errorf("cel program cache: %w", err)
	}
	return &programCache{env: env, compiled: compiled}, nil
}

// compile type-checks expr against the env, which is what refuses an undeclared name
// here rather than at evaluation: CEL itself defines an unbound name as a runtime error,
// and only cel-go's checker (env.Compile, never env.Parse) turns it into a compile one.
func (c *programCache) compile(expr string) (cel.Program, error) {
	if prg, ok := c.compiled.GetIfPresent(expr); ok {
		return prg, nil
	}
	ast, iss := c.env.Compile(expr)
	if iss != nil && iss.Err() != nil {
		return nil, fmt.Errorf("compile %q: %w", expr, iss.Err())
	}
	prg, err := c.env.Program(ast, cel.CostLimit(evalCostLimit))
	if err != nil {
		return nil, fmt.Errorf("program %q: %w", expr, err)
	}
	c.compiled.Set(expr, prg)
	return prg, nil
}

// len runs the pending maintenance first: otter may "temporarily exceed the threshold
// while evicting" (Options.MaximumSize), so EstimatedSize alone can read above programCacheSize.
func (c *programCache) len() int {
	c.compiled.CleanUp()
	return c.compiled.EstimatedSize()
}

func boolResult(out ref.Val) (bool, error) {
	if out.Type() != types.BoolType {
		return false, fmt.Errorf("expression result is %s, want bool", out.Type())
	}
	return out.Value().(bool), nil
}
