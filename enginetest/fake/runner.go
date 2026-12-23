package fake

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"

	"github.com/anbturki/durarun/protocol"
)

// ScriptStep is one step a Runner replays: a sleep (SleepMs>0), an absolute
// sleep (SleepUntilMs>0), a waitForEvent (WaitEvent set), or a run (Data).
// FailFirst makes a run step emit an error opcode for its first N executions
// before succeeding, so retry behavior can be exercised.
type ScriptStep struct {
	Name         string
	SleepMs      int64
	SleepUntilMs int64
	WaitEvent    string
	TimeoutMs    int64
	ChildName    string
	ChildApp     string
	ChildRunner  string
	ChildData    string
	ChildTags    map[string]string
	EmitEvent    string
	EmitApp      string
	EmitData     string
	// ApproveTool (set) makes the step an approval gate: the run parks in
	// needs_attention until a decision. ApproveRisk/ApproveArgs/ApproveTimeoutMs
	// carry the gate's risk, proposed args, and escalation timeout;
	// ApproveAllow narrows the verbs the decider is offered;
	// ApproveIf/ApproveMinRisk carry the declarative rule and ApproveIteration the
	// agent loop turn the call was made on.
	ApproveTool      string
	ApproveRisk      string
	ApproveArgs      string
	ApproveTimeoutMs int64
	ApproveOnTimeout string
	ApproveAllow     []string
	ApproveIf        string
	ApproveMinRisk   string
	ApproveIteration int64
	Data             string
	// Input is the StepRun's recorded input (the opt-in step.run(id, input, fn) form).
	Input     string
	FailFirst int
	// NonRetriable makes a FailFirst error opcode carry retriable=false; RetryAfterMs,
	// when >0, sets the retry-after override. Both exercise step retry control.
	NonRetriable bool
	RetryAfterMs int64
}

// Runner is a faithful replay double: given the incoming memo map, it emits the
// first scripted step not yet present, exactly as a real SDK would. It records
// how many times each run step was actually executed (opcode emitted), so tests
// can assert a completed step is never re-run after a restart.
type Runner struct {
	steps []ScriptStep
	final string

	onFailure      []ScriptStep
	onFailureFinal string

	mu           sync.Mutex
	execs        map[string]int
	onFailureErr *protocol.StepError
	sourceRunIDs []string
}

// NewRunner builds a replay runner for the given step script and final result.
func NewRunner(steps []ScriptStep, final string) *Runner {
	return &Runner{steps: steps, final: final, execs: map[string]int{}}
}

// WithOnFailure scripts the handler the runner replays when invoked with the
// onFailure flag, returning the runner for chaining.
func (r *Runner) WithOnFailure(steps []ScriptStep, final string) *Runner {
	r.onFailure = steps
	r.onFailureFinal = final
	return r
}

// OnFailureError returns the terminal error the onFailure invocation carried, or
// nil if the runner was never invoked in onFailure mode.
func (r *Runner) OnFailureError() *protocol.StepError {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.onFailureErr
}

// InvokeSourceRunIDs is the ctx.sourceRunId of every invoke, in order.
func (r *Runner) InvokeSourceRunIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.sourceRunIDs...)
}

// Invoke implements domain.RunnerClient.
func (r *Runner) Invoke(_ context.Context, _ /* namespaceID */ string, _ string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	script, final := r.steps, r.final
	r.mu.Lock()
	r.sourceRunIDs = append(r.sourceRunIDs, req.Ctx.SourceRunID)
	r.mu.Unlock()
	if req.Ctx.OnFailure {
		r.mu.Lock()
		r.onFailureErr = req.Ctx.Error
		r.mu.Unlock()
		script, final = r.onFailure, r.onFailureFinal
	}
	for _, st := range script {
		id := protocol.HashStepID(st.Name)
		if _, done := req.Steps[id]; done {
			continue
		}
		if st.SleepMs > 0 {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{Op: protocol.OpSleep, ID: id, Name: st.Name, SleepMs: st.SleepMs},
			}}, nil
		}
		if st.SleepUntilMs > 0 {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{Op: protocol.OpSleepUntil, ID: id, Name: st.Name, SleepUntilMs: st.SleepUntilMs},
			}}, nil
		}
		if st.WaitEvent != "" {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{Op: protocol.OpWaitForEvent, ID: id, Name: st.Name, EventName: st.WaitEvent, TimeoutMs: st.TimeoutMs},
			}}, nil
		}
		if st.ChildName != "" {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{Op: protocol.OpRunWorkflow, ID: id, Name: st.Name, ChildName: st.ChildName, ChildApp: st.ChildApp, ChildRunner: st.ChildRunner, ChildData: jsonString(st.ChildData), ChildTags: st.ChildTags},
			}}, nil
		}
		if st.EmitEvent != "" {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{Op: protocol.OpEmit, ID: id, Name: st.Name, EventName: st.EmitEvent, TargetApp: st.EmitApp, Data: jsonString(st.EmitData)},
			}}, nil
		}
		if st.ApproveTool != "" {
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{
				{
					Op: protocol.OpApproval, ID: id, Name: st.Name, Tool: st.ApproveTool, Risk: st.ApproveRisk,
					Data: optRawJSON(st.ApproveArgs), TimeoutMs: st.ApproveTimeoutMs, OnTimeout: st.ApproveOnTimeout,
					Allow:      st.ApproveAllow,
					ApprovalIf: st.ApproveIf, ApprovalMinRisk: st.ApproveMinRisk, Iteration: st.ApproveIteration,
				},
			}}, nil
		}
		r.mu.Lock()
		r.execs[st.Name]++
		executed := r.execs[st.Name]
		r.mu.Unlock()
		if executed <= st.FailFirst {
			op := protocol.Opcode{Op: protocol.OpStepRun, ID: id, Name: st.Name, Input: optJSONString(st.Input), Error: &protocol.StepError{
				Message: st.Name + " failed (attempt " + strconv.Itoa(executed) + ")",
			}}
			if st.NonRetriable {
				retriable := false
				op.Retriable = &retriable
			}
			if st.RetryAfterMs > 0 {
				ms := st.RetryAfterMs
				op.RetryAfterMs = &ms
			}
			return protocol.InvokeResult{Opcodes: []protocol.Opcode{op}}, nil
		}
		return protocol.InvokeResult{Opcodes: []protocol.Opcode{
			{Op: protocol.OpStepRun, ID: id, Name: st.Name, Input: optJSONString(st.Input), Data: jsonString(st.Data)},
		}}, nil
	}
	return protocol.InvokeResult{Done: true, Data: jsonString(final)}, nil
}

// Executions returns how many times the named run step was executed.
func (r *Runner) Executions(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.execs[name]
}

func jsonString(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

// optJSONString mirrors the real SDK's input handling: an empty value emits no
// input (nil), so an input-less step.run records SQL NULL, not an empty string.
func optJSONString(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	return jsonString(s)
}

// optRawJSON carries s through as the JSON document it already is, for the opcode
// fields a real runner fills with structured data rather than a string - an approval's
// proposed tool args, which a rule then reads field by field.
func optRawJSON(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	return json.RawMessage(s)
}
