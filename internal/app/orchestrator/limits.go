package orchestrator

import (
	"context"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

func (o *Orchestrator) namespaceLimits(ctx context.Context, namespaceID string) (domain.NamespaceLimits, error) {
	if o.deps.Namespaces == nil {
		return domain.NamespaceLimits{}, nil
	}
	ns, err := o.deps.Namespaces.Namespace(ctx, namespaceID)
	if err != nil {
		return domain.NamespaceLimits{}, err
	}
	return ns.Limits, nil
}

// expiredBeforeStart cancels a run still queued past its start deadline; it never ran,
// so nothing is invoked.
func (o *Orchestrator) expiredBeforeStart(ctx context.Context, run domain.Run, now time.Time) (bool, error) {
	if o.deps.Expiries == nil || run.Status != domain.RunQueued {
		return false, nil
	}
	expiresAt, err := o.deps.Expiries.RunExpiresAt(ctx, run.ID)
	if err != nil || expiresAt == nil || now.Before(*expiresAt) {
		return false, err
	}
	if err := o.deps.Store.CancelRun(ctx, run.ID); err != nil {
		return true, err
	}
	o.runEvents.Finished(ctx, run, domain.RunCancelled, "")
	return true, nil
}

func limitFailure(code domain.RunFailureCode, message string) protocol.StepError {
	return protocol.StepError{Message: message, Code: string(code)}
}

// outlived reports a run older than its namespace's longest run (0 is no limit).
func outlived(run domain.Run, limits domain.NamespaceLimits, now time.Time) bool {
	return limits.MaxRunDuration > 0 && now.Sub(run.StartedAt) > limits.MaxRunDuration
}

// limitExceeded checks the pass the runner returned against the namespace's limits
// before any of it is recorded; zero limits are unlimited.
func limitExceeded(run domain.Run, steps []domain.Step, ops []protocol.Opcode, limits domain.NamespaceLimits, now time.Time) *limitBreach {
	known := map[string]bool{}
	state := 0
	for _, st := range steps {
		known[st.Name] = true
		state += len(st.Output)
	}
	for _, op := range ops {
		if op.Op == protocol.OpStepRun && op.Error == nil {
			state += len(op.Data)
			if limits.MaxStepOutputBytes > 0 && len(op.Data) > limits.MaxStepOutputBytes {
				return &limitBreach{step: op, error: limitFailure(domain.RunFailureOutputTooLarge, "a step's output is above its namespace's limit")}
			}
		}
		known[op.Name] = true
		if wake, sleeps := sleepEnd(op, now); sleeps && limits.MaxSleep > 0 && wake.Sub(run.StartedAt) > limits.MaxSleep {
			return &limitBreach{error: limitFailure(domain.RunFailureRunDurationExceeded, "a sleep ends past the run's longest life")}
		}
	}
	switch {
	case limits.MaxStepsPerRun > 0 && len(known) > limits.MaxStepsPerRun:
		return &limitBreach{error: limitFailure(domain.RunFailureStepLimitExceeded, "the run has more steps than its namespace allows")}
	case limits.MaxRunStateBytes > 0 && state > limits.MaxRunStateBytes:
		return &limitBreach{error: limitFailure(domain.RunFailureStateTooLarge, "the run's state is above its namespace's limit")}
	}
	return nil
}

// oversizePass is the breach of a reply the transport could not read whole: the step the
// cap cut fails when the reply named it, else the run alone.
func oversizePass(err *domain.OutputTooLargeError) limitBreach {
	return limitBreach{
		step:  protocol.Opcode{Op: protocol.OpStepRun, Name: err.Step},
		error: limitFailure(domain.RunFailureOutputTooLarge, err.Error()),
	}
}

// limitBreach is the failure a limit sets; step is the step it fails, when one does.
type limitBreach struct {
	step  protocol.Opcode
	error protocol.StepError
}

func sleepEnd(op protocol.Opcode, now time.Time) (time.Time, bool) {
	switch op.Op {
	case protocol.OpSleep:
		return now.Add(time.Duration(op.SleepMs) * time.Millisecond), true
	case protocol.OpSleepUntil:
		return time.UnixMilli(op.SleepUntilMs), true
	}
	return time.Time{}, false
}

// failForLimit records the step a limit failed, non-retriably, then fails the run.
func (o *Orchestrator) failForLimit(ctx context.Context, run domain.Run, def domain.WorkflowDefinition, steps []domain.Step, breach limitBreach) (Outcome, error) {
	if breach.step.Name != "" {
		index := newStepIndexer(steps)(breach.step.Name)
		attempt := stepAttempt(steps, breach.step.Name)
		if _, err := o.recordFailedStep(ctx, run.ID, breach.step, index, attempt, breach.error.Message); err != nil {
			return Outcome{}, err
		}
	}
	return o.terminalFailure(ctx, run, def, breach.error)
}
