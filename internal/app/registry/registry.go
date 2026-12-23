// Package registry handles runner registration: it persists each workflow
// definition and the app's invoke URL.
package registry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// ErrInvalid wraps every registration validation failure (a malformed cron expression, event
// pattern, flow key, throttle, or step manifest) so the REST layer can map the whole
// class to one HTTP status without duplicating each check's error text.
var ErrInvalid = errors.New("invalid workflow registration")

// ErrCronInvalid is an ErrInvalid for a cron trigger the parser cannot read or that never
// fires, which the connect listener names by its cron.
var ErrCronInvalid = fmt.Errorf("%w: cron trigger", ErrInvalid)

// Deps are the registration collaborators.
// Store is the persistence the registry writes registrations through. The sql store satisfies it.
type Store interface {
	UpsertApp(ctx context.Context, app domain.App) error
	RegisterWorkflow(ctx context.Context, def domain.WorkflowDefinition) error
}

type Deps struct {
	Store   Store
	Runners domain.RunnerRegistry
	Filter  domain.EventFilter
	Cron    domain.CronParser
	// Namespaces reads the namespace's minimum schedule interval a cron trigger is held
	// to; nil enforces the default.
	Namespaces domain.NamespaceReader
	Clock      domain.Clock
	// Reserved names the apps no runner registers. Required.
	Reserved domain.ReservedApps
	// ModelRefs judges each agent manifest entry's model reference. Required.
	ModelRefs domain.ModelRefCheck
}

// Registrar upserts workflow definitions and runner endpoints.
type Registrar struct{ deps Deps }

func New(d Deps) *Registrar {
	if d.Reserved == nil || d.ModelRefs == nil {
		panic("registry: Deps.Reserved and Deps.ModelRefs are required")
	}
	return &Registrar{deps: d}
}

// Register records the app's invoke URL and each of its workflows. Idempotent:
// a runner may re-register on every startup. Every workflow's triggers are
// validated (CEL filters compiled, cron expressions parsed) before any are
// persisted, so one bad trigger rejects the whole request rather than leaving a
// partial registration.
func (r *Registrar) Register(ctx context.Context, namespaceID string, req protocol.RegisterRequest) error {
	if err := validateRunnerURL(req.URL); err != nil {
		return err
	}
	if domain.AppReserved(r.deps.Reserved, req.App) {
		return fmt.Errorf("%w: app %q is reserved", ErrInvalid, req.App)
	}
	limits, err := domain.NamespaceLimitsOf(ctx, r.deps.Namespaces, namespaceID)
	if err != nil {
		return fmt.Errorf("registry: namespace limits: %w", err)
	}
	defs, err := r.definitionsOf(namespaceID, req, newCronChecks(limits, r.deps.Clock.Now()))
	if err != nil {
		return err
	}
	if err := r.deps.Store.UpsertApp(ctx, domain.App{NamespaceID: namespaceID, Name: req.App}); err != nil {
		return err
	}
	// The runner's endpoint and workflow set land BEFORE the definitions, and that order
	// is load-bearing. The runner's workflow set is what makes it a dispatch candidate:
	// the engine never routes a run to a runner that did not register the workflow. A
	// definition is what makes a workflow triggerable. Publishing the definition first
	// would advertise a workflow (in GET /workflows and every reader) that briefly has
	// no capable runner, so an event fired off that signal creates a run with nothing to
	// dispatch to, and it parks until a later pass finds the runner. The reverse gap is
	// inert: a runner offering a workflow that has no definition can be triggered by nothing.
	workflows := make([]string, 0, len(defs))
	for _, def := range defs {
		workflows = append(workflows, def.Name)
	}
	if err := r.deps.Runners.Register(ctx, runnerOf(namespaceID, req, workflows)); err != nil {
		return err
	}
	for _, def := range defs {
		if err := r.deps.Store.RegisterWorkflow(ctx, def); err != nil {
			return err
		}
	}
	return nil
}

func runnerOf(namespaceID string, req protocol.RegisterRequest, workflows []string) domain.RunnerRegistration {
	return domain.RunnerRegistration{
		NamespaceID:    namespaceID,
		App:            req.App,
		RunnerID:       req.Runner,
		URL:            req.URL,
		Workflows:      workflows,
		Runtime:        req.Runtime,
		Language:       req.Language,
		SDKName:        req.SDKName,
		Version:        req.Version,
		Framework:      req.Framework,
		Region:         req.Region,
		BuildID:        req.BuildID,
		MaxConcurrency: req.MaxConcurrency,
		KeyID:          req.KeyID,
	}
}

// definitionsOf validates every workflow of the request and maps it to its definition.
func (r *Registrar) definitionsOf(namespaceID string, req protocol.RegisterRequest, crons *cronChecks) ([]domain.WorkflowDefinition, error) {
	defs := make([]domain.WorkflowDefinition, 0, len(req.Workflows))
	for _, wf := range req.Workflows {
		triggers, err := r.triggersFromWire(wf, crons)
		if err != nil {
			return nil, err
		}
		if err := r.validateWorkflow(wf); err != nil {
			return nil, err
		}
		defs = append(defs, domain.WorkflowDefinition{
			Name:        wf.Name,
			NamespaceID: namespaceID,
			App:         req.App,
			Triggers:    triggers,
			Retry:       retryFromWire(wf.Retry),
			Flow:        flowFromWire(wf),
			OnFailure:   wf.OnFailure,
			Steps:       stepsFromWire(wf.Steps),
			Tools:       toolsFromWire(wf.Tools),
			Agents:      agentsFromWire(wf.Agents),
		})
	}
	return defs, nil
}

func (r *Registrar) validateWorkflow(wf protocol.RegisterWorkflow) error {
	checks := []func(protocol.RegisterWorkflow) error{
		validateStepManifest, validateToolManifest, r.validateAgentManifest, validateFlowKeys, ValidateFlowControl,
	}
	for _, check := range checks {
		if err := check(wf); err != nil {
			return err
		}
	}
	return nil
}

// triggersFromWire validates and maps a workflow's wire triggers to domain form.
// An empty result is left as-is: the store synthesizes the implicit "trigger by
// the workflow's own name" so the matchable-by-name invariant holds everywhere. A cron
// trigger is held to the namespace's minimum schedule interval and schedule cap by crons.
func (r *Registrar) triggersFromWire(wf protocol.RegisterWorkflow, crons *cronChecks) ([]domain.Trigger, error) {
	out := make([]domain.Trigger, 0, len(wf.Triggers))
	for _, t := range wf.Triggers {
		switch {
		case t.Cron != "":
			trigger, err := r.cronTrigger(wf.Name, t, crons)
			if err != nil {
				return nil, err
			}
			out = append(out, trigger)
		case t.Event != "":
			if err := validateEventPattern(t.Event); err != nil {
				return nil, fmt.Errorf("workflow %q: %w", wf.Name, err)
			}
			if err := r.deps.Filter.Valid(t.If); err != nil {
				return nil, fmt.Errorf("%w: workflow %q filter %q: %w", ErrInvalid, wf.Name, t.If, err)
			}
			out = append(out, domain.Trigger{Kind: domain.TriggerEvent, EventPattern: t.Event, If: t.If})
		default:
			return nil, fmt.Errorf("%w: workflow %q: trigger declares neither event nor cron", ErrInvalid, wf.Name)
		}
	}
	return out, nil
}

// validateEventPattern enforces the wildcard rule: a "*" is allowed only as the
// final character (a trailing prefix glob), so patterns stay trivially matchable.
func validateEventPattern(pattern string) error {
	if pattern == "" {
		return fmt.Errorf("%w: event trigger has an empty event name", ErrInvalid)
	}
	if i := strings.IndexByte(pattern, '*'); i >= 0 && i != len(pattern)-1 {
		return fmt.Errorf("%w: event pattern %q: \"*\" is allowed only as the final character", ErrInvalid, pattern)
	}
	return nil
}

func retryFromWire(rc *protocol.RetryConfig) domain.RetryPolicy {
	if rc == nil || rc.MaxAttempts <= 0 {
		return domain.DefaultRetryPolicy()
	}
	return domain.NewRetryPolicy(rc.MaxAttempts, rc.Backoff, rc.InitialDelayMs, rc.MaxDelayMs)
}

func flowFromWire(wf protocol.RegisterWorkflow) domain.FlowControl {
	var fc domain.FlowControl
	if c := wf.Concurrency; c != nil {
		fc.Concurrency = &domain.Concurrency{Limit: c.Limit, Key: c.Key}
	}
	if t := wf.Throttle; t != nil {
		fc.Throttle = &domain.Rate{Limit: t.Limit, Per: msToDur(t.PerMs), Key: t.Key}
	}
	if r := wf.RateLimit; r != nil {
		fc.RateLimit = &domain.Rate{Limit: r.Limit, Per: msToDur(r.PerMs), Key: r.Key}
	}
	if d := wf.Debounce; d != nil {
		fc.Debounce = &domain.Debounce{Period: msToDur(d.PeriodMs), Key: d.Key}
	}
	if b := wf.Batch; b != nil {
		fc.Batch = &domain.Batch{MaxSize: b.MaxSize, Timeout: msToDur(b.TimeoutMs), Key: b.Key}
	}
	if p := wf.Priority; p != nil {
		fc.Priority = &domain.Priority{Shift: msToDur(p.ShiftMs)}
	}
	if s := wf.Singleton; s != nil {
		mode := s.Mode
		if mode != domain.SingletonCancel {
			mode = domain.SingletonSkip
		}
		fc.Singleton = &domain.Singleton{Key: s.Key, Mode: mode}
	}
	if i := wf.Idempotency; i != nil {
		period := msToDur(i.PeriodMs)
		if period <= 0 {
			period = domain.DefaultDedupeWindow
		}
		fc.Idempotency = &domain.Idempotency{Key: i.Key, Period: period}
	}
	return fc
}

// validateFlowKeys rejects a structurally-malformed flow-key path at registration
// (fail-fast). A path with an empty segment (a leading/trailing dot or "..") derives to
// "" and would silently collapse every event into the one workflow-global scope, so the
// whole idempotency/debounce/... window shares state. An empty path stays valid (the
// intentional global scope). It cannot catch a well-formed-but-wrong path, only a malformed
// one. Every flow control that carries a derived Key is checked.
func validateFlowKeys(wf protocol.RegisterWorkflow) error {
	type flowKey struct {
		control string
		path    string
	}
	var keys []flowKey
	if c := wf.Concurrency; c != nil {
		keys = append(keys, flowKey{"concurrency", c.Key})
	}
	if t := wf.Throttle; t != nil {
		keys = append(keys, flowKey{"throttle", t.Key})
	}
	if r := wf.RateLimit; r != nil {
		keys = append(keys, flowKey{"rateLimit", r.Key})
	}
	if d := wf.Debounce; d != nil {
		keys = append(keys, flowKey{"debounce", d.Key})
	}
	if b := wf.Batch; b != nil {
		keys = append(keys, flowKey{"batch", b.Key})
	}
	if s := wf.Singleton; s != nil {
		keys = append(keys, flowKey{"singleton", s.Key})
	}
	if i := wf.Idempotency; i != nil {
		keys = append(keys, flowKey{"idempotency", i.Key})
	}
	for _, k := range keys {
		if !domain.ValidKeyPath(k.path) {
			return fmt.Errorf("%w: workflow %q %s key path %q is invalid: path segments must not be empty", ErrInvalid, wf.Name, k.control, k.path)
		}
	}
	return nil
}

// Manifest bounds keep the advisory step manifest cheap to store and render: it is
// metadata on every registration, so an unbounded entry count or name length is a cheap
// storage/log amplification vector (same rationale as protocol.MaxNameLen).
const (
	maxManifestEntries = 500
	maxManifestNameLen = 256
)

// stepsFromWire maps the wire manifest to domain form. Nil in -> nil out, so a workflow
// that declared no manifest stays exactly as before.
func stepsFromWire(entries []protocol.StepManifestEntry) []domain.StepManifest {
	if len(entries) == 0 {
		return nil
	}
	out := make([]domain.StepManifest, 0, len(entries))
	for _, e := range entries {
		out = append(out, domain.StepManifest{Name: e.Name, Description: e.Description, Hidden: e.Hidden})
	}
	return out
}

// validateStepManifest rejects a malformed manifest at registration (fail-fast, so the
// SDK author sees the error). Shape only: a bounded entry count, non-empty and
// length-bounded names, and no duplicate names (a duplicate would make the name-join a
// declared step is diffed by ambiguous). This never enforces that the manifest predicts
// execution - the manifest is advisory.
func validateStepManifest(wf protocol.RegisterWorkflow) error {
	if len(wf.Steps) == 0 {
		return nil
	}
	if len(wf.Steps) > maxManifestEntries {
		return fmt.Errorf("%w: workflow %q steps: at most %d entries", ErrInvalid, wf.Name, maxManifestEntries)
	}
	seen := make(map[string]struct{}, len(wf.Steps))
	for _, e := range wf.Steps {
		if e.Name == "" {
			return fmt.Errorf("%w: workflow %q steps: an entry has an empty name", ErrInvalid, wf.Name)
		}
		if len(e.Name) > maxManifestNameLen {
			return fmt.Errorf("%w: workflow %q steps: name %q exceeds %d chars", ErrInvalid, wf.Name, e.Name, maxManifestNameLen)
		}
		if _, dup := seen[e.Name]; dup {
			return fmt.Errorf("%w: workflow %q steps: duplicate name %q", ErrInvalid, wf.Name, e.Name)
		}
		seen[e.Name] = struct{}{}
	}
	return nil
}

// toolManifestSources is the closed set a manifest entry's Source must belong to. Kept
// as a set literal (not protocol.ToolManifestSource, since the wire layer stays a plain
// string - Go has no exhaustiveness-checked string enum) so validateToolManifest can
// reject anything else.
var toolManifestSources = map[string]struct{}{"declared": {}, "mcpServer": {}}

// toolsFromWire maps the wire manifest to domain form. Nil in -> nil out, so a workflow
// that declared no manifest stays exactly as before.
func toolsFromWire(entries []protocol.ToolManifestEntry) []domain.ToolManifest {
	if len(entries) == 0 {
		return nil
	}
	out := make([]domain.ToolManifest, 0, len(entries))
	for _, e := range entries {
		out = append(out, domain.ToolManifest{
			Name:             e.Name,
			Description:      e.Description,
			InputSchema:      e.InputSchema,
			OutputSchema:     e.OutputSchema,
			Annotations:      e.Annotations,
			RequiresApproval: e.RequiresApproval,
			Approval:         e.Approval,
			Integration:      e.Integration,
			AgentID:          e.AgentID,
			Source:           e.Source,
		})
	}
	return out
}

// validateToolManifest rejects a malformed manifest at registration, the same shape of
// check as validateStepManifest: a bounded entry count, non-empty and length-bounded
// names, a Source in the closed set, and no duplicate name within the same AgentID (the
// actual collision domain a model sees - two agents in one workflow may legitimately
// declare tools sharing a name). This never enforces that the manifest predicts what the
// agent offers at run time - the manifest is advisory (an offered tool absent here
// still runs, and an entry here the agent no longer offers never blocks a run).
func validateToolManifest(wf protocol.RegisterWorkflow) error {
	if len(wf.Tools) == 0 {
		return nil
	}
	if len(wf.Tools) > maxManifestEntries {
		return fmt.Errorf("%w: workflow %q tools: at most %d entries", ErrInvalid, wf.Name, maxManifestEntries)
	}
	seen := make(map[string]map[string]struct{}, len(wf.Tools))
	for _, e := range wf.Tools {
		if e.Name == "" {
			return fmt.Errorf("%w: workflow %q tools: an entry has an empty name", ErrInvalid, wf.Name)
		}
		if len(e.Name) > maxManifestNameLen {
			return fmt.Errorf("%w: workflow %q tools: name %q exceeds %d chars", ErrInvalid, wf.Name, e.Name, maxManifestNameLen)
		}
		if _, ok := toolManifestSources[e.Source]; !ok {
			return fmt.Errorf("%w: workflow %q tools: %q has an unknown source %q", ErrInvalid, wf.Name, e.Name, e.Source)
		}
		byName, ok := seen[e.AgentID]
		if !ok {
			byName = make(map[string]struct{})
			seen[e.AgentID] = byName
		}
		if _, dup := byName[e.Name]; dup {
			return fmt.Errorf("%w: workflow %q tools: duplicate name %q", ErrInvalid, wf.Name, e.Name)
		}
		byName[e.Name] = struct{}{}
	}
	return nil
}

// agentsFromWire maps the wire agent manifest to domain form. Nil in -> nil out, so a
// workflow that declared no manifest stays exactly as before.
func agentsFromWire(entries []protocol.AgentManifestEntry) []domain.AgentManifest {
	if len(entries) == 0 {
		return nil
	}
	out := make([]domain.AgentManifest, 0, len(entries))
	for _, e := range entries {
		out = append(out, domain.AgentManifest{
			ID:            e.ID,
			Model:         e.Model,
			Provider:      e.Provider,
			KeySource:     e.KeySource,
			Credential:    e.Credential,
			Strategy:      e.Strategy,
			MaxIterations: e.MaxIterations,
			MaxApprovals:  e.MaxApprovals,
			MaxTokens:     e.MaxTokens,
			Temperature:   e.Temperature,
			Approval:      e.Approval,
			Output:        e.Output,
			Context:       e.Context,
			StopWhen:      e.StopWhen,
			Tools:         e.Tools,
			McpServers:    e.McpServers,
			Guardrails:    e.Guardrails,
		})
	}
	return out
}

// validateAgentManifest rejects a malformed manifest at registration, the same shape of
// check as validateToolManifest: a bounded entry count, non-empty and length-bounded
// ids, and no duplicate id (an id is the loop's step id, so two entries sharing one
// would make the tool manifest's AgentID ambiguous). It never enforces that the manifest
// predicts what the workflow's agents do at run time - the manifest is advisory.
func (r *Registrar) validateAgentManifest(wf protocol.RegisterWorkflow) error {
	if len(wf.Agents) == 0 {
		return nil
	}
	if len(wf.Agents) > maxManifestEntries {
		return fmt.Errorf("%w: workflow %q agents: at most %d entries", ErrInvalid, wf.Name, maxManifestEntries)
	}
	seen := make(map[string]struct{}, len(wf.Agents))
	for _, e := range wf.Agents {
		if e.ID == "" {
			return fmt.Errorf("%w: workflow %q agents: an entry has an empty id", ErrInvalid, wf.Name)
		}
		if len(e.ID) > maxManifestNameLen {
			return fmt.Errorf("%w: workflow %q agents: id %q exceeds %d chars", ErrInvalid, wf.Name, e.ID, maxManifestNameLen)
		}
		if _, dup := seen[e.ID]; dup {
			return fmt.Errorf("%w: workflow %q agents: duplicate id %q", ErrInvalid, wf.Name, e.ID)
		}
		if err := r.deps.ModelRefs.Check(e.Model, e.Provider, e.KeySource, e.Credential); err != nil {
			return fmt.Errorf("%w: workflow %q agents: entry %q: %w", ErrInvalid, wf.Name, e.ID, err)
		}
		seen[e.ID] = struct{}{}
	}
	return nil
}

func msToDur(ms int64) time.Duration { return time.Duration(ms) * time.Millisecond }

// validateRunnerURL accepts only a domain.RunnerConnScheme pseudo-URL: a socket the
// connect gateway already holds. Callers have no HTTP registration path, so an
// http(s) URL here is a caller trying to make the engine dial an address of its choosing.
func validateRunnerURL(raw string) error {
	if !strings.HasPrefix(raw, domain.RunnerConnScheme) {
		return fmt.Errorf("%w: runner url %q: only a connected runner can register", ErrInvalid, raw)
	}
	return nil
}
