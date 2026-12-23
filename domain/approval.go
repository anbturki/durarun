package domain

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// ApprovalRisk classifies the risk of a tool call awaiting a decision. Closed set:
// a new level adds a constant here and to ApprovalRisks.
type ApprovalRisk string

const (
	RiskLow    ApprovalRisk = "low"
	RiskMedium ApprovalRisk = "medium"
	RiskHigh   ApprovalRisk = "high"
)

// ApprovalRisks is ordered least to most severe; AtLeast reads that order, so a new
// level must be inserted at its severity rather than appended.
var ApprovalRisks = []ApprovalRisk{RiskLow, RiskMedium, RiskHigh}

func (r ApprovalRisk) Valid() bool {
	for _, v := range ApprovalRisks {
		if r == v {
			return true
		}
	}
	return false
}

func (r ApprovalRisk) rank() int {
	for i, v := range ApprovalRisks {
		if r == v {
			return i
		}
	}
	// An unset or unrecognized risk ranks below every named level, so a threshold
	// never fires on a value nobody classified.
	return -1
}

// OrDefault is the risk an unclassified request is stored and judged at. It exists so
// the creation guard and the insert agree: they used to disagree, and a gate written
// with no risk at all passed a floor check as unranked and was then persisted as medium,
// which is above the floor it had just escaped.
func (r ApprovalRisk) OrDefault() ApprovalRisk {
	if r == "" {
		return RiskMedium
	}
	return r
}

// AtLeast reports whether r is as severe as floor.
func (r ApprovalRisk) AtLeast(floor ApprovalRisk) bool {
	return r.rank() >= floor.rank() && r.rank() >= 0
}

// DecidedVia is the surface a decision arrived through. It answers a different
// question from DecidedBy - who - and the two are not substitutable: the same person
// clearing a gate from a signed-in session and from a raw API call is not the same
// evidence, and an auditor asking how a high-risk call was cleared needs the
// difference on the record.
type DecidedVia string

const (
	// DecidedViaSession is an admin UI acting for a signed-in person: a
	// session key naming the acting human. The strongest of them.
	DecidedViaSession DecidedVia = "console"
	// DecidedViaMCP is an agent using a write tool over the MCP endpoint.
	DecidedViaMCP DecidedVia = "mcp"
	// DecidedViaAPI is any other authenticated call. A credential decided; no person
	// is named.
	DecidedViaAPI DecidedVia = "api"
	// DecidedViaTimeout is the clock, not a caller: an approval resolved by its own
	// onTimeout action. Nobody decided, so an auditor reading "approved via timeout"
	// is being told something quite different from "approved via session".
	DecidedViaTimeout DecidedVia = "timeout"
	// DecidedViaRule is a declarative approval rule that declined to raise the gate at
	// all, so the call ran with no decider. It reads beside timeout: both name a
	// mechanism standing where a person would otherwise be named.
	DecidedViaRule DecidedVia = "rule"
	// DecidedViaUnrecorded covers a row decided before this column existed. It claims
	// nothing, which is different from claiming the weakest surface.
	DecidedViaUnrecorded DecidedVia = "unrecorded"
)

var DecidedViaValues = []DecidedVia{
	DecidedViaSession,
	DecidedViaMCP,
	DecidedViaAPI,
	DecidedViaTimeout,
	DecidedViaRule,
	DecidedViaUnrecorded,
}

func (v DecidedVia) Valid() bool { return validEnum(v, DecidedViaValues) }

// ApprovalStatus is the closed lifecycle of an approval: pending awaits a first
// decision; escalated is a pending approval whose timeout elapsed (still awaiting a
// decision, now from the escalation target); approved and denied are terminal
// decisions; cancelled is terminal without a decision.
type ApprovalStatus string

const (
	ApprovalPending   ApprovalStatus = "pending"
	ApprovalEscalated ApprovalStatus = "escalated"
	ApprovalApproved  ApprovalStatus = "approved"
	ApprovalDenied    ApprovalStatus = "denied"
	// ApprovalCancelled closes an approval whose run went terminal before anyone
	// decided: the gate can never be decided now, so it must leave the inbox rather
	// than offer a decision the run can no longer accept. Terminal, but not a decision
	// (nobody approved or denied it), so it is excluded from IsDecision.
	ApprovalCancelled ApprovalStatus = "cancelled"
)

var ApprovalStatuses = []ApprovalStatus{
	ApprovalPending, ApprovalEscalated, ApprovalApproved, ApprovalDenied, ApprovalCancelled,
}

// OpenApprovalStatuses is the closed set of statuses that still await a decision. The
// inbox listing, the decide guard (IsOpen), and the terminal-run sweep all read this
// one set, so a new open status can never be visible to one and invisible to another.
var OpenApprovalStatuses = []ApprovalStatus{ApprovalPending, ApprovalEscalated}

func (s ApprovalStatus) Valid() bool {
	for _, v := range ApprovalStatuses {
		if s == v {
			return true
		}
	}
	return false
}

// IsOpen reports whether the approval still awaits a decision, so the run it parked
// stays suspended.
func (s ApprovalStatus) IsOpen() bool {
	for _, v := range OpenApprovalStatuses {
		if s == v {
			return true
		}
	}
	return false
}

// IsDecision reports whether the status is a terminal decision (approved or denied),
// the only statuses a decision may apply.
func (s ApprovalStatus) IsDecision() bool {
	return s == ApprovalApproved || s == ApprovalDenied
}

// HitlDecision is what the decider actually did, which is a different question from
// where the approval's lifecycle ended: approve and edit both end at approved, reject
// and respond both end at denied. It is a field beside ApprovalStatus rather than a
// widening of it - the inbox listing, the decide guard and the terminal-run sweep all
// read the status set, and none of them cares which verb was used.
type HitlDecision string

const (
	// DecisionApprove executes the tool with the args the model proposed.
	DecisionApprove HitlDecision = "approve"
	// DecisionEdit executes the tool with the decider's args instead.
	DecisionEdit HitlDecision = "edit"
	// DecisionReject refuses the call. The reason returns to the model as the tool's
	// result, so the agent can act on the refusal rather than retry it blindly.
	DecisionReject HitlDecision = "reject"
	// DecisionRespond refuses the call and answers in its place: the decider's
	// response becomes the tool result. The human did the tool's job.
	DecisionRespond HitlDecision = "respond"
)

var HitlDecisions = []HitlDecision{
	DecisionApprove, DecisionEdit, DecisionReject, DecisionRespond,
}

func (d HitlDecision) Valid() bool { return validEnum(d, HitlDecisions) }

// Status is the lifecycle this verb terminates the approval at.
func (d HitlDecision) Status() ApprovalStatus {
	if d == DecisionApprove || d == DecisionEdit {
		return ApprovalApproved
	}
	return ApprovalDenied
}

// Executes reports whether the tool runs. Both refusing verbs resolve the gate without
// it, so a caller never has to enumerate the verbs to know.
func (d HitlDecision) Executes() bool { return d.Status() == ApprovalApproved }

// DeriveDecision reads the verb out of a decision that named only a status - a caller
// on the pre-verb API, and the same derivation the backfill migration applies, so old
// and new callers land the same verb by construction rather than by agreement.
func DeriveDecision(status ApprovalStatus, editedArgs json.RawMessage) HitlDecision {
	if status == ApprovalApproved {
		if len(editedArgs) > 0 {
			return DecisionEdit
		}
		return DecisionApprove
	}
	return DecisionReject
}

// OnTimeout is what happens when an approval's deadline passes undecided. Escalate is
// the default, so an approval that names no action behaves exactly as every approval did
// before this field existed.
//
// There is deliberately no "skip": ctx.step.approval resolves to a decision the author
// branches on, so "continue past the gate without running the tool" is already reject,
// and "continue as though it ran" is approve. A third member would resolve the step to
// nothing and break every author who reads the result.
type OnTimeout string

const (
	// OnTimeoutEscalate flips the approval to escalated and notifies the escalation
	// target. It stays open and the run stays suspended: a deadline marks the request
	// overdue, it does not decide it.
	OnTimeoutEscalate OnTimeout = "escalate"
	// OnTimeoutApprove executes the tool with the proposed args. Refused at creation
	// for a request a human would have had to clear - see ValidateOnTimeout.
	OnTimeoutApprove OnTimeout = "approve"
	// OnTimeoutReject refuses the call, and the model reads the deadline as the reason.
	OnTimeoutReject OnTimeout = "reject"
	// OnTimeoutFail fails the parked step and the run with it, for a gate whose whole
	// purpose is that the work must not proceed unattended.
	OnTimeoutFail OnTimeout = "fail"
)

var OnTimeouts = []OnTimeout{OnTimeoutEscalate, OnTimeoutApprove, OnTimeoutReject, OnTimeoutFail}

func (o OnTimeout) Valid() bool { return validEnum(o, OnTimeouts) }

// Decision is the verb a timeout resolution records. Escalate and fail resolve no
// decision - one keeps waiting, the other never got one - so both report empty.
func (o OnTimeout) Decision() HitlDecision {
	switch o {
	case OnTimeoutApprove:
		return DecisionApprove
	case OnTimeoutReject:
		return DecisionReject
	case OnTimeoutEscalate, OnTimeoutFail:
		return ""
	}
	return ""
}

// SystemTimeoutActor is the DecidedBy of every timeout resolution. A resolution the
// clock made must never carry an empty decider, which would read as an unattributed
// human, nor a person's name.
const SystemTimeoutActor = "system:timeout"

// AllowsDecision reports whether a request offering allow permits this verb. An empty
// allow offers every verb.
func AllowsDecision(allow []HitlDecision, d HitlDecision) bool {
	if len(allow) == 0 {
		return true
	}
	for _, v := range allow {
		if v == d {
			return true
		}
	}
	return false
}

// ValidateOnTimeout refuses the configurations where a deadline would decide something
// nobody was allowed to decide unattended. humanFloor is the admin's configured
// human-decider floor, empty when none is set.
//
// An unattended auto-approval is the exact failure a gate exists to prevent, so this
// runs when the approval is created rather than when the deadline arrives - by then the
// run has already parked and the author has no way to learn.
func ValidateOnTimeout(o OnTimeout, risk ApprovalRisk, allow []HitlDecision, humanFloor ApprovalRisk) error {
	if o != "" && !o.Valid() {
		return fmt.Errorf("%w: unknown onTimeout %q", ErrInvalidApproval, o)
	}
	if o == OnTimeoutApprove {
		if risk.AtLeast(RiskHigh) {
			return fmt.Errorf("%w: onTimeout approve is refused on a high-risk request", ErrInvalidApproval)
		}
		// The floor stops a credential clearing a gate at or above it, and a deadline
		// is not a human either - without this the clock could do what an API key may
		// not.
		if humanFloor.Valid() && risk.AtLeast(humanFloor) {
			return fmt.Errorf("%w: onTimeout approve is refused at or above the configured human-decider floor %q",
				ErrInvalidApproval, humanFloor)
		}
	}
	if d := o.Decision(); d != "" && !AllowsDecision(allow, d) {
		return fmt.Errorf("%w: onTimeout %q needs %q in allow", ErrInvalidApproval, o, d)
	}
	return nil
}

// ApprovalRaisedBy is why an open gate exists: a declarative rule singled this call
// out, or the request gates every call. Closed set, and deliberately not carried on a
// decision - it answers "how do I stop the next one", not "who cleared this one".
//
// The empty value is a third state, not a default: a row written before the engine
// recorded this genuinely has no origin on record, and a reader must render nothing
// rather than call it a request it has no evidence for.
type ApprovalRaisedBy string

const (
	// RaisedByRequest is a gate with no rule: it fires on every call, so the only way to
	// stop the next one is to stop asking for the gate.
	RaisedByRequest ApprovalRaisedBy = "request"
	// RaisedByRule is a gate a rule raised: the call met a condition or a risk floor, so
	// the next one is stopped by changing the rule.
	RaisedByRule ApprovalRaisedBy = "rule"
)

var ApprovalRaisedByValues = []ApprovalRaisedBy{RaisedByRequest, RaisedByRule}

func (r ApprovalRaisedBy) Valid() bool { return validEnum(r, ApprovalRaisedByValues) }

// SystemRuleActor is the DecidedBy of a call an approval rule declined to gate. It
// reads beside SystemTimeoutActor: neither is a person, and an auditor asking who let a
// tool run must not find an empty decider, which would read as an unattributed human.
const SystemRuleActor = "system:rule"

// ApprovalRule is the declarative condition deciding whether a tool call raises a gate
// at all. Both fields are optional, and an empty rule gates every call - which is what
// requiresApproval: true has always meant, so no tool written before this changes.
type ApprovalRule struct {
	// If is a CEL expression over ApprovalRuleInput; empty always gates.
	If string
	// MinRisk is a floor on the request's risk; empty imposes none.
	MinRisk ApprovalRisk
}

// ApprovalRuleInput is the closed environment a rule is evaluated against. Adding a
// name here means declaring it in the adapter's env too, or an author who writes it
// gets a compile error instead of a value.
type ApprovalRuleInput struct {
	Tool string
	// Args is the model's proposed arguments, raw JSON. Every number in it reaches CEL
	// as a double, so a threshold on one is a double comparison.
	Args json.RawMessage
	Risk ApprovalRisk
	// Iteration is the agent loop's turn, 0 on a path with no loop. Always bound, so
	// `iteration > 3` is false off a loop rather than a runtime error - which, on a rule
	// that fails closed, would gate every call.
	Iteration int64
}

func (r ApprovalRule) Valid(cond ApprovalCondition) error {
	if r.MinRisk != "" && !r.MinRisk.Valid() {
		return fmt.Errorf("%w: unknown minRisk %q", ErrInvalidApproval, r.MinRisk)
	}
	return cond.Valid(r.If)
}

// Fires reports whether the rule raises the gate. The risk floor and the condition are
// a conjunction resolved here, in the one place: evaluating half of a rule somewhere
// else would put half the verdict where the run cannot see it.
func (r ApprovalRule) Fires(cond ApprovalCondition, in ApprovalRuleInput) (bool, error) {
	if r.MinRisk != "" && !in.Risk.AtLeast(r.MinRisk) {
		return false, nil
	}
	return cond.Eval(r.If, in)
}

// RaisedBy names why a gate this rule raised exists. An empty rule gates every call,
// which is exactly what a request with no rule at all does, so it reads as a request
// rather than as a rule that happened to say yes.
func (r ApprovalRule) RaisedBy() ApprovalRaisedBy {
	if r.If == "" && r.MinRisk == "" {
		return RaisedByRequest
	}
	return RaisedByRule
}

// ApprovalVerdict is one submitted decision, before the engine has decided which half
// the caller meant. A caller names either the verb or (on the pre-verb API) the status.
type ApprovalVerdict struct {
	Decision   HitlDecision
	Status     ApprovalStatus
	EditedArgs json.RawMessage
	Reason     string
	Response   json.RawMessage
}

// Resolve fills in whichever half was omitted and rejects the combinations whose only
// other outcome would be silently dropping something the caller sent.
func (v ApprovalVerdict) Resolve() (HitlDecision, ApprovalStatus, error) {
	decision, err := v.verb()
	if err != nil {
		return "", "", err
	}
	if decision == DecisionRespond && len(v.Response) == 0 {
		return "", "", fmt.Errorf("%w: respond needs a response", ErrInvalidApprovalDecision)
	}
	if decision != DecisionRespond && len(v.Response) > 0 {
		return "", "", fmt.Errorf("%w: only respond carries a response", ErrInvalidApprovalDecision)
	}
	if decision == DecisionApprove && len(v.EditedArgs) > 0 {
		return "", "", fmt.Errorf("%w: approve runs the proposed args, edit runs yours", ErrInvalidApprovalDecision)
	}
	return decision, decision.Status(), nil
}

func (v ApprovalVerdict) verb() (HitlDecision, error) {
	if v.Decision == "" {
		if !v.Status.IsDecision() {
			return "", ErrInvalidApprovalDecision
		}
		return DeriveDecision(v.Status, v.EditedArgs), nil
	}
	if !v.Decision.Valid() {
		return "", ErrInvalidApprovalDecision
	}
	// A caller sending both must agree with itself; taking the verb and ignoring a
	// contradicting status would resolve the gate the opposite way to what was asked.
	if v.Status != "" && v.Status != v.Decision.Status() {
		return "", fmt.Errorf("%w: decision %q does not end at status %q", ErrInvalidApprovalDecision, v.Decision, v.Status)
	}
	return v.Decision, nil
}

// Approval is a tool call a run parked on, awaiting a human decision. While it is
// open the run is suspended in needs_attention (checkpoint kept, no worker); the
// decision resumes it. Workflow and App are read-populated from the parked run
// (empty on the create path).
type Approval struct {
	ID          string
	NamespaceID string
	RunID       string
	StepName    string
	Tool        string
	Args        json.RawMessage
	Risk        ApprovalRisk
	Policy      string
	Summary     string
	Context     string
	EscalatesTo string
	// Allow narrows what this reviewer may do with this request. Empty means every
	// verb: the producer decides per request, so one tool can be approve-or-reject
	// only while another allows edits.
	Allow       []HitlDecision
	Status      ApprovalStatus
	RequestedAt time.Time
	// ExpiresAt is the deadline (RequestedAt + the policy timeout); nil when the
	// approval carries no timeout and so waits indefinitely.
	ExpiresAt *time.Time
	// OnTimeout is what the deadline does. Never empty on a stored row - the column
	// defaults to escalate, which is what every approval did before it existed.
	OnTimeout OnTimeout
	DecidedAt *time.Time
	DecidedBy string
	// DecidedVia is the surface the decision arrived through; unrecorded on a row
	// decided before the column existed.
	DecidedVia DecidedVia
	// RaisedBy is why the gate exists; empty on a row stored before it was recorded,
	// which is unknown rather than "request".
	RaisedBy ApprovalRaisedBy
	// Decision is the verb the decider used; empty while the approval is still open.
	Decision HitlDecision
	// Reason is why the call was refused, carried to the model on a reject.
	Reason string
	// Response is the decider's answer standing in for the tool's output, on respond.
	Response json.RawMessage
	// EditedArgs is the approve-with-edits override recorded on decision; nil unless
	// the decider changed the tool args.
	EditedArgs json.RawMessage
	Workflow   string
	App        string
}

// CreateApprovalInput is what a run supplies when it parks for a decision. ID is
// caller-generated (IDGen); the row is created pending.
type CreateApprovalInput struct {
	ID          string
	NamespaceID string
	RunID       string
	StepName    string
	Tool        string
	Args        json.RawMessage
	Risk        ApprovalRisk
	Policy      string
	Summary     string
	Context     string
	EscalatesTo string
	Allow       []HitlDecision
	RequestedAt time.Time
	ExpiresAt   *time.Time
	// OnTimeout is optional; empty means escalate, matching the column default.
	OnTimeout OnTimeout
	// RaisedBy is why the gate exists. Optional: a caller that does not know stores
	// nothing, which is not the same as claiming the call always gates.
	RaisedBy ApprovalRaisedBy
}

// CloseApprovalInput closes an approval whose deadline fails the run, and fails its
// parked step with Error.
type CloseApprovalInput struct {
	ID          string
	NamespaceID string
	Error       protocol.StepError
}

// ApprovalDecision is the payload a decided approval writes onto its parked step's
// output; the SDK's step.approval() resolves to this shape on resume. Args is the
// effective args (the decider's edits when changed, else the proposed args). Reason
// and Response are what make a refusal actionable: the model reads why it was refused,
// or reads the answer a human gave in the tool's place.
type ApprovalDecision struct {
	Status    ApprovalStatus  `json:"status"`
	Decision  HitlDecision    `json:"decision"`
	Args      json.RawMessage `json:"args,omitempty"`
	DecidedBy string          `json:"decidedBy,omitempty"`
	// DecidedVia is the surface behind DecidedBy. It is the only record an ungated
	// call has: a rule that declines to raise the gate writes no approval row, so the
	// step payload is where "a rule decided this" has to be readable.
	DecidedVia DecidedVia      `json:"decidedVia,omitempty"`
	Reason     string          `json:"reason,omitempty"`
	Response   json.RawMessage `json:"response,omitempty"`
}

// DecideApprovalInput applies a decision to an open approval. Status must be a
// terminal decision (IsDecision). EditedArgs, when non-nil, overrides the proposed
// args on the resolved decision (approve-with-edits); nil resolves with the original.
// NamespaceID scopes the decision to the caller's tenant so the store never mutates a
// row outside it, independent of any caller-side ownership pre-check.
type DecideApprovalInput struct {
	ID          string
	NamespaceID string
	Status      ApprovalStatus
	Decision    HitlDecision
	DecidedBy   string
	DecidedVia  DecidedVia
	EditedArgs  json.RawMessage
	Reason      string
	Response    json.RawMessage
	DecidedAt   time.Time
}

// ParkApprovalInput is the atomic park a run performs when it hits an approval gate:
// the approval row to create, the waiting step to record, and (implied) the run's
// transition to needs_attention - all in one transaction so a crash mid-park leaves
// no half-state. Approval.ID is deterministic per (run, step, attempt), so a replay
// after a crash reuses the row rather than creating a duplicate.
type ParkApprovalInput struct {
	Approval CreateApprovalInput
	Step     StartStepInput
}

// ListApprovalsOptions filters the inbox listing (namespace-scoped). Status "" lists
// every status; RunID scopes to one run's approvals.
type ListApprovalsOptions struct {
	NamespaceID string
	Status      ApprovalStatus
	RunID       string
	Limit       int
}
