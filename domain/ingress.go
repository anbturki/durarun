package domain

// IngressKind names the transport an inbound source receives from. Inbound sources are an
// extension point: each new transport declares itself here rather than being branched on
// inline. Closed set: a new transport adds a constant here and to IngressKinds, and needs
// no edit to an existing source's code.
//
// This enum is never persisted - it describes what a BUILT transport guarantees - so a
// removed transport leaves no member behind for the sake of stored rows.
type IngressKind string

const (
	IngressKindWebhook IngressKind = "webhook"
)

var IngressKinds = []IngressKind{IngressKindWebhook}

func (k IngressKind) Valid() bool {
	return validEnum(k, IngressKinds)
}

// IngressOrdering is the scope within which a transport delivers in order. It is what the
// transport guarantees on the way in and says nothing about what happens afterwards -
// RunOrdering is that, and the two are separate fields because conflating them is how a
// true fact about a transport becomes a false promise about someone's runs.
type IngressOrdering string

const (
	// OrderingNone is no ordering guarantee at all, which is what a set of independent
	// senders posting to a URL gives.
	OrderingNone IngressOrdering = "none"
)

var IngressOrderings = []IngressOrdering{OrderingNone}

func (o IngressOrdering) Valid() bool { return validEnum(o, IngressOrderings) }

// IngressAckModel is how a transport is told a message was handled.
type IngressAckModel string

const (
	// AckNone is a transport with no acknowledgement. It cannot carry the durability
	// promise, so no source of that kind is accepted; the member exists so a refusal can
	// name the reason rather than being a missing case.
	AckNone IngressAckModel = "none"
	// AckSynchronous is the HTTP shape: the response status is the acknowledgement, and
	// there is nothing to acknowledge later.
	AckSynchronous IngressAckModel = "synchronous"
)

var IngressAckModels = []IngressAckModel{AckNone, AckSynchronous}

func (a IngressAckModel) Valid() bool { return validEnum(a, IngressAckModels) }

// IngressRedeliveryOwner is who re-presents a message that was not acknowledged. It decides
// what a retry costs and who has to act for one to happen at all.
type IngressRedeliveryOwner string

const (
	// RedeliverySender is whoever posted, on their own policy. A webhook sender that gives
	// up is the end of it, which is why the inbound delivery log offers a manual replay.
	RedeliverySender IngressRedeliveryOwner = "sender"
)

var IngressRedeliveryOwners = []IngressRedeliveryOwner{RedeliverySender}

func (r IngressRedeliveryOwner) Valid() bool { return validEnum(r, IngressRedeliveryOwners) }

// RunOrdering is what Duraton preserves downstream of ingest, which is a different question
// from what the transport guarantees on the way in.
//
// It is a separate field, and today it is "none" for every transport, because that is the
// truth: runs are admitted from a queue sorted on due time with no creation-order tiebreak,
// and a concurrency key buys mutual exclusion rather than sequence. Rendering a transport's
// ordering without this beside it tells a user a true fact about their transport that
// they will read as a promise about their runs.
type RunOrdering string

const (
	// RunOrderingNone is no ordering across runs. Ordered execution is opt-in work that
	// does not exist yet; when it does, a member is added here rather than this field
	// being quietly reinterpreted.
	RunOrderingNone RunOrdering = "none"
)

var RunOrderings = []RunOrdering{RunOrderingNone}

func (r RunOrdering) Valid() bool { return validEnum(r, RunOrderings) }

// IngressCapabilities is what one transport actually guarantees. Every adapter declares one
// and the API renders it, so a difference between transports is stated rather than hidden
// behind an interface that looks uniform.
type IngressCapabilities struct {
	Kind       IngressKind
	Ordering   IngressOrdering
	AckModel   IngressAckModel
	Redelivery IngressRedeliveryOwner
	// RunOrdering is what survives ingest. See the type: it is deliberately not the same
	// field as Ordering.
	RunOrdering RunOrdering
	// DedupeIDDefault describes what the dedupe id is derived from when a source names no
	// template. It is prose rather than a closed set because it is per-adapter by design:
	// each transport identifies a message differently, so there is no universal formula
	// to enumerate.
	DedupeIDDefault string
	// DedupeIDConfigurable reports whether a source may override that default.
	DedupeIDConfigurable bool
}

// ingressCapabilities is one entry per built ingress kind. A kind with no entry fails the
// domain's own invariant test rather than rendering as an absence.
var ingressCapabilities = map[IngressKind]IngressCapabilities{
	IngressKindWebhook: {
		Kind:                 IngressKindWebhook,
		Ordering:             OrderingNone,
		AckModel:             AckSynchronous,
		Redelivery:           RedeliverySender,
		RunOrdering:          RunOrderingNone,
		DedupeIDDefault:      "none - every accepted request becomes an event unless the source names a dedupe key",
		DedupeIDConfigurable: true,
	},
}

// CapabilitiesFor returns what one ingress kind guarantees.
func CapabilitiesFor(kind IngressKind) (IngressCapabilities, bool) {
	c, known := ingressCapabilities[kind]
	return c, known
}

// AllIngressCapabilities returns every built kind's descriptor, in IngressKinds order so a
// rendering is stable.
func AllIngressCapabilities() []IngressCapabilities {
	all := make([]IngressCapabilities, 0, len(IngressKinds))
	for _, kind := range IngressKinds {
		if c, known := ingressCapabilities[kind]; known {
			all = append(all, c)
		}
	}
	return all
}
