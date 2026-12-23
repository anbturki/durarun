package domain

import (
	"time"
)

// RunnerRegistration is the data a runner sends when it registers an endpoint:
// its routing identity (App, RunnerID, URL), the workflows it can execute, plus
// optional handshake metadata describing the runner (Runtime, Language, SDKName,
// Version, Framework, Region) for the runner list. RunnerID empty means key the endpoint
// by URL.
type RunnerRegistration struct {
	NamespaceID string
	App         string
	RunnerID    string
	URL         string
	// Workflows are the names this runner can execute. It is the runner's full set,
	// not a delta: registration replaces the stored set, so a workflow dropped from
	// the code stops routing to this runner on its next heartbeat.
	Workflows []string
	Runtime   string
	Language  string
	SDKName   string
	Version   string
	Framework string
	Region    string
	// BuildID is the runner's build; MaxConcurrency bounds its
	// invokes in flight, 0 unbounded; KeyID is the API key a connect runner was
	// admitted with.
	BuildID        string
	MaxConcurrency int
	KeyID          string
}

// RunnerEndpoint is one registered runner as the read side sees it. Live is derived at
// read time from the last heartbeat, on the same terms for every endpoint: an HTTP runner
// endpoint re-registers, and a connected runner's gateway refreshes the row while its socket
// answers.
type RunnerEndpoint struct {
	RunnerID  string
	App       string
	URL       string
	Runtime   string
	Language  string
	SDKName   string
	Version   string
	Framework string
	Region    string
	// BuildID is the runner's buildId, else "m:" + the SHA-256 of its canonical manifest.
	// MaxConcurrency 0 means unbounded.
	BuildID        string
	MaxConcurrency int
	DrainingSince  *time.Time
	// KeyID is the API key a connect runner was admitted with.
	KeyID     string
	UpdatedAt time.Time
	Live      bool
}

// RunnerSocket is a connected runner's socket as the engine process holding it sees it:
// when it connected and how many passes it is running now.
type RunnerSocket struct {
	ConnectedAt time.Time
	InFlight    int
}

// ResolvedRunner is the endpoint a route resolved to: the URL to invoke and the
// id of the runner behind it, so the caller can record which runner ran a pass.
type ResolvedRunner struct {
	ID      string
	URL     string
	BuildID string
}

// RunnerKinds answers the transport kind that reaches a runner at url.
type RunnerKinds interface {
	KindOf(url string) RunnerTransportKind
}

// ResidentRunners names the runners no process holds, so none sends a heartbeat: each
// stays live until deleted and is never pruned as stale.
type ResidentRunners interface {
	// URLPrefixes start the address of every resident runner.
	URLPrefixes() []string
	// Apps are the apps whose every runner is resident.
	Apps() []string
}

// NoResidentRunners holds every runner to its heartbeat: the choice of an engine whose
// runners are all processes of their own.
type NoResidentRunners struct{}

func (NoResidentRunners) URLPrefixes() []string { return nil }
func (NoResidentRunners) Apps() []string        { return nil }
