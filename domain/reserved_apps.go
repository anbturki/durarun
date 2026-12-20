package domain

import (
	"errors"
	"slices"
)

// ErrReservedApp refuses a start, replay or schedule fire of a reserved app that did not
// come through the embedder's own path.
var ErrReservedApp = errors.New("the app is reserved")

// ReservedApps names the apps only the embedder's own paths register, schedule and start.
// A reserved app's workflow is matched by no other app's name lookup, starts on no
// caller event unless CallerEventStarts says so, and is a child only of its own app's runs.
type ReservedApps interface {
	Names() []string
	// CallerEventStarts reports whether a caller's event may start workflow of the
	// reserved app; an event under a reserved prefix always may.
	CallerEventStarts(app, workflow string) bool
}

// NoReservedApps reserves no app: the choice of an engine whose every app is a caller's.
type NoReservedApps struct{}

func (NoReservedApps) Names() []string                    { return nil }
func (NoReservedApps) CallerEventStarts(_, _ string) bool { return false }

// AppReserved reports whether app is one of reserved's.
func AppReserved(reserved ReservedApps, app string) bool {
	return slices.Contains(reserved.Names(), app)
}

// ModelRefCheck judges the model reference of one agent manifest entry.
type ModelRefCheck interface {
	Check(model, provider, keySource, credential string) error
}

// AnyModelRef takes every model reference: the choice of an engine with no model catalogue.
type AnyModelRef struct{}

func (AnyModelRef) Check(_, _, _, _ string) error { return nil }
