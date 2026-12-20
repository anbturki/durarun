package domain

import (
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
)

// Catalog is what an embedder adds to the engine's closed sets: the event name prefixes
// only it sends under, the webhook events an endpoint may subscribe to, and its suspend
// reasons. Each keeps the engine's own.
type Catalog struct {
	ReservedEventPrefixes []string
	WebhookEventTypes     []WebhookEventType
	SuspendReasons        []SuspendReason
}

// ErrCatalogFixed is a catalogue installed twice, or after the engine first read it.
var ErrCatalogFixed = errors.New("catalogue: already installed or read")

var engineCatalog = Catalog{
	ReservedEventPrefixes: []string{"workflows/", "webhooks/"},
	WebhookEventTypes: []WebhookEventType{
		RunSucceededEvent,
		RunFailedEvent,
		RunCancelledEvent,
		RunFinishedEvent,
		TokenCompletedEvent,
		WebhookEndpointDisabledEvent,
		WebhookDeliveryExhaustedEvent,
	},
	SuspendReasons: []SuspendReason{SuspendReasonDisabled, SuspendReasonDeleted},
}

var catalog atomic.Pointer[Catalog]

// UseCatalog installs an embedder's catalogue. It takes effect only once, before the
// engine first reads a set: a second call, or one after that read, is ErrCatalogFixed.
func UseCatalog(c Catalog) error {
	err := errors.Join(
		keepsOwn("reserved prefixes", engineCatalog.ReservedEventPrefixes, c.ReservedEventPrefixes),
		keepsOwn("webhook events", engineCatalog.WebhookEventTypes, c.WebhookEventTypes),
		keepsOwn("suspend reasons", engineCatalog.SuspendReasons, c.SuspendReasons),
	)
	if err != nil {
		return err
	}
	if !catalog.CompareAndSwap(nil, cloneCatalog(c)) {
		return ErrCatalogFixed
	}
	return nil
}

// ReservedEventPrefixes are the event name prefixes only the engine and its embedder send under.
func ReservedEventPrefixes() []string {
	return slices.Clone(installedCatalog().ReservedEventPrefixes)
}

// WebhookEventTypes are the events an endpoint may subscribe to.
func WebhookEventTypes() []WebhookEventType {
	return slices.Clone(installedCatalog().WebhookEventTypes)
}

// SuspendReasons are why a namespace may refuse new top-level runs.
func SuspendReasons() []SuspendReason {
	return slices.Clone(installedCatalog().SuspendReasons)
}

// EngineSuspendReasons are the engine's own suspend reasons, which every catalogue keeps.
func EngineSuspendReasons() []SuspendReason {
	return slices.Clone(engineCatalog.SuspendReasons)
}

// installedCatalog fixes the catalogue on its first read, so none is installed afterwards.
func installedCatalog() *Catalog {
	if installed := catalog.Load(); installed != nil {
		return installed
	}
	catalog.CompareAndSwap(nil, &engineCatalog)
	return catalog.Load()
}

func cloneCatalog(c Catalog) *Catalog {
	return &Catalog{
		ReservedEventPrefixes: slices.Clone(c.ReservedEventPrefixes),
		WebhookEventTypes:     slices.Clone(c.WebhookEventTypes),
		SuspendReasons:        slices.Clone(c.SuspendReasons),
	}
}

func keepsOwn[T comparable](set string, own, given []T) error {
	for _, value := range own {
		if !slices.Contains(given, value) {
			return fmt.Errorf("catalogue: the %s drop the engine's %v", set, value)
		}
	}
	return nil
}
