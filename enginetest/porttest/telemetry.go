package porttest

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

// TelemetryBackend opens one engine's telemetry bus on a shared backend: every call is
// another engine on the same backend.
type TelemetryBackend func(t *testing.T) domain.TelemetryAdapter

// NewTelemetryBackend returns a fresh backend for one test case.
type NewTelemetryBackend func(t *testing.T) TelemetryBackend

const republishEvery = 50 * time.Millisecond

// RunTelemetryContract runs every telemetry case against the adapter newBackend opens.
// The bus is best-effort and a new subscription may not be live at once, so a case
// republishes until the frame arrives rather than asserting on a single publish.
func RunTelemetryContract(t *testing.T, newBackend NewTelemetryBackend) {
	t.Run("declares capabilities from the closed set", func(t *testing.T) {
		b := newBackend(t)(t)
		for _, c := range b.Capabilities() {
			if !slices.Contains(domain.TelemetryCapabilities, c) {
				t.Fatalf("capability %q is not in domain.TelemetryCapabilities", c)
			}
		}
	})

	t.Run("is healthy against a live backend", func(t *testing.T) {
		b := newBackend(t)(t)
		if err := b.Health(context.Background()); err != nil {
			t.Fatalf("health = %v, want nil", err)
		}
	})

	t.Run("a frame reaches every subscriber intact", func(t *testing.T) {
		b := newBackend(t)(t)
		first, cancelFirst := b.SubscribeTimeline()
		defer cancelFirst()
		second, cancelSecond := b.SubscribeTimeline()
		defer cancelSecond()

		want := frame(t.Name())
		expectFrame(t, b, first, want)
		expectFrame(t, b, second, want)
	})

	t.Run("a cancelled subscriber receives nothing and cancel is idempotent", func(t *testing.T) {
		b := newBackend(t)(t)
		watcher, cancelWatcher := b.SubscribeTimeline()
		defer cancelWatcher()
		ch, cancel := b.SubscribeTimeline()
		cancel()
		cancel()

		f := frame(t.Name())
		expectFrame(t, b, watcher, f)
		select {
		case got, ok := <-ch:
			if ok {
				t.Fatalf("cancelled subscriber received %+v", got)
			}
		case <-time.After(quietWait):
		}
	})

	t.Run("publishing never blocks on a subscriber that does not read", func(t *testing.T) {
		b := newBackend(t)(t)
		_, cancel := b.SubscribeTimeline()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 2_000 {
				b.PublishTimeline(frame(t.Name()))
			}
		}()
		select {
		case <-done:
			cancel()
		case <-time.After(deliveryWait):
			t.Fatal("publish blocked on a full subscriber")
		}
	})

	t.Run("close succeeds and is idempotent", func(t *testing.T) {
		b := newBackend(t)(t)
		for i := range 2 {
			if err := b.Close(); err != nil {
				t.Fatalf("close #%d = %v", i, err)
			}
		}
	})

	t.Run("a frame published on one engine reaches another", func(t *testing.T) {
		open := newBackend(t)
		producer := open(t)
		if !domain.Supports(producer, domain.TelemetryCapabilityCrossEngine) {
			t.Skip("adapter does not declare cross-engine")
		}
		consumer := open(t)
		ch, cancel := consumer.SubscribeTimeline()
		defer cancel()
		expectFrame(t, producer, ch, frame(t.Name()))
	})
}

func frame(runID string) domain.TelemetryFrame {
	return domain.TelemetryFrame{
		NamespaceID: "namespace-a",
		RunID:       runID,
		Seq:         7,
		Ts:          time.Date(2026, 10, 13, 9, 30, 0, 0, time.UTC),
		Kind:        domain.TimelineKindRunStatus,
		Payload:     json.RawMessage(`{"status":"running"}`),
	}
}

// expectFrame republishes want on pub until it arrives on ch, skipping frames of other
// runs that a shared backend may still carry.
func expectFrame(t *testing.T, pub domain.TelemetryPublisher, ch <-chan domain.TelemetryFrame, want domain.TelemetryFrame) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	retry := time.NewTicker(republishEvery)
	defer retry.Stop()
	pub.PublishTimeline(want)
	for {
		select {
		case got := <-ch:
			if got.RunID != want.RunID {
				continue
			}
			assertSameFrame(t, got, want)
			return
		case <-retry.C:
			pub.PublishTimeline(want)
		case <-deadline:
			t.Fatalf("frame for %q did not arrive", want.RunID)
		}
	}
}

func assertSameFrame(t *testing.T, got, want domain.TelemetryFrame) {
	t.Helper()
	sameIDs := got.NamespaceID == want.NamespaceID && got.Seq == want.Seq && got.Kind == want.Kind
	sameBody := got.Ts.Equal(want.Ts) && string(got.Payload) == string(want.Payload)
	if !sameIDs || !sameBody {
		t.Fatalf("frame = %+v, want %+v", got, want)
	}
}
