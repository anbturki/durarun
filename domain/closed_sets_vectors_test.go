package domain_test

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/anbturki/durarun/domain"
)

const closedSetsVectorsPath = "../conformance/closed-sets.json"

const closedSetsContract = "durarun.closed-sets.v1"

type closedSetsFile struct {
	Meta struct {
		Contract string `json:"contract"`
	} `json:"meta"`
	TokenStatuses           []domain.TokenStatus      `json:"tokenStatuses"`
	TokenWaitOutcomes       []domain.TokenWaitOutcome `json:"tokenWaitOutcomes"`
	ScheduleOverlapPolicies []domain.ScheduleOverlap  `json:"scheduleOverlapPolicies"`
	MissedFirePolicies      []domain.MissedFire       `json:"missedFirePolicies"`
	EngineEventNames        []string                  `json:"engineEventNames"`
	StepKinds               []domain.StepKind         `json:"stepKinds"`
	EventSources            []domain.EventSource      `json:"eventSources"`
	PauseReasons            []domain.PauseReason      `json:"pauseReasons"`
}

func expectSameSet[T comparable](t *testing.T, name string, engine, shared []T) {
	t.Helper()
	if len(shared) == 0 {
		t.Fatalf("%s: the shared file holds none", name)
	}
	if !slices.Equal(engine, shared) {
		t.Errorf("%s = %v, the shared file says %v; run `bun run vectors:generate` in sdk or change the Go set", name, engine, shared)
	}
}

func TestClosedSetsAreTheSharedFile(t *testing.T) {
	raw, err := os.ReadFile(closedSetsVectorsPath)
	if err != nil {
		t.Fatalf("read closed sets: %v", err)
	}
	var file closedSetsFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("parse closed sets: %v", err)
	}
	if file.Meta.Contract != closedSetsContract {
		t.Fatalf("contract = %q, want %q", file.Meta.Contract, closedSetsContract)
	}
	expectSameSet(t, "TokenStatuses", domain.TokenStatuses, file.TokenStatuses)
	expectSameSet(t, "TokenWaitOutcomes", domain.TokenWaitOutcomes, file.TokenWaitOutcomes)
	expectSameSet(t, "ScheduleOverlaps", domain.ScheduleOverlaps, file.ScheduleOverlapPolicies)
	expectSameSet(t, "MissedFires", domain.MissedFires, file.MissedFirePolicies)
	expectSameSet(t, "EngineEventNames", domain.EngineEventNames, file.EngineEventNames)
	expectSameSet(t, "StepKinds", domain.StepKinds, file.StepKinds)
	expectSameSet(t, "EventSources", domain.EventSources, file.EventSources)
	expectSameSet(t, "PauseReasons", domain.PauseReasons, file.PauseReasons)
}
