package orchestrator_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// TestStepAIMetadataCaptured drives a step-run opcode carrying an ai:{…} journal
// block and asserts the engine persists it verbatim onto the step, while a plain
// step in the same run keeps a nil AI blob.
func TestStepAIMetadataCaptured(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)

	aiBlock := json.RawMessage(`{"kind":"generate","model":"claude-opus-4-8","provider":"anthropic","tokensIn":1200,"tokensOut":340,"cost":0.021}`)
	aiOp := protocol.Opcode{Op: protocol.OpStepRun, ID: protocol.HashStepID("call-model"), Name: "call-model", Data: raw("hi"), AI: aiBlock}

	orch := newOrch(store, newBatchRunner("done", []protocol.Opcode{aiOp, runOp("charge", "ok")}))
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}

	ai := stepsNamed(t, ctx, store, "call-model")
	if len(ai) != 1 {
		t.Fatalf("call-model steps = %d, want 1", len(ai))
	}
	if len(ai[0].AI) == 0 {
		t.Fatal("call-model: AI blob empty, want the journal block")
	}
	var got, want any
	if err := json.Unmarshal(ai[0].AI, &got); err != nil {
		t.Fatalf("unmarshal persisted AI: %v", err)
	}
	if err := json.Unmarshal(aiBlock, &want); err != nil {
		t.Fatalf("unmarshal expected AI: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("call-model AI = %s, want %s", ai[0].AI, aiBlock)
	}

	plain := stepsNamed(t, ctx, store, "charge")
	if len(plain) != 1 {
		t.Fatalf("charge steps = %d, want 1", len(plain))
	}
	if plain[0].AI != nil {
		t.Fatalf("charge: AI = %s, want nil (non-AI step)", plain[0].AI)
	}
}
