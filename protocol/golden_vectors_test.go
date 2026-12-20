package protocol

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

type connectVectors struct {
	StepIDHash struct {
		Vectors []struct {
			ID       string `json:"id"`
			Name     string `json:"name"`
			Expected string `json:"expected"`
		} `json:"vectors"`
	} `json:"stepIdHash"`
	StepIDDedup struct {
		Vectors []struct {
			ID             string   `json:"id"`
			ExpectedNames  []string `json:"expectedNames"`
			ExpectedHashes []string `json:"expectedHashes"`
		} `json:"vectors"`
	} `json:"stepIdDedup"`
	Envelopes struct {
		Vectors []struct {
			ID    string `json:"id"`
			Frame struct {
				Payload json.RawMessage `json:"payload"`
			} `json:"frame"`
		} `json:"vectors"`
	} `json:"envelopes"`
	Opcodes struct {
		Vectors []struct {
			ID     string          `json:"id"`
			Step   string          `json:"step"`
			Opcode json.RawMessage `json:"opcode"`
		} `json:"vectors"`
	} `json:"opcodes"`
}

func readConnectVectors(t *testing.T) connectVectors {
	t.Helper()
	raw, err := os.ReadFile(goldenVectorsPath)
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var v connectVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("unmarshal golden vectors: %v", err)
	}
	return v
}

func TestHashStepIDGoldenVectors(t *testing.T) {
	vectors := readConnectVectors(t).StepIDHash.Vectors
	if len(vectors) == 0 {
		t.Fatal("no step id hash vectors loaded")
	}
	for _, v := range vectors {
		if got := HashStepID(v.Name); got != v.Expected {
			t.Errorf("%s: HashStepID(%q) = %s, want %s", v.ID, v.Name, got, v.Expected)
		}
	}
}

func TestDedupGoldenVectorHashes(t *testing.T) {
	checked := 0
	for _, v := range readConnectVectors(t).StepIDDedup.Vectors {
		if v.ExpectedHashes == nil {
			continue
		}
		if len(v.ExpectedHashes) != len(v.ExpectedNames) {
			t.Fatalf("%s: %d hashes for %d names", v.ID, len(v.ExpectedHashes), len(v.ExpectedNames))
		}
		for i, name := range v.ExpectedNames {
			if got := HashStepID(name); got != v.ExpectedHashes[i] {
				t.Errorf("%s: HashStepID(%q) = %s, want %s", v.ID, name, got, v.ExpectedHashes[i])
			}
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("no dedup vector with hashes loaded")
	}
}

// The engine decodes each opcode vector and encodes it back with exactly the same keys and values,
// so the endpoint and URL forms of a Webhook opcode lose nothing and gain no empty field.
func TestOpcodeGoldenVectorsRoundTrip(t *testing.T) {
	vectors := readConnectVectors(t).Opcodes.Vectors
	if len(vectors) == 0 {
		t.Fatal("no opcode vectors loaded")
	}
	for _, v := range vectors {
		var op Opcode
		if err := json.Unmarshal(v.Opcode, &op); err != nil {
			t.Fatalf("%s: unmarshal opcode: %v", v.ID, err)
		}
		if op.Op != OpWebhook {
			t.Errorf("%s: op = %q, want %q", v.ID, op.Op, OpWebhook)
		}
		if op.ID != HashStepID(v.Step) || op.Name != v.Step {
			t.Errorf("%s: id %s name %q, want the hash of %q", v.ID, op.ID, op.Name, v.Step)
		}
		hasEndpoint := op.WebhookEndpointID != ""
		hasURL := op.WebhookURL != ""
		if hasEndpoint == hasURL {
			t.Errorf("%s: endpoint %q and url %q, want exactly one", v.ID, op.WebhookEndpointID, op.WebhookURL)
		}
		encoded, err := json.Marshal(op)
		if err != nil {
			t.Fatalf("%s: marshal opcode: %v", v.ID, err)
		}
		var want, got map[string]any
		if err := json.Unmarshal(v.Opcode, &want); err != nil {
			t.Fatalf("%s: unmarshal vector: %v", v.ID, err)
		}
		if err := json.Unmarshal(encoded, &got); err != nil {
			t.Fatalf("%s: unmarshal encoding: %v", v.ID, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: encoded %s, want %s", v.ID, encoded, v.Opcode)
		}
	}
}

// An onFailure invoke names the failed run in ctx.sourceRunId; the engine's RunCtx reads it and a
// run with no source omits the key.
func TestOnFailureInvokeGoldenVector(t *testing.T) {
	for _, v := range readConnectVectors(t).Envelopes.Vectors {
		if v.ID != "EV-17" {
			continue
		}
		var req InvokeRequest
		if err := json.Unmarshal(v.Frame.Payload, &req); err != nil {
			t.Fatalf("unmarshal invoke: %v", err)
		}
		if !req.Ctx.OnFailure || req.Ctx.SourceRunID != "r1" {
			t.Fatalf("ctx = %+v, want onFailure with sourceRunId r1", req.Ctx)
		}
		plain, err := json.Marshal(RunCtx{RunID: "r1", App: "orders"})
		if err != nil {
			t.Fatalf("marshal ctx: %v", err)
		}
		if bytes.Contains(plain, []byte("sourceRunId")) {
			t.Fatalf("ordinary ctx %s carries sourceRunId", plain)
		}
		return
	}
	t.Fatal("no EV-17 vector loaded")
}
