package protocol

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

const goldenVectorsPath = "../conformance/golden-vectors.json"

type goldenVectors struct {
	VersionNegotiation struct {
		Negotiate struct {
			Vectors []negotiateVector `json:"vectors"`
		} `json:"negotiate"`
	} `json:"versionNegotiation"`
}

type negotiateVector struct {
	ID   string `json:"id"`
	Self []int  `json:"self"`
	Peer struct {
		MinProtocolVersion *int `json:"minProtocolVersion"`
		MaxProtocolVersion *int `json:"maxProtocolVersion"`
		ProtocolVersion    *int `json:"protocolVersion"`
	} `json:"peer"`
	Expected *int `json:"expected"`
	Why      string
}

// TestNegotiateGoldenVectors drives the language-neutral VV-07..13 contract from
// golden-vectors.json: expected null means NO_OVERLAP, else the highest common version.
func TestNegotiateGoldenVectors(t *testing.T) {
	raw, err := os.ReadFile(goldenVectorsPath)
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var g goldenVectors
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal golden vectors: %v", err)
	}
	vectors := g.VersionNegotiation.Negotiate.Vectors
	if len(vectors) == 0 {
		t.Fatal("no negotiate vectors loaded")
	}
	for _, v := range vectors {
		if len(v.Self) != 2 {
			t.Fatalf("%s: self must be [min,max], got %v", v.ID, v.Self)
		}
		got, ok := Negotiate(v.Self[0], v.Self[1], v.Peer.MinProtocolVersion, v.Peer.MaxProtocolVersion, v.Peer.ProtocolVersion)
		if v.Expected == nil {
			if ok {
				t.Errorf("%s: got version %d, want NO_OVERLAP", v.ID, got)
			}
			continue
		}
		if !ok {
			t.Errorf("%s: got NO_OVERLAP, want version %d", v.ID, *v.Expected)
			continue
		}
		if got != *v.Expected {
			t.Errorf("%s: got version %d, want %d", v.ID, got, *v.Expected)
		}
	}
}

// TestCompatibleVersionUnchanged pins the legacy scalar predicate (VV-01/03/04/05, the
// *int-representable cases) so the range work does not regress it.
func TestCompatibleVersionUnchanged(t *testing.T) {
	one, zero, two := 1, 0, 2
	cases := []struct {
		id   string
		in   *int
		want bool
	}{
		{"VV-01", nil, true},
		{"VV-03", &one, true},
		{"VV-04", &zero, false},
		{"VV-05", &two, false},
	}
	for _, c := range cases {
		if got := CompatibleVersion(c.in); got != c.want {
			t.Errorf("%s: CompatibleVersion = %v, want %v", c.id, got, c.want)
		}
	}
}

// TestRegisterRequestRangeRoundTrips asserts the additive range fields survive a JSON
// decode and stay absent from the encoding when unset (omitempty).
func TestRegisterRequestRangeRoundTrips(t *testing.T) {
	var req RegisterRequest
	if err := json.Unmarshal([]byte(`{"app":"orders","url":"http://x/","protocolVersion":1,"minProtocolVersion":1,"maxProtocolVersion":2}`), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if req.MinProtocolVersion == nil || *req.MinProtocolVersion != 1 {
		t.Fatalf("MinProtocolVersion = %v, want 1", req.MinProtocolVersion)
	}
	if req.MaxProtocolVersion == nil || *req.MaxProtocolVersion != 2 {
		t.Fatalf("MaxProtocolVersion = %v, want 2", req.MaxProtocolVersion)
	}

	var bare RegisterRequest
	if err := json.Unmarshal([]byte(`{"app":"orders","url":"http://x/","protocolVersion":1}`), &bare); err != nil {
		t.Fatalf("unmarshal bare: %v", err)
	}
	out, err := json.Marshal(bare)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if bytes.Contains(out, []byte("minProtocolVersion")) || bytes.Contains(out, []byte("maxProtocolVersion")) {
		t.Fatalf("encoding %s includes range fields, want omitempty to drop them", out)
	}
}

// TestOpcodeAIRoundTrips asserts the optional ai field decodes onto the opcode
// when present and stays nil (and absent from the encoding) when omitted.
func TestOpcodeAIRoundTrips(t *testing.T) {
	var withAI Opcode
	if err := json.Unmarshal([]byte(`{"op":"stepRun","id":"h","name":"call-model","data":"hi","ai":{"model":"claude-opus-4-8","cost":0.021}}`), &withAI); err != nil {
		t.Fatalf("unmarshal with ai: %v", err)
	}
	if len(withAI.AI) == 0 {
		t.Fatal("op.AI is empty, want the decoded ai block")
	}

	var noAI Opcode
	if err := json.Unmarshal([]byte(`{"op":"stepRun","id":"h","name":"charge","data":"ok"}`), &noAI); err != nil {
		t.Fatalf("unmarshal without ai: %v", err)
	}
	if noAI.AI != nil {
		t.Fatalf("op.AI = %s, want nil when absent", noAI.AI)
	}
	out, err := json.Marshal(noAI)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if bytes.Contains(out, []byte(`"ai"`)) {
		t.Fatalf("encoding %s includes ai, want omitempty to drop it", out)
	}
}

// A Webhook opcode names a registered endpoint and its envelope type as webhookEndpointId and
// webhookType; the older webhookUrl form keeps decoding, and absent fields are not encoded.
func TestWebhookOpcodeWireNames(t *testing.T) {
	var op Opcode
	raw := `{"op":"Webhook","id":"h","name":"tell-erp","webhookEndpointId":"ep-1","webhookType":"order.shipped","data":{"id":7}}`
	if err := json.Unmarshal([]byte(raw), &op); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if op.WebhookEndpointID != "ep-1" || op.WebhookType != "order.shipped" || op.WebhookURL != "" {
		t.Fatalf("op = %+v", op)
	}
	var legacy Opcode
	if err := json.Unmarshal([]byte(`{"op":"Webhook","id":"h","name":"n","webhookUrl":"https://x.example"}`), &legacy); err != nil || legacy.WebhookURL != "https://x.example" {
		t.Fatalf("legacy = %+v, %v", legacy, err)
	}
	out, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if bytes.Contains(out, []byte(`"webhookEndpointId"`)) || bytes.Contains(out, []byte(`"webhookType"`)) {
		t.Fatalf("encoding %s carries absent fields", out)
	}
}
