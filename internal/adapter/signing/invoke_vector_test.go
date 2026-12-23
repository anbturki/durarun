package signing_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/anbturki/durarun/internal/adapter/invokekeys"
	"github.com/anbturki/durarun/internal/adapter/signing"
	"github.com/anbturki/durarun/protocol"
)

const invokeVectorPath = "../../../conformance/invoke-signature.json"

// The signature a TypeScript host verifies is the one this signer makes: the shared file's
// vector is computed by its generator, and the engine's signer and key derivation must
// reproduce it, with the headers and window the host reads from the same file.
func TestInvokeSignatureMatchesTheSharedVector(t *testing.T) {
	raw, err := os.ReadFile(invokeVectorPath)
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		KDFInfoPrefix string `json:"kdfInfoPrefix"`
		Invoke        struct {
			SignatureHeader string `json:"signatureHeader"`
			ProtocolHeader  string `json:"protocolHeader"`
			MaxSkewSeconds  int    `json:"maxSkewSeconds"`
			Vector          struct {
				InstallKey      string `json:"installKey"`
				NamespaceID     string `json:"namespaceId"`
				SignedAtSeconds int64  `json:"signedAtSeconds"`
				Body            string `json:"body"`
				Signature       string `json:"signature"`
			} `json:"vector"`
		} `json:"invoke"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	v := file.Invoke.Vector
	keys, err := invokekeys.NewDerived(file.KDFInfoPrefix, []byte(v.InstallKey), nil).InvokeKeys(context.Background(), v.NamespaceID, "")
	if err != nil {
		t.Fatal(err)
	}
	name, value := signing.NewInvokeSigner().SignAt(v.SignedAtSeconds, keys, []byte(v.Body))
	if want := fmt.Sprintf("t=%d&s=%s", v.SignedAtSeconds, v.Signature); value != want {
		t.Fatalf("signature = %s, want %s", value, want)
	}
	if got := file.Invoke.SignatureHeader; got != lower(name) {
		t.Fatalf("signature header = %s, the engine sends %s", got, name)
	}
	if got := file.Invoke.ProtocolHeader; got != lower(protocol.VersionHeader) {
		t.Fatalf("protocol header = %s, the engine sends %s", got, protocol.VersionHeader)
	}
	if file.Invoke.MaxSkewSeconds != 300 {
		t.Fatalf("window = %d, the engine verifies within 300", file.Invoke.MaxSkewSeconds)
	}
}

func lower(header string) string {
	out := []byte(header)
	for i, c := range out {
		if c >= 'A' && c <= 'Z' {
			out[i] = c + ('a' - 'A')
		}
	}
	return string(out)
}
