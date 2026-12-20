package egress

import (
	"encoding/json"
	"os"
	"slices"
	"testing"
)

const urlVectorsPath = "../../conformance/webhook-urls.json"

// The write-time URL rule refuses the same instance-metadata names the dial does.
func TestMetadataHostsAreTheSharedFile(t *testing.T) {
	raw, err := os.ReadFile(urlVectorsPath)
	if err != nil {
		t.Fatalf("read url vectors: %v", err)
	}
	var file struct {
		MetadataHosts []string `json:"metadataHosts"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("parse url vectors: %v", err)
	}
	if len(file.MetadataHosts) == 0 {
		t.Fatal("the shared file holds no metadataHosts")
	}
	if !slices.Equal(metadataHosts, file.MetadataHosts) {
		t.Errorf("metadataHosts = %v, the shared file says %v; run `bun run vectors:generate` in sdk or change the Go set", metadataHosts, file.MetadataHosts)
	}
}
