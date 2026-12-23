package webhookcfg_test

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/anbturki/durarun/internal/app/webhookcfg"
)

const urlVectorsPath = "../../../conformance/webhook-urls.json"

const urlVectorsContract = "durarun.webhook-urls.v1"

type urlVectorsFile struct {
	Meta struct {
		Contract string `json:"contract"`
	} `json:"meta"`
	MaxLength     int                     `json:"maxLength"`
	Refusals      []webhookcfg.URLRefusal `json:"refusals"`
	MetadataHosts []string                `json:"metadataHosts"`
	Cases         []struct {
		Name      string                 `json:"name"`
		URL       string                 `json:"url"`
		AllowHTTP bool                   `json:"allowHttp"`
		Refusal   *webhookcfg.URLRefusal `json:"refusal"`
	} `json:"cases"`
}

func readURLVectors(t *testing.T) urlVectorsFile {
	t.Helper()
	raw, err := os.ReadFile(urlVectorsPath)
	if err != nil {
		t.Fatalf("read url vectors: %v", err)
	}
	var file urlVectorsFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("parse url vectors: %v", err)
	}
	if file.Meta.Contract != urlVectorsContract {
		t.Fatalf("contract = %q, want %q", file.Meta.Contract, urlVectorsContract)
	}
	if len(file.Cases) == 0 {
		t.Fatal("the shared file holds no cases")
	}
	return file
}

func TestURLRuleIsTheSharedFile(t *testing.T) {
	file := readURLVectors(t)
	if !slices.Equal(webhookcfg.URLRefusals, file.Refusals) {
		t.Errorf("URLRefusals = %v, the shared file says %v", webhookcfg.URLRefusals, file.Refusals)
	}
	if webhookcfg.URLMaxLength != file.MaxLength {
		t.Errorf("URLMaxLength = %d, the shared file says %d", webhookcfg.URLMaxLength, file.MaxLength)
	}
	for _, c := range file.Cases {
		want := webhookcfg.URLRefusal("")
		if c.Refusal != nil {
			want = *c.Refusal
		}
		got := webhookcfg.URLRefusalOf(c.URL, webhookcfg.URLPolicy{AllowHTTP: c.AllowHTTP})
		if got != want {
			t.Errorf("%s (%.80q, allowHttp %t): refusal = %q, want %q", c.Name, c.URL, c.AllowHTTP, got, want)
		}
	}
}
