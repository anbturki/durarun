package domain_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/anbturki/durarun/domain"
)

const pathGrammarVectorsPath = "../conformance/path-grammar.json"

type pathGrammarVectors struct {
	PathValidity struct {
		Vectors []pathValidityVector `json:"vectors"`
	} `json:"pathValidity"`
	PathResolution struct {
		Vectors []pathResolutionVector `json:"vectors"`
	} `json:"pathResolution"`
}

type pathValidityVector struct {
	ID    string `json:"id"`
	Path  string `json:"path"`
	Valid bool   `json:"valid"`
	Why   string `json:"why"`
}

type pathResolutionVector struct {
	ID       string          `json:"id"`
	JSON     json.RawMessage `json:"json"`
	RawJSON  *string         `json:"rawJson"`
	Path     string          `json:"path"`
	Expected string          `json:"expected"`
	Why      string          `json:"why"`
}

// document answers the payload the vector describes. rawJson carries the bytes verbatim so
// a document that is not valid JSON can be expressed at all.
func (v pathResolutionVector) document() []byte {
	if v.RawJSON != nil {
		return []byte(*v.RawJSON)
	}
	return v.JSON
}

func loadPathGrammarVectors(t *testing.T) pathGrammarVectors {
	t.Helper()

	raw, err := os.ReadFile(pathGrammarVectorsPath)
	if err != nil {
		t.Fatalf("read path grammar vectors: %v", err)
	}
	var vectors pathGrammarVectors
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("parse path grammar vectors: %v", err)
	}
	if len(vectors.PathValidity.Vectors) == 0 || len(vectors.PathResolution.Vectors) == 0 {
		t.Fatal("path grammar vectors are empty")
	}
	return vectors
}

func TestValidKeyPathAnswersTheSharedVectors(t *testing.T) {
	for _, vector := range loadPathGrammarVectors(t).PathValidity.Vectors {
		t.Run(vector.ID, func(t *testing.T) {
			if got := domain.ValidKeyPath(vector.Path); got != vector.Valid {
				t.Fatalf("%s: path %q is %v, want %v: %s",
					vector.ID, vector.Path, got, vector.Valid, vector.Why)
			}
		})
	}
}

func TestDeriveKeyAnswersTheSharedVectors(t *testing.T) {
	for _, vector := range loadPathGrammarVectors(t).PathResolution.Vectors {
		t.Run(vector.ID, func(t *testing.T) {
			got := domain.DeriveKey(vector.document(), vector.Path)
			if got != vector.Expected {
				t.Fatalf("%s: path %q over %s derived %q, want %q: %s",
					vector.ID, vector.Path, vector.document(), got, vector.Expected, vector.Why)
			}
		})
	}
}
