package domain_test

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/anbturki/durarun/domain"
)

const runFailureCodesVectorsPath = "../conformance/run-failure-codes.json"

const runFailureCodesContract = "durarun.run-failure-codes.v1"

type runFailureCodesFile struct {
	Meta struct {
		Contract string `json:"contract"`
	} `json:"meta"`
	Codes []domain.RunFailureCode `json:"codes"`
}

func TestRunFailureCodesAreTheSharedFile(t *testing.T) {
	raw, err := os.ReadFile(runFailureCodesVectorsPath)
	if err != nil {
		t.Fatalf("read run failure codes: %v", err)
	}
	var file runFailureCodesFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("parse run failure codes: %v", err)
	}
	if file.Meta.Contract != runFailureCodesContract {
		t.Fatalf("contract = %q, want %q", file.Meta.Contract, runFailureCodesContract)
	}
	if !slices.Equal(file.Codes, domain.RunFailureCodes) {
		t.Fatalf("RunFailureCodes = %v, the shared file says %v; run `bun run vectors:generate` in sdk or add the code here", domain.RunFailureCodes, file.Codes)
	}
}
