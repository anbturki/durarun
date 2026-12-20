package protocol

import "testing"

// Golden vector. The TS sdk/src/protocol/hash.ts must produce this exact string
// for "charge"; the cross-language memo-key invariant depends on it.
func TestHashStepID_Golden(t *testing.T) {
	const want = "97488fbab3282166738a47c2f619037228568494475d4ac107c46c02678cb728"
	if got := HashStepID("charge"); got != want {
		t.Fatalf("HashStepID(charge) = %s, want %s", got, want)
	}
}

// A repeated step id is disambiguated SDK-side to "charge:1" (wire-protocol §4)
// before hashing; this pins the suffixed-id memo key across both languages.
func TestHashStepID_GoldenSuffixed(t *testing.T) {
	const want = "c4cf5b994d81d4e39be60158eab188add2e93d67e41fa26eaa35ebd4151c2834"
	if got := HashStepID("charge:1"); got != want {
		t.Fatalf("HashStepID(charge:1) = %s, want %s", got, want)
	}
}
