package snapshot

import "testing"

// SL-F1: never turn a failed bootstrap into a stream-only restart.
func TestGenerationState(t *testing.T) {
	for _, tc := range []struct {
		phase    string
		slot, ok bool
	}{
		{"", true, false}, {"", false, true}, {"copy", true, true}, {"copy", false, true}, {"sealed", false, false}, {"sealed", true, true}, {"done", false, false}, {"done", true, true}, {"unknown", true, false},
	} {
		if (checkState(tc.phase, tc.slot) == nil) != tc.ok {
			t.Fatal(tc)
		}
	}
}
