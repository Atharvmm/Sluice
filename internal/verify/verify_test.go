package verify

import "testing"

// SL-F14: row hashes preserve column boundaries and order.
func TestCanonicalCompositeKey(t *testing.T) {
	if hashStrings([]string{"a", "bc"}) == hashStrings([]string{"ab", "c"}) || hashStrings([]string{"a", "b"}) == hashStrings([]string{"b", "a"}) {
		t.Fatal("ambiguous fields")
	}
}

func TestTopicValidation(t *testing.T) {
	for _, topic := range []string{"orders", "a.b.c", "a.;drop table x"} {
		if _, _, err := splitTopic(topic); err == nil {
			t.Fatalf("accepted %q", topic)
		}
	}
}
