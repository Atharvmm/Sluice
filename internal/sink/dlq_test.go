package sink

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"strings"
	"testing"
)

// SL-F16: poison records are diagnosable without leaking payloads.
func TestPoisonSanitized(t *testing.T) {
	r := &kgo.Record{Topic: "public.orders", Partition: 1, Offset: 4, Value: []byte("secret")}
	if _, err := decode(event.JSON{}, r); err == nil {
		t.Fatal("poison accepted")
	}
	dlq := deadLetter(r, "invalid envelope")
	if strings.Contains(string(dlq.Value), "secret") || string(dlq.Key) != "public.orders:1:4" || !strings.Contains(string(dlq.Value), `"offset":4`) {
		t.Fatal(string(dlq.Value))
	}
}
