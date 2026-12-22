package rebuild

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/contract"
	"sluice/internal/event"
	"testing"
	"time"
)

// SL-F12: target names must not alias the source Kafka or Iceberg identifiers.
func TestIsolatedTarget(t *testing.T) {
	for _, target := range []string{"", "s_a.b", "s.a_b", "s_a.B", "s_a.b.c", "../unsafe", "s_a.β"} {
		if err := isolated("s_a.b", target); err == nil {
			t.Errorf("accepted target %q", target)
		}
	}
	if err := isolated("s_a.b", "rebuild.orders_v2"); err != nil {
		t.Fatal(err)
	}
}

// SL-F12: never silently skip a compacted offset, foreign topic or wrong key.
func TestReplayValidation(t *testing.T) {
	c := contract.Contract{Table: "public.orders", PrimaryKey: []string{"id"}}
	codec := event.JSON{}
	e := event.Event{Op: "c", Table: c.Table, Key: map[string]any{"id": "2"}, After: map[string]any{"id": "2"}, TS: time.Unix(42, 0).UTC(), LSN: "0/2", SchemaVersion: 1}
	key, value, _ := codec.Encode(e)
	r := &kgo.Record{Key: key, Value: value, Topic: c.Table, Offset: 2}
	if _, err := decode(codec, c, c.Table, r, 1); err == nil {
		t.Fatal("accepted gap")
	}
	if _, err := decode(codec, c, c.Table, r, 2); err != nil {
		t.Fatal(err)
	}
	r.Key = []byte("different")
	if _, err := decode(codec, c, c.Table, r, 2); err == nil {
		t.Fatal("accepted incorrect key")
	}
}

// SL-F12: resume only the exact immutable destination originally sealed.
func TestSeal(t *testing.T) {
	a := Options{Mode: "snapshot", Target: "rebuild.a", Contract: contract.Contract{Table: "public.orders", PrimaryKey: []string{"id"}}}
	value, err := a.seal(17, "topic-id")
	if err != nil {
		t.Fatal(err)
	}
	if err = a.checkSeal(value, 17, "topic-id"); err != nil {
		t.Fatal(err)
	}
	if a.checkSeal("", 17, "topic-id") == nil || a.checkSeal(value, 18, "topic-id") == nil || a.checkSeal(value, 17, "other") == nil {
		t.Fatal("accepted mismatched destination")
	}
	a.Mode = "kafka"
	if a.checkSeal(value, 17, "topic-id") == nil {
		t.Fatal("accepted mode change")
	}
}
