package progress

import (
	"reflect"
	"testing"

	"sluice/internal/event"
)

func TestReplayDedupAndPartitionIsolation(t *testing.T) {
	e := event.Event{Table: "public.orders", LSN: "0/10", Seq: 0}
	s, out, err := (State{}).Plan([]Record{{Partition: 0, Offset: 0, Event: e}, {Partition: 0, Offset: 1, Event: e}, {Partition: 1, Offset: 0, Event: e}})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("dedup output %d, want one per partition", len(out))
	}
	if s.Next(0) != 2 || s.Next(1) != 1 {
		t.Fatalf("positions %d/%d", s.Next(0), s.Next(1))
	}
}

func TestRejectGapAndMalformedLSN(t *testing.T) {
	if _, _, err := (State{}).Plan([]Record{{Partition: 0, Offset: 1, Event: event.Event{LSN: "0/1"}}}); err == nil {
		t.Fatal("accepted initial offset gap")
	}
	if _, _, err := (State{}).Plan([]Record{{Partition: 0, Offset: 0, Event: event.Event{LSN: "bad"}}}); err == nil {
		t.Fatal("accepted malformed LSN")
	}
}

func TestNumericOrderingSnapshotThenWAL(t *testing.T) {
	s := State{}
	records := []Record{
		{Partition: 0, Offset: 0, Event: event.Event{Op: "c", LSN: "0/F", Seq: 0}},
		{Partition: 0, Offset: 1, Event: event.Event{Op: "r", LSN: "0/10", Seq: 0}},
		{Partition: 0, Offset: 2, Event: event.Event{Op: "u", LSN: "0/10", Seq: 0}},
	}
	_, out, err := s.Plan(records)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 || out[0].LSN != "0/F" || out[1].Op != "r" || out[2].Op != "u" {
		t.Fatalf("expected numeric LSN order r then u: %#v", out)
	}
}

func TestSummaryRoundTripAndPartialRetry(t *testing.T) {
	s := State{}
	s, _, err := s.Plan([]Record{{Partition: 0, Offset: 0, Event: event.Event{Op: "c", LSN: "0/1", Seq: 0}}, {Partition: 1, Offset: 0, Event: event.Event{Op: "c", LSN: "0/2", Seq: 0}}})
	if err != nil {
		t.Fatal(err)
	}
	props := s.Properties("public.orders")
	got, err := Parse("public.orders", props)
	if err != nil {
		t.Fatal(err)
	}
	if got.Next(0) != 1 || got.Next(1) != 1 {
		t.Fatal(got)
	}
	if _, _, err := got.Plan([]Record{{Partition: 0, Offset: 1, Event: event.Event{Op: "c", LSN: "0/3", Seq: 0}}}); err != nil {
		t.Fatalf("retry next partition offset: %v", err)
	}
	if !reflect.DeepEqual(got.Properties("public.orders"), props) {
		t.Fatal("state changed")
	}
}

func TestNewBrokerOffsetsDedupByHighWatermark(t *testing.T) {
	s := State{}
	s, first, err := s.Plan([]Record{{Partition: 0, Offset: 0, Event: event.Event{Op: "c", LSN: "0/20", Seq: 3}}})
	if err != nil || len(first) != 1 {
		t.Fatalf("first plan: %v, %d events", err, len(first))
	}
	s, err = Parse("orders", s.Properties("orders"))
	if err != nil {
		t.Fatal(err)
	}
	next, replay, err := s.Plan([]Record{{Partition: 0, Offset: 1, Event: event.Event{Op: "c", LSN: "0/20", Seq: 3}}, {Partition: 0, Offset: 2, Event: event.Event{Op: "c", LSN: "0/10", Seq: 1}}})
	if err != nil || len(replay) != 0 || next.Next(0) != 3 {
		t.Fatalf("restart replay: %v, %d events", err, len(replay))
	}
}

func TestParseFailsClosed(t *testing.T) {
	for _, p := range []map[string]string{{"sluice.offsets": "public.orders:0:1"}, {"sluice.offsets": "public.orders:0:1", "sluice.positions": "{"}, {"sluice.offsets": "public.orders:0:2", "sluice.positions": "{}"}} {
		if _, err := Parse("public.orders", p); err == nil {
			t.Fatalf("accepted corrupt summary %#v", p)
		}
	}
}

// SL-F6: malformed ordering metadata must not cause silent suppression.
func TestRejectCorruptProgress(t *testing.T) {
	for _, s := range []string{"0/1junk", "0/0", "A/B/C", "100000000/0"} {
		if _, _, err := (State{}).Plan([]Record{{Event: event.Event{LSN: s}}}); err == nil {
			t.Fatal(s)
		}
	}
	for _, raw := range []string{"null", `{"0":{}}`, `{"0":{"lsn":1,"phase":3,"seq":0}}`} {
		if _, err := Parse("a", map[string]string{offsetsKey: "a:0:1", positionsKey: raw}); err == nil {
			t.Fatal(raw)
		}
	}
}

// SL-F16: a quarantined first record does not invent a WAL position.
func TestPoisonAtOffsetZero(t *testing.T) {
	s, out, err := (State{}).Plan([]Record{{Quarantined: true}})
	if err != nil || len(out) != 0 || s.Next(0) != 1 {
		t.Fatal(s, out, err)
	}
	restored, err := Parse("orders", s.Properties("orders"))
	if err != nil {
		t.Fatal(err)
	}
	_, out, err = restored.Plan([]Record{{Offset: 1, Event: event.Event{LSN: "0/1"}}})
	if err != nil || len(out) != 1 {
		t.Fatal(out, err)
	}
}
