package source

import (
	"context"
	"errors"
	"sluice/internal/event"
	"sluice/internal/pgoutput"
	"strings"
	"testing"
	"time"
)

// SL-F4, SL-N5: bound a large transaction and never confirm a partial publication.
func TestTransactionBoundary(t *testing.T) {
	for _, fail := range []bool{false, true} {
		var sent int
		s := Stream{Batch: 2, Publish: func(ctx context.Context, rows []event.Event) error {
			if len(rows) > 2 {
				t.Fatal("unbounded batch")
			}
			for _, e := range rows {
				if e.Seq != uint64(sent) || e.TxID != 7 || e.LSN != "1/2" || e.TS.Unix() != 42 {
					t.Fatal(e)
				}
				sent++
			}
			if fail && sent == 5 {
				return errors.New("no ack")
			}
			return nil
		}}
		ctx := t.Context()
		err := s.Apply(ctx, pgoutput.Message{Kind: 'B', LSN: 1<<32 + 2, XID: 7, Time: time.Unix(42, 0)})
		if err != nil {
			t.Fatal(err)
		}
		for range 5 {
			if err := s.Apply(ctx, pgoutput.Message{Kind: 'I', Changes: []event.Event{{Op: "c"}}}); err != nil {
				t.Fatal(err)
			}
		}
		if sent != 4 || s.Confirmed != 0 {
			t.Fatal(sent, s.Confirmed)
		}
		err = s.Apply(ctx, pgoutput.Message{Kind: 'C', LSN: 1<<32 + 2, EndLSN: 1<<32 + 3})
		if (err != nil) != fail || sent != 5 || fail && s.Confirmed != 0 || !fail && s.Confirmed != 1<<32+3 {
			t.Fatal(err, sent, s.Confirmed)
		}
	}
}

// SL-F4/F6: reject a bad middle record before handing any record to Kafka.
func TestOversizePreflight(t *testing.T) {
	e := event.Event{Op: "c", Key: map[string]any{"id": "1"}}
	big := e
	big.After = map[string]any{"value": strings.Repeat("x", 1<<20)}
	if _, err := encodeRecords(event.JSON{}, []event.Event{e, big, e}); err == nil {
		t.Fatal("accepted oversized middle record")
	}
}
