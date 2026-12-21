package source

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"sluice/internal/event"
	"sluice/internal/pgoutput"
)

// SL-N5: count limits alone cannot bound a transaction containing TOAST text.
func TestWideTransactionBound(t *testing.T) {
	payload := strings.Repeat("x", 256<<10)
	calls, sent := 0, 0
	s := Stream{Batch: 2048, Publish: func(_ context.Context, batch []event.Event) error {
		calls++
		if len(batch)*len(payload) > 8<<20 {
			t.Fatal("wide batch", len(batch))
		}
		for _, e := range batch {
			if e.Seq != uint64(sent) {
				t.Fatal(e.Seq, sent)
			}
			sent++
		}
		return nil
	}}
	apply := func(m pgoutput.Message) {
		t.Helper()
		if err := s.Apply(t.Context(), m); err != nil {
			t.Fatal(err)
		}
	}
	apply(pgoutput.Message{Kind: 'B', LSN: 42})
	for range 128 {
		apply(pgoutput.Message{Kind: 'I', Changes: []event.Event{{After: map[string]any{"body": payload}}}})
	}
	if s.Confirmed != 0 || calls == 0 {
		t.Fatal(s.Confirmed, calls)
	}
	apply(pgoutput.Message{Kind: 'C', LSN: 42, EndLSN: 43})
	if sent != 128 || s.Confirmed != 43 {
		t.Fatal(sent, s.Confirmed)
	}
}

// SL-F4, SL-F11: while Kafka is stalled, send only the previous durable LSN.
func TestFeedbackDuringPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		calls := 0
		s := Stream{Batch: 2, Confirmed: 7, Publish: func(ctx context.Context, _ []event.Event) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		}}
		s.feedback = func() error {
			if s.Confirmed != 7 {
				t.Fatal("ack before Kafka", s.Confirmed)
			}
			calls++
			if calls == 2 {
				close(release)
			}
			return nil
		}
		for _, m := range []pgoutput.Message{{Kind: 'B', LSN: 42}, {Kind: 'I', Changes: []event.Event{{Op: "c"}}}, {Kind: 'C', LSN: 42, EndLSN: 43}} {
			if err := s.Apply(t.Context(), m); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 2 || s.Confirmed != 43 {
			t.Fatal(calls, s.Confirmed)
		}
	})
}

func TestFeedbackFailureCancelsPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := errors.New("feedback failed")
		stopped := make(chan struct{})
		s := Stream{Batch: 1, Confirmed: 7, feedback: func() error { return failed }, Publish: func(ctx context.Context, _ []event.Event) error {
			defer close(stopped)
			<-ctx.Done()
			return ctx.Err()
		}}
		if err := s.Apply(t.Context(), pgoutput.Message{Kind: 'B', LSN: 42}); err != nil {
			t.Fatal(err)
		}
		err := s.Apply(t.Context(), pgoutput.Message{Kind: 'I', Changes: []event.Event{{Op: "c"}}})
		if !errors.Is(err, failed) || s.Confirmed != 7 {
			t.Fatal(err, s.Confirmed)
		}
		select {
		case <-stopped:
		case <-time.After(time.Second):
			t.Fatal("publisher leaked")
		}
	})
}

// SL-F2: a partial publication silently omits source changes.
func TestPublicationCoverage(t *testing.T) {
	for _, tc := range []struct{ actions, rows, columns bool }{
		{false, true, true}, {true, false, true}, {true, true, false}, {true, true, true},
	} {
		err := validateCoverage("public.orders", tc.actions, tc.rows, tc.columns)
		if (err == nil) != (tc.actions && tc.rows && tc.columns) {
			t.Fatal(tc, err)
		}
	}
}

// SL-F4, SL-N5: reject a row larger than the entire source budget before encoding.
func TestOversizedChangeIsNotAcknowledged(t *testing.T) {
	s := Stream{Batch: 1, Confirmed: 7, Publish: func(context.Context, []event.Event) error {
		t.Fatal("oversized record reached publisher")
		return nil
	}}
	if err := s.Apply(t.Context(), pgoutput.Message{Kind: 'B', LSN: 42}); err != nil {
		t.Fatal(err)
	}
	e := event.Event{Table: "public.orders", After: map[string]any{"body": strings.Repeat("x", 8<<20)}}
	err := s.Apply(t.Context(), pgoutput.Message{Kind: 'I', Changes: []event.Event{e}})
	if err == nil || s.Confirmed != 7 || len(s.pending) != 0 {
		t.Fatal(err, s.Confirmed)
	}
}

// SL-F4: a delivery response arriving after timeout cannot advance the slot.
func TestPublicationDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		s := Stream{Batch: 1, Confirmed: 7, feedback: func() error { return nil }, Publish: func(context.Context, []event.Event) error {
			<-release
			return nil
		}}
		if err := s.Apply(t.Context(), pgoutput.Message{Kind: 'B', LSN: 42}); err != nil {
			t.Fatal(err)
		}
		err := s.Apply(t.Context(), pgoutput.Message{Kind: 'I', Changes: []event.Event{{Op: "c"}}})
		if !errors.Is(err, context.DeadlineExceeded) || s.Confirmed != 7 {
			t.Fatal(err, s.Confirmed)
		}
	})
}
