// Package source streams committed pgoutput transactions into bounded Kafka batches.
package source

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/pgoutput"
)

type Stream struct {
	Gate         *Gate
	Batch        int
	Publish      func(context.Context, []event.Event) error
	Confirmed    uint64
	tx           pgoutput.Message
	seq          uint64
	pending      []event.Event
	pendingBytes int
	feedback     func() error
}

const (
	batchByteLimit   = 8 << 20
	feedbackInterval = 3 * time.Second
)

// The text-mode decoder produces strings and nil. Budget the retained payload
// plus map entries before JSON encoding, independently of the row count.
func retainedBytes(e event.Event) int {
	n := 256 + len(e.Table) + len(e.LSN)
	for _, image := range []map[string]any{e.Key, e.Before, e.After} {
		for name, v := range image {
			text, _ := v.(string)
			n += 64 + len(name) + len(text)
		}
	}
	for _, name := range e.Unchanged {
		n += 16 + len(name)
	}
	return n
}

// Protocol v1 only emits committed transactions. BEGIN carries the final LSN
// and commit time, so large transactions can be sent without buffering to COMMIT.
// Discard this stream on any error. Restart from the last confirmed position.
func (s *Stream) Apply(ctx context.Context, m pgoutput.Message) error {
	switch m.Kind {
	case 'B':
		if s.tx.Kind != 0 || m.LSN == 0 || s.Batch <= 0 {
			return fmt.Errorf("invalid transaction start at %X", m.LSN)
		}
		s.tx = m
		s.seq = 0
	case 'C':
		if s.tx.Kind != 'B' || s.tx.LSN != m.LSN || m.EndLSN <= m.LSN || m.EndLSN < s.Confirmed {
			return fmt.Errorf("inconsistent commit at %X", m.LSN)
		}
		if err := s.flush(ctx); err != nil {
			return err
		}
		s.Confirmed = m.EndLSN
		s.tx = pgoutput.Message{}
	default:
		for _, e := range m.Changes {
			if s.tx.Kind != 'B' {
				return fmt.Errorf("change outside transaction")
			}
			e.SchemaVersion = event.Version(e.Columns)
			e.TxID = s.tx.XID
			e.TS = s.tx.Time.UTC()
			e.LSN = pglogrepl.LSN(s.tx.LSN).String()
			e.Seq = s.seq
			s.seq++
			size := retainedBytes(e)
			if size > batchByteLimit {
				return fmt.Errorf("%s at %s exceeds %d-byte source batch limit", e.Table, e.LSN, batchByteLimit)
			}
			if s.pendingBytes+size > batchByteLimit {
				if err := s.flush(ctx); err != nil {
					return err
				}
			}
			s.pending = append(s.pending, e)
			s.pendingBytes += size
			if len(s.pending) == s.Batch {
				if err := s.flush(ctx); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
func (s *Stream) flush(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}
	if err := s.Gate.Wait(ctx, s.feedback); err != nil {
		return err
	}
	if err := s.publishBatch(ctx); err != nil {
		return fmt.Errorf("publish tx %d: %w", s.tx.XID, err)
	}
	clear(s.pending)
	s.pending = s.pending[:0]
	s.pendingBytes = 0
	return nil
}

// Only the reader touches pgconn. While a single batch is in flight, stop
// reading WAL and keep reporting the last acknowledged transaction boundary.
func (s *Stream) publishBatch(ctx context.Context) error {
	if s.feedback == nil {
		return s.Publish(ctx, s.pending)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ticks := time.NewTicker(feedbackInterval)
	defer ticks.Stop()
	done := make(chan error, 1)
	publish, batch := s.Publish, s.pending
	go func() { done <- publish(ctx, batch) }()
	for {
		select {
		case err := <-done:
			return err
		case <-ticks.C:
			if err := s.feedback(); err != nil {
				return err
			}
		case <-ctx.Done():
			// An idempotent producer may still be awaiting a response. Leave
			// the batch untouched on failure and discard the stream on exit.
			return ctx.Err()
		}
	}
}

func Publisher(client *kgo.Client, codec event.Codec) func(context.Context, []event.Event) error {
	return func(ctx context.Context, rows []event.Event) error {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		records, err := encodeRecords(codec, rows)
		if err != nil {
			return err
		}
		// Keep each synchronous request below the configured producer limit.
		// No later request may overtake an unsuccessful prefix.
		for len(records) > 0 {
			n, size := 0, 0
			for n < len(records) {
				cost := len(records[n].Key) + len(records[n].Value) + 128
				if size+cost > 900000 {
					break
				}
				size += cost
				n++
			}
			if err := client.ProduceSync(ctx, records[:n]...).FirstErr(); err != nil {
				return err
			}
			records = records[n:]
		}
		return nil
	}
}

func encodeRecords(codec event.Codec, rows []event.Event) ([]*kgo.Record, error) {
	records := make([]*kgo.Record, 0, len(rows))
	for _, e := range rows {
		key, value, err := codec.Encode(e)
		if err != nil {
			return nil, err
		}
		if len(key)+len(value)+128 > 900000 {
			return nil, fmt.Errorf("record exceeds 900000 byte producer budget at %s/%d", e.LSN, e.Seq)
		}
		record := &kgo.Record{Topic: e.Table, Key: key, Value: value, Partition: 0}
		if e.MaskPolicy != "" {
			record.Headers = []kgo.RecordHeader{{Key: event.MaskHeader, Value: []byte(e.MaskPolicy)}}
		}
		records = append(records, record)
	}
	return records, nil
}
