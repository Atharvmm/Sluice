package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/progress"
	"time"
)

var ErrPaused = errors.New("table paused")

func decode(codec event.Codec, r *kgo.Record) (event.Event, error) {
	e, err := codec.Decode(r.Value)
	for _, h := range r.Headers {
		if h.Key == event.MaskHeader {
			e.MaskPolicy = string(h.Value)
		}
	}
	if err != nil {
		return event.Event{}, err
	}
	key, _, err := (event.JSON{}).Encode(e)
	if err != nil || !bytes.Equal(key, r.Key) || e.Table != r.Topic || e.TS.IsZero() || e.SchemaVersion != event.Version(e.Columns) {
		return event.Event{}, errors.New("invalid event metadata")
	}
	switch e.Op {
	case "r", "c", "u":
		if e.After == nil {
			return event.Event{}, errors.New("missing after image")
		}
	case "d", "t":
	default:
		return event.Event{}, errors.New("unknown operation")
	}
	// Reject malformed positions before they reach the replay high watermark.
	if _, _, err := (progress.State{}).Plan([]progress.Record{{Event: e}}); err != nil {
		return event.Event{}, err
	}
	return e, nil
}

func deadLetter(r *kgo.Record, reason string) *kgo.Record {
	key := fmt.Sprintf("%s:%d:%d", r.Topic, r.Partition, r.Offset)
	body, _ := json.Marshal(map[string]any{"topic": r.Topic, "partition": r.Partition, "offset": r.Offset, "reason": reason})
	return &kgo.Record{Topic: r.Topic + ".dlq", Key: []byte(key), Value: body}
}

// A crash after the broker acknowledges can repeat the same diagnostic.
// Its key is stable and the original bytes stay at the source offset.
func quarantine(ctx context.Context, k *kgo.Client, r *kgo.Record, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := k.ProduceSync(ctx, deadLetter(r, reason)).FirstErr(); err != nil {
		return fmt.Errorf("write dead letter for %s at %d: %w", r.Topic, r.Offset, err)
	}
	return nil
}
