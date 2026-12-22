package rebuild

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/progress"
	"sluice/internal/source"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func bounds(ctx context.Context, admin *kadm.Client, topic string) (int64, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	start, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, "", err
	}
	lo, ok := start.Lookup(topic, 0)
	if !ok || len(start[topic]) != 1 || lo.Err != nil || lo.Offset != 0 {
		return 0, "", fmt.Errorf("%s must have one intact partition starting at zero", topic)
	}
	end, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, "", err
	}
	hi, ok := end.Lookup(topic, 0)
	if !ok || hi.Err != nil || hi.Offset < 0 {
		return 0, "", fmt.Errorf("cannot read end of %s", topic)
	}
	meta, err := admin.ListTopics(ctx, topic)
	if err != nil {
		return 0, "", err
	}
	info, ok := meta[topic]
	if !ok || info.Err != nil || len(info.Partitions) != 1 {
		return 0, "", fmt.Errorf("invalid topic metadata for %s", topic)
	}
	return hi.Offset, info.ID.String(), nil
}

func decode(codec event.Codec, c contract.Contract, topic string, r *kgo.Record, want int64) (event.Event, error) {
	var zero event.Event
	if r.Partition != 0 || r.Offset != want || r.Topic != topic {
		return zero, fmt.Errorf("expected %s partition 0 offset %d", topic, want)
	}
	e, err := codec.Decode(r.Value)
	for _, h := range r.Headers {
		if h.Key == event.MaskHeader {
			e.MaskPolicy = string(h.Value)
		}
	}
	if err != nil {
		return zero, fmt.Errorf("decode offset %d: %w", want, err)
	}
	key, err := json.Marshal(e.Key)
	if err != nil || e.Table != topic || !bytes.Equal(key, r.Key) || e.SchemaVersion != event.Version(e.Columns) || e.TS.IsZero() {
		return zero, fmt.Errorf("invalid envelope at offset %d", want)
	}
	if e.Op != "t" {
		if len(c.PrimaryKey) != len(e.Key) {
			return zero, errors.New("unexpected primary key width")
		}
		for _, k := range c.PrimaryKey {
			if e.Key[k] == nil {
				return zero, errors.New("invalid primary key")
			}
		}
	}
	switch e.Op {
	case "c", "u", "r":
		if e.After == nil {
			return zero, errors.New("missing row")
		}
	case "d", "t":
	default:
		return zero, errors.New("unknown operation")
	}
	// Kafka records have already passed through masking. Validate their
	// contract against the source name without hashing a second time.
	e.Table = c.Table
	if err := c.CheckMasked(e); err != nil {
		return zero, fmt.Errorf("mask policy at offset %d: %w", want, err)
	}
	e.Table = topic
	if _, _, err := (progress.State{}).Plan([]progress.Record{{Event: e}}); err != nil {
		return zero, fmt.Errorf("invalid position at offset %d: %w", want, err)
	}
	return e, nil
}

func (o Options) read(ctx context.Context, topic string, start, end int64, emit func([]progress.Record) error) error {
	if start == end {
		return nil
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(o.Brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NoResetOffset().At(start)}}), kgo.FetchMaxBytes(4<<20), kgo.FetchMaxPartitionBytes(4<<20))
	if err != nil {
		return err
	}
	defer client.Close()
	for next := start; next < end; {
		read, cancel := context.WithTimeout(ctx, 30*time.Second)
		fetch := client.PollRecords(read, int(min(512, end-next)))
		cancel()
		if err := fetch.Err(); err != nil {
			return err
		}
		var batch []progress.Record
		for _, r := range fetch.Records() {
			e, err := decode(o.Codec, o.Contract, topic, r, next)
			if err != nil {
				return err
			}
			batch = append(batch, progress.Record{Offset: next, Event: e})
			next++
		}
		if len(batch) == 0 {
			return fmt.Errorf("missing record at %d", next)
		}
		if err := emit(batch); err != nil {
			return err
		}
	}
	return nil
}

func (o Options) replay(ctx context.Context, k *kgo.Client, end int64) ([]string, error) {
	publish := source.Publisher(k, o.Codec)
	var columns []string
	err := o.read(ctx, o.Contract.Table, 0, end, func(records []progress.Record) error {
		rows := make([]event.Event, len(records))
		for i, r := range records {
			if r.Offset == 0 {
				for _, f := range r.Event.Columns {
					columns = append(columns, f.Name)
				}
			}
			rows[i] = r.Event
			rows[i].Table = o.Target
		}
		return publish(ctx, rows)
	})
	if len(columns) == 0 {
		columns = o.Contract.Visible(o.Columns)
	}
	return columns, err
}
