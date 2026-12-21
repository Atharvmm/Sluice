package sink

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/progress"
)

type Consumer struct {
	Writer  Writer
	Brokers []string
	Codec   event.Codec
	MaxRows int
	MaxWait time.Duration
}

// Run uses one consumer group per table. Eager assignment plus blocking
// rebalance on poll keeps an assignment stable across a local batch. Iceberg
// ownership checks also fence delayed commits after a broker-side eviction.
func (c Consumer) Run(ctx context.Context) error {
	if c.MaxRows <= 0 || c.MaxWait <= 0 || c.Writer.Topic == "" || c.Codec == nil {
		return errors.New("invalid consumer configuration")
	}
	var mu sync.Mutex
	var assignment Assignment
	var generation int32
	assigned := func(_ context.Context, client *kgo.Client, _ map[string][]int32) {
		_, g := client.GroupMetadata()
		mu.Lock()
		generation = g
		mu.Unlock()
	}
	topic := c.Writer.Topic
	adjust := func(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
		mu.Lock()
		a := Assignment{ID: rand.Text(), Generation: generation}
		mu.Unlock()
		for p := range offsets[topic] {
			if p != 0 {
				return nil, fmt.Errorf("unexpected partition %d: demo requires a single partition", p)
			}
			a.Partitions = append(a.Partitions, p)
		}
		if len(a.Partitions) == 0 {
			return offsets, nil
		}
		state, err := c.Writer.Claim(ctx, a)
		if err != nil {
			return nil, fmt.Errorf("claim %s: %w", topic, err)
		}
		for _, p := range a.Partitions {
			offsets[topic][p] = kgo.NoResetOffset().At(state.Next(p))
		}
		mu.Lock()
		assignment = a
		mu.Unlock()
		return offsets, nil
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...), kgo.ConsumerGroup("sluice."+topic), kgo.ConsumeTopics(topic),
		kgo.Balancers(kgo.RangeBalancer()), kgo.BlockRebalanceOnPoll(), kgo.DisableAutoCommit(), kgo.OnPartitionsAssigned(assigned), kgo.AdjustFetchOffsetsFn(adjust),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchMaxBytes(8<<20), kgo.FetchMaxPartitionBytes(8<<20),
		kgo.FetchMinBytes(1<<20), kgo.FetchMaxWait(c.MaxWait))
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	for ctx.Err() == nil {
		fetch := client.PollRecords(ctx, c.MaxRows)
		if err := fetch.Err(); err != nil {
			return fmt.Errorf("poll %s: %w", topic, err)
		}
		mu.Lock()
		a := assignment
		mu.Unlock()
		records := make([]progress.Record, 0, fetch.NumRecords())
		it := fetch.RecordIter()
		for !it.Done() {
			r := it.Next()
			e, err := c.Codec.Decode(r.Value)
			if err != nil {
				return fmt.Errorf("decode %s:%d:%d: %w", r.Topic, r.Partition, r.Offset, err)
			}
			key, _, err := (event.JSON{}).Encode(e)
			if err != nil || !bytes.Equal(key, r.Key) || e.Table != topic {
				return fmt.Errorf("invalid table or key at %s:%d:%d", topic, r.Partition, r.Offset)
			}
			records = append(records, progress.Record{Partition: r.Partition, Offset: r.Offset, Event: e})
		}
		if err := c.Writer.Commit(ctx, a, records); err != nil {
			return err
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}
