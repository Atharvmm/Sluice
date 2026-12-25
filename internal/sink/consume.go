package sink

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/progress"
	"sluice/internal/source"
)

type Consumer struct {
	Writer     Writer
	PrimaryKey []string
	Check      func(event.Event) error
	Brokers    []string
	Codec      event.Codec
	MaxRows    int
	MaxWait    time.Duration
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
		// Bound failover after a hard kill. franz-go heartbeats independently
		// while PollRecords processing is fenced against rebalances.
		kgo.SessionTimeout(12*time.Second), kgo.HeartbeatInterval(3*time.Second),
		kgo.Balancers(kgo.RangeBalancer()), kgo.BlockRebalanceOnPoll(), kgo.DisableAutoCommit(), kgo.OnPartitionsAssigned(assigned), kgo.AdjustFetchOffsetsFn(adjust),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchMaxBytes(8<<20), kgo.FetchMaxPartitionBytes(8<<20),
		kgo.FetchMinBytes(1<<20), kgo.FetchMaxWait(c.MaxWait))
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	if err := source.CreateTopics(ctx, client, topic+".dlq"); err != nil {
		return err
	}
	for ctx.Err() == nil {
		fetch := client.PollRecords(ctx, c.MaxRows)
		if err := fetch.Err(); err != nil {
			return fmt.Errorf("poll %s: %w", topic, err)
		}
		mu.Lock()
		a := assignment
		mu.Unlock()
		raw := fetch.Records()
		for len(raw) > 0 {
			first := raw[0]
			e, err := decode(c.Codec, first)
			if errors.Is(err, event.ErrRegistryUnavailable) {
				return err
			}
			if err != nil {
				if err := quarantine(ctx, client, first, "invalid envelope or key"); err != nil {
					return err
				}
				if err := c.Writer.Commit(ctx, a, []progress.Record{{Partition: first.Partition, Offset: first.Offset, Quarantined: true}}); err != nil {
					return err
				}
				raw = raw[1:]
				continue
			}
			if !c.accepts(e) {
				if err := quarantine(ctx, client, first, "contract key or mask mismatch"); err != nil {
					return err
				}
				return fmt.Errorf("%w: key or mask mismatch for %s", ErrPaused, topic)
			}
			records := make([]progress.Record, 0, min(len(raw), 1024))
			for i, r := range raw {
				current := e
				if i != 0 {
					current, err = decode(c.Codec, r)
					if err != nil || !c.accepts(current) || current.SchemaVersion != e.SchemaVersion || !slices.Equal(current.Columns, e.Columns) {
						break
					}
				}
				records = append(records, progress.Record{Partition: r.Partition, Offset: r.Offset, Event: current})
			}
			err = c.Writer.Commit(ctx, a, records)
			if errors.Is(err, lake.ErrPolicy) {
				for _, r := range raw[:len(records)] {
					if cause := quarantine(ctx, client, r, err.Error()); cause != nil {
						return cause
					}
				}
				return fmt.Errorf("%w: %w", ErrPaused, err)
			}
			if err != nil {
				return err
			}
			raw = raw[len(records):]
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}

func (c Consumer) accepts(e event.Event) bool {
	if c.Check != nil && c.Check(e) != nil {
		return false
	}
	if len(c.PrimaryKey) == 0 || e.Op == "t" {
		return true
	}
	if len(c.PrimaryKey) != len(e.Key) {
		return false
	}
	for _, name := range c.PrimaryKey {
		if e.Key[name] == nil {
			return false
		}
	}
	return true
}
