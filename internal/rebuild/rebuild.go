// Package rebuild constructs immutable, isolated SL-F12 generations.
package rebuild

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/progress"
	"sluice/internal/sink"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Options struct {
	Mode, Target, DSN string
	Contract          contract.Contract
	Brokers, Columns  []string
	Codec             event.Codec
	Lake              *lake.Lake
}

type Result struct {
	Target   string `json:"target"`
	Count    int64  `json:"records"`
	Metadata string `json:"current_metadata"`
}

const sealProperty = "sluice.rebuild"

func isolated(src, dst string) error {
	valid := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]{0,62}\.[a-zA-Z_][a-zA-Z_0-9]{0,62}$`)
	if !valid.MatchString(src) || !valid.MatchString(dst) || strings.EqualFold(strings.ReplaceAll(src, ".", "_"), strings.ReplaceAll(dst, ".", "_")) {
		return errors.New("supply distinct schema.table source and target names without Iceberg aliases")
	}
	return nil
}

func (o Options) seal(n int64, id string) (string, error) {
	data, err := json.Marshal(struct {
		Mode, Target, TopicID string
		Contract              contract.Contract
		Count                 int64
	}{o.Mode, o.Target, id, o.Contract, n})
	return string(data), err
}
func (o Options) checkSeal(raw string, n int64, id string) error {
	expected, err := o.seal(n, id)
	if err != nil {
		return err
	}
	if raw != expected {
		return errors.New("target is unrelated, incomplete or modified; use a new target")
	}
	return nil
}

// Run pins the input boundary once. After sealing, retries consume only the
// target, so changes at the source cannot mix into a partially merged generation.
func (o Options) Run(ctx context.Context) (Result, error) {
	var zero Result
	if err := isolated(o.Contract.Table, o.Target); err != nil {
		return zero, err
	}
	if (o.Mode != "kafka" && o.Mode != "snapshot") || o.Codec == nil || o.Lake == nil || len(o.Brokers) == 0 || len(o.Contract.PrimaryKey) == 0 {
		return zero, errors.New("mode, codec, lake, brokers and primary key required")
	}
	policy, err := o.Contract.PolicyChecked()
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Hour)
	defer cancel()
	k, err := kgo.NewClient(kgo.SeedBrokers(o.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(15*time.Second))
	if err != nil {
		return zero, err
	}
	defer k.Close()
	count, err := o.prepare(ctx, k)
	if err != nil {
		return zero, fmt.Errorf("prepare rebuild %s: %w", o.Target, err)
	}

	// A stable claim allows a successful rerun to be a genuine no-op.
	writer := sink.Writer{MaskPolicy: o.Contract.MaskID(), Lake: o.Lake, Topic: o.Target, Policy: &policy}
	a := sink.Assignment{ID: "rebuild:" + o.Target, Partitions: []int32{0}}
	state, err := writer.Claim(ctx, a)
	if err != nil {
		return zero, fmt.Errorf("claim target: %w", err)
	}
	if state.Next(0) > count {
		return zero, errors.New("target offsets exceed sealed boundary")
	}
	err = o.read(ctx, o.Target, state.Next(0), count, func(batch []progress.Record) error {
		return writer.Commit(ctx, a, batch)
	})
	if err != nil {
		return zero, fmt.Errorf("materialize target: %w", err)
	}
	cur, err := o.Lake.Merge(ctx, o.Target)
	if err != nil {
		return zero, fmt.Errorf("merge target: %w", err)
	}
	return Result{Target: o.Target, Count: count, Metadata: cur.MetadataLocation()}, nil
}

func (o Options) prepare(ctx context.Context, k *kgo.Client) (int64, error) {
	admin := kadm.NewClient(k)
	log, err := o.Lake.Load(ctx, o.Target, nil)
	if err == nil {
		raw := log.Properties()[sealProperty]
		if raw == "" {
			return 0, errors.New("refusing to reuse an existing changelog")
		}
		count, id, err := bounds(ctx, admin, o.Target)
		if err != nil {
			return 0, err
		}
		return count, o.checkSeal(raw, count, id)
	}
	if !errors.Is(err, catalog.ErrNoSuchTable) {
		return 0, err
	}
	if _, err = o.Lake.Current(ctx, o.Target); err == nil {
		return 0, errors.New("refusing to replace existing current table")
	} else if !errors.Is(err, catalog.ErrNoSuchTable) && !errors.Is(err, catalog.ErrNoSuchNamespace) {
		return 0, err
	}

	var end int64
	if o.Mode == "kafka" {
		end, _, err = bounds(ctx, admin, o.Contract.Table)
		if err != nil {
			return 0, err
		}
	}
	// Exclusive creation is the reservation. Never append to an existing topic,
	// even one left unsealed by an interrupted PostgreSQL snapshot.
	create, cancel := context.WithTimeout(ctx, 20*time.Second)
	_, err = admin.CreateTopic(create, 1, 1, nil, o.Target)
	cancel()
	if err != nil {
		return 0, fmt.Errorf("reserve fresh target topic: %w", err)
	}
	var columns []string
	if o.Mode == "snapshot" {
		end, columns, err = o.snapshot(ctx, k)
	} else {
		columns, err = o.replay(ctx, k, end)
	}
	if err != nil {
		return 0, fmt.Errorf("unsealed target requires a new name: %w", err)
	}
	count, id, err := bounds(ctx, admin, o.Target)
	if err != nil {
		return 0, err
	}
	if count != end {
		return 0, fmt.Errorf("target contains %d records, expected %d", count, end)
	}
	seal, err := o.seal(count, id)
	if err != nil {
		return 0, err
	}
	if len(columns) == 0 {
		return 0, errors.New("provide -columns for empty or legacy source topics")
	}
	log, err = o.Lake.Load(ctx, o.Target, columns)
	if err != nil {
		return 0, err
	}
	if log.CurrentSnapshot() != nil || log.Properties()[sealProperty] != "" {
		return 0, errors.New("target changed while staging")
	}
	tx := log.NewTransaction()
	if err = tx.AssertRefSnapshotID(table.MainBranch); err != nil {
		return 0, err
	}
	if err = tx.SetProperties(iceberg.Properties{sealProperty: seal}); err != nil {
		return 0, err
	}
	write, done := context.WithTimeout(ctx, 30*time.Second)
	defer done()
	_, err = tx.Commit(write)
	return count, err
}
