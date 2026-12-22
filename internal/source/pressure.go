package source

import (
	"context"
	"errors"
	"fmt"
	"github.com/apache/iceberg-go/catalog"
	"github.com/twmb/franz-go/pkg/kadm"
	"sluice/internal/lake"
	"sluice/internal/progress"
	"time"
)

// Gate belongs to a single replication loop. Poll at most once a second
// normally, then stop reading WAL while the sink catches up.
type Gate struct {
	High int64
	Read func(context.Context) (int64, error)
	next time.Time
}

func (g *Gate) Wait(ctx context.Context, heartbeat func() error) error {
	if g == nil || g.High <= 0 || time.Now().Before(g.next) {
		return nil
	}
	limit := g.High
	for {
		sample, cancel := context.WithTimeout(ctx, 5*time.Second)
		lag, err := g.Read(sample)
		cancel()
		if err != nil {
			return fmt.Errorf("measure backlog: %w", err)
		}
		if lag < limit || lag == 0 {
			g.next = time.Now().Add(time.Second)
			return nil
		}
		if heartbeat != nil {
			if err := heartbeat(); err != nil {
				return err
			}
		}
		limit = max(1, g.High/2)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Backlog uses committed Iceberg offsets. Broker group offsets are advisory.
func Backlog(ctx context.Context, admin *kadm.Client, l *lake.Lake, topics []string, report ...func(string, int64)) (int64, error) {
	ends, err := admin.ListEndOffsets(ctx, topics...)
	if err != nil {
		return 0, err
	}
	var worst int64
	for _, topic := range topics {
		end, ok := ends.Lookup(topic, 0)
		if !ok || end.Err != nil {
			return 0, fmt.Errorf("end offset missing for %s: %v", topic, end.Err)
		}
		if end.Offset == 0 {
			for _, f := range report {
				f(topic, 0)
			}
			continue
		}
		t, err := l.Load(ctx, topic, nil)
		var next int64
		if err != nil && !errors.Is(err, catalog.ErrNoSuchTable) && !errors.Is(err, catalog.ErrNoSuchNamespace) {
			return 0, err
		}
		if t != nil && t.CurrentSnapshot() != nil {
			snap := t.CurrentSnapshot()
			if snap.Summary == nil {
				return 0, errors.New("missing snapshot summary")
			}
			state, err := progress.Parse(topic, snap.Summary.Properties)
			if err != nil {
				return 0, err
			}
			next = state.Next(0)
		}
		if next > end.Offset {
			return 0, fmt.Errorf("broker behind Iceberg for %s", topic)
		}
		for _, f := range report {
			f(topic, end.Offset-next)
		}
		worst = max(worst, end.Offset-next)
	}
	return worst, nil
}
