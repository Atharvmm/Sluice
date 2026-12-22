package lake

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/iceberg-go/table"
)

// Expire removes old snapshots from a fully merged changelog and current table.
// It fails closed unless the current table watermark is the changelog head, so
// expiry cannot remove incremental history still needed by a merge.
func (l *Lake) Expire(ctx context.Context, topic string, olderThan time.Time, retain int) error {
	if retain < 1 {
		return fmt.Errorf("retain must be positive")
	}
	if olderThan.After(time.Now()) {
		return fmt.Errorf("olderThan must not be in the future")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	log, err := l.Load(ctx, topic, nil)
	if err != nil {
		return fmt.Errorf("load changelog for expiry: %w", err)
	}
	cur, err := l.Current(ctx, topic)
	if err != nil {
		return fmt.Errorf("load current table for expiry: %w", err)
	}
	if cur.Properties()["sluice.topic"] != topic || log.Properties()["sluice.topic"] != topic {
		return fmt.Errorf("table topic mismatch for %s", topic)
	}
	logHead := log.CurrentSnapshot()
	curHead := cur.CurrentSnapshot()
	if logHead == nil || curHead == nil || logHead.Summary == nil || curHead.Summary == nil {
		return fmt.Errorf("cannot expire %s without committed changelog and current snapshots", topic)
	}
	watermark := curHead.Summary.Properties[watermark]
	if watermark == "" || watermark != fmt.Sprint(logHead.SnapshotID) {
		return fmt.Errorf("refusing expiry: current watermark %q does not equal changelog head %d", watermark, logHead.SnapshotID)
	}
	age := time.Since(olderThan)
	if age < 0 {
		return fmt.Errorf("invalid snapshot expiration age")
	}
	if err := expireTable(ctx, cur, age, retain); err != nil {
		return fmt.Errorf("expire current snapshots: %w", err)
	}
	if err := expireTable(ctx, log, age, retain); err != nil {
		return fmt.Errorf("expire changelog snapshots: %w", err)
	}
	return nil
}

func expireTable(ctx context.Context, tbl *table.Table, age time.Duration, retain int) error {
	// Keep the latest snapshot and at least one prior version for readers that
	// already resolved metadata before the maintenance commit.
	if retain < 2 {
		retain = 2
	}
	// The pinned Java REST server accepts exactly one snapshot ID in a
	// remove-snapshots update. Ask the library to expire the oldest eligible
	// snapshot, refresh, and repeat. Never race ahead of the pinned merge.
	head := tbl.CurrentSnapshot().SnapshotID
	for len(tbl.Metadata().Snapshots()) > retain {
		before := len(tbl.Metadata().Snapshots())
		if tbl.CurrentSnapshot().SnapshotID != head {
			return fmt.Errorf("head changed during expiry")
		}
		txn := tbl.NewTransaction()
		if err := txn.AssertRefSnapshotID(table.MainBranch); err != nil {
			return err
		}
		if err := txn.ExpireSnapshotsWithContext(ctx, table.WithOlderThan(age), table.WithRetainLast(before-1), table.WithPostCommit(false)); err != nil {
			return err
		}
		fresh, err := txn.Commit(ctx)
		if err != nil {
			return err
		}
		if len(fresh.Metadata().Snapshots()) >= before {
			return nil
		}
		tbl = fresh
	}
	return nil
}
