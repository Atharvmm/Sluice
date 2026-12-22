package lake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
)

// Compact combines small changelog files within each day in one replace
// snapshot. On a conflict, callers must replan from the latest table.
func (l *Lake) Compact(ctx context.Context, topic string, targetBytes int64) (*table.Table, error) {
	if targetBytes <= 0 {
		return nil, errors.New("compaction target bytes must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	log, err := l.Load(ctx, topic, nil)
	if err != nil {
		return nil, err
	}
	head := log.CurrentSnapshot()
	if head == nil {
		return log, nil
	}
	if head.Summary == nil {
		return nil, fmt.Errorf("compact %s: missing snapshot summary", topic)
	}
	tasks, err := log.Scan(table.WithMaxConcurrency(2)).PlanFiles(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan %s for compaction: %w", topic, err)
	}
	cfg := compaction.DefaultConfig()
	cfg.TargetFileSizeBytes = targetBytes
	cfg.MinFileSizeBytes = targetBytes - targetBytes/4
	cfg.MaxFileSizeBytes = targetBytes
	cfg.MinInputFiles = 2
	plan, err := cfg.PlanCompaction(tasks)
	if err != nil {
		return nil, fmt.Errorf("plan %s compaction: %w", topic, err)
	}
	if len(plan.Groups) == 0 {
		return log, nil
	}
	groups := make([]table.CompactionTaskGroup, len(plan.Groups))
	for i, g := range plan.Groups {
		groups[i] = table.CompactionTaskGroup{PartitionKey: g.PartitionKey, Tasks: g.Tasks, TotalSizeBytes: g.TotalSizeBytes}
	}

	// The rewrite must not silently rebase stale offsets over a concurrent
	// append. Iceberg derives fresh file statistics, we carry only Sluice state.
	props := iceberg.Properties{}
	for k, v := range head.Summary.Properties {
		if strings.HasPrefix(k, "sluice.") {
			props[k] = v
		}
	}
	txn := log.NewTransaction()
	if err := txn.AssertRefSnapshotID(table.MainBranch); err != nil {
		return nil, fmt.Errorf("pin compaction head: %w", err)
	}
	_, err = txn.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
		SnapshotProps: props,
		GroupOptions: []table.CompactionGroupOption{
			table.WithCompactionTargetFileSize(targetBytes),
			table.WithCompactionScanConcurrency(1),
			table.WithCompactionArrowBatchSize(1024),
			table.WithCompactionRecordBatchBufferSize(2),
			table.WithCompactionParquetRowGroupLimit(8192),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("rewrite %s: %w", topic, err)
	}
	committed, err := txn.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("commit %s compaction: %w", topic, err)
	}
	return committed, nil
}
