package lake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func orphan(key, prefix string, modified, cutoff time.Time, live map[string]bool) bool {
	return strings.HasPrefix(key, prefix) && strings.HasSuffix(key, ".parquet") && modified.Before(cutoff) && !live[key]
}

// CleanOrphans only considers immutable Sluice data objects under the table's
// own data prefix. Require a full day of grace for in-flight writers. Check
// every retained snapshot and recheck the table metadata before deleting.
func (l *Lake) CleanOrphans(ctx context.Context, topic, endpoint string, age time.Duration, remove bool) (int, error) {
	if age < 24*time.Hour {
		return 0, errors.New("orphan grace must be at least 24 hours")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return 0, err
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) { o.BaseEndpoint = aws.String(endpoint); o.UsePathStyle = true })
	cutoff := time.Now().Add(-age)
	count := 0
	for _, load := range []func() (*table.Table, error){
		func() (*table.Table, error) { return l.Load(ctx, topic, nil) },
		func() (*table.Table, error) { return l.Current(ctx, topic) },
	} {
		tbl, err := load()
		if err != nil {
			return count, err
		}
		loc, ok := strings.CutPrefix(tbl.Location(), "s3://")
		bucket, key, hasDir := strings.Cut(loc, "/")
		if !ok || !hasDir || key == "" || bucket == "" || strings.ContainsAny(key, "%?#") || strings.Contains(key, "..") {
			return count, fmt.Errorf("unsafe table location %q", tbl.Location())
		}
		prefix := strings.TrimRight(key, "/") + "/data/"
		live := map[string]bool{}
		for _, snap := range tbl.Metadata().Snapshots() {
			tasks, err := tbl.Scan(table.WithSnapshotID(snap.SnapshotID)).PlanFiles(ctx)
			if err != nil {
				return count, err
			}
			for _, task := range tasks {
				path, ok := strings.CutPrefix(task.File.FilePath(), "s3://"+bucket+"/")
				if !ok || !strings.HasPrefix(path, prefix) || strings.Contains(path, "%") || len(task.DeleteFiles)+len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) > 0 {
					return count, errors.New("unexpected data path or delete file, refusing cleanup")
				}
				live[path] = true
			}
		}
		pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				return count, err
			}
			for _, obj := range page.Contents {
				if obj.Key == nil || obj.LastModified == nil || obj.ETag == nil || !orphan(*obj.Key, prefix, *obj.LastModified, cutoff, live) {
					continue
				}
				if remove {
					fresh, err := load()
					if err != nil {
						return count, err
					}
					if fresh.MetadataLocation() != tbl.MetadataLocation() {
						return count, errors.New("table changed during cleanup, retry")
					}
					if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: obj.Key, IfMatch: obj.ETag}); err != nil {
						return count, fmt.Errorf("remove orphan: %w", err)
					}
				}
				count++
			}
		}
	}
	return count, nil
}
