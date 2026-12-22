package lake

import (
	"testing"
	"time"
)

// SL-F10: retain current and historical references, fresh staging files,
// unrelated tables and metadata even under the same bucket.
func TestOrphanBoundary(t *testing.T) {
	cutoff := time.Unix(200, 0)
	live := map[string]bool{"t/data/old.parquet": true}
	for _, tc := range []struct {
		key      string
		modified int64
		want     bool
	}{
		{"t/data/old.parquet", 1, false}, {"t/data/fresh.parquet", 200, false}, {"other/data/x.parquet", 1, false}, {"t/data/x.avro", 1, false}, {"t/data/d=1/lost.parquet", 1, true},
	} {
		if orphan(tc.key, "t/data/", time.Unix(tc.modified, 0), cutoff, live) != tc.want {
			t.Fatal(tc)
		}
	}
}
