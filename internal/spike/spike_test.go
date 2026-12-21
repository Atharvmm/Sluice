package spike

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// SL-F5: only offsets read back from the committed snapshot authorize recovery.
func TestSLF5ValidateSnapshot(t *testing.T) {
	withOffsets := func(offsets string) *table.Snapshot {
		return &table.Snapshot{Summary: &table.Summary{
			Properties: iceberg.Properties{"sluice.offsets": offsets},
		}}
	}
	for _, tc := range []struct {
		name     string
		snapshot *table.Snapshot
		valid    bool
	}{
		{"absent snapshot", nil, false},
		{"absent summary", &table.Snapshot{}, false},
		{"absent offsets", &table.Snapshot{Summary: &table.Summary{}}, false},
		{"stale offsets", withOffsets("orders:0:0"), false},
		{"expected next offset", withOffsets("orders:0:1"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateSnapshot(tc.snapshot); (err == nil) != tc.valid {
				t.Fatalf("valid = %v, error = %v", tc.valid, err)
			}
		})
	}
}
