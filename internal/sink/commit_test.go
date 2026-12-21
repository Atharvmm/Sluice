package sink

import (
	"sluice/internal/progress"
	"testing"
)

// SL-F5/F6: takeover changes ownership even when no offset moved.
func TestFence(t *testing.T) {
	old := Assignment{ID: "old", Partitions: []int32{1}}
	fresh := Assignment{ID: "new", Partitions: []int32{1}}
	owners := map[int32]string{0: "other"}
	old.claim(owners)
	records := []progress.Record{{Partition: 1}}
	if !old.owns(owners, records) {
		t.Fatal("claim failed")
	}
	fresh.claim(owners)
	if old.owns(owners, records) || !fresh.owns(owners, records) || owners[0] != "other" {
		t.Fatal(owners)
	}
}
