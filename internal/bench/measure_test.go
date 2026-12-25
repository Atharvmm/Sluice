package bench

import (
	"testing"
	"time"
)

// SL-N2, SL-N3: use the nearest-rank percentile, including the slow tail.
func TestPercentile(t *testing.T) {
	values := []float64{20, 5, 1, 2, 6}
	if Percentile(values, 50) != 5 || Percentile(values, 95) != 20 || Percentile(values, 99) != 20 {
		t.Fatal(values)
	}
}

// SL-N2: never replace a first observation with a later poll.
func TestSeenOnce(t *testing.T) {
	seen := NewObservations(2)
	if err := seen.Add("1,1000000\n", time.UnixMicro(1200000)); err != nil {
		t.Fatal(err)
	}
	if err := seen.Add("1,1000000\n2,1500000\n", time.UnixMicro(1800000)); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[1] != 200 || seen[2] != 300 {
		t.Fatal(seen)
	}
	if err := seen.Add("3,1\n3,2", time.UnixMicro(100)); err == nil {
		t.Fatal("accepted duplicate heartbeat")
	}
}

// SL-N3: 50% inserts, 25% updates, 25% deletes at each fixed arrival.
func TestWorkload(t *testing.T) {
	for _, rate := range []int{1000, 2000, 5000, 50000} {
		p := Load{Rate: rate, Seconds: 30}
		if p.Count() != rate*30 || p.Beats() != 60 || p.Steps() != 300 {
			t.Fatal(p)
		}
	}
}
