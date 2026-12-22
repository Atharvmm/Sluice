package chaos

import (
	"math/rand"
	"os"
	"strconv"
	"testing"

	"sluice/internal/event"
	"sluice/internal/progress"
)

// S7.4 in-memory reproducible schedules exercise the real progress planner;
// set SLUICE_SEED to replay one failing seed. Failures print the seed.
func TestOneHundredSeededInvariantSchedules(t *testing.T) {
	first, last := int64(1), int64(100)
	if v := os.Getenv("SLUICE_SEED"); v != "" {
		seed, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		first, last = seed, seed
	}
	for seed := first; ; seed++ {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) { runSchedule(t, seed) })
		if seed == last {
			break
		}
	}
}

func runSchedule(t *testing.T, seed int64) {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	const partition int32 = 0
	state := progress.State{}
	oracle := []event.Event{}
	changelog := []event.Event{}
	current := map[string]string{}
	var nextBroker int64
	var lastOffset int64
	schemaID := 1
	registered := map[int]bool{1: true}
	steps := 100 + r.Intn(300)
	for i := 0; i < steps; i++ {
		if r.Intn(29) == 0 {
			schemaID++
			registered[schemaID] = true
		}
		key := strconv.Itoa(r.Intn(9))
		seq := uint64(i)
		lsn := strconv.FormatInt(int64(i+1), 10) + "/0"
		op := []string{"c", "u", "d"}[r.Intn(3)]
		payload := strconv.Itoa(r.Intn(100000))
		e := event.Event{Op: op, Table: "public.orders", LSN: lsn, Seq: seq, SchemaVersion: schemaID, Key: map[string]any{"id": key}}
		if op != "d" {
			e.After = map[string]any{"id": key, "value": payload}
		}
		// Oracle logs committed source events. Source operations are normalized
		// to valid row state independently of the progress planner.
		if _, ok := current[key]; !ok {
			e.Op = "c"
			e.After = map[string]any{"id": key, "value": payload}
		} else if op == "c" {
			e.Op = "u"
		}
		if e.Op == "d" {
			delete(current, key)
		} else {
			current[key] = payload
		}
		oracle = append(oracle, e)
		// Randomly repeat records, simulate a failed snapshot commit, and retry
		// from durable state with contiguous broker offsets.
		copies := 1
		if r.Intn(4) == 0 {
			copies = 2
		}
		for copy := 0; copy < copies; copy++ {
			// Retry the same offset until the summary commit succeeds.
			for r.Intn(7) == 0 {
				_, _, err := state.Plan([]progress.Record{{Partition: partition, Offset: nextBroker, Event: e}})
				if err != nil {
					t.Fatalf("seed=%d retry plan: %v", seed, err)
				}
			}
			planned, out, err := state.Plan([]progress.Record{{Partition: partition, Offset: nextBroker, Event: e}})
			if err != nil {
				t.Fatalf("seed=%d plan failed: %v", seed, err)
			}
			if planned.Next(partition) <= lastOffset {
				t.Fatalf("seed=%d S-I3 offset regressed", seed)
			}
			state = planned
			lastOffset = state.Next(partition)
			nextBroker++
			for _, got := range out {
				if !registered[got.SchemaVersion] {
					t.Fatalf("seed=%d S-I5 unregistered schema %d", seed, got.SchemaVersion)
				}
				changelog = append(changelog, got)
			}
		}
	}
	// Independent oracle comparison: effective event identity and per-key order.
	if len(changelog) > len(oracle) {
		t.Fatalf("seed=%d S-I1 changelog exceeds oracle", seed)
	}
	seen := map[string]bool{}
	last := map[string]int{}
	for _, e := range changelog {
		key := e.Key["id"].(string)
		id := key + "/" + e.LSN + "/" + strconv.FormatUint(e.Seq, 10)
		if seen[id] {
			t.Fatalf("seed=%d S-I1 duplicate %s", seed, id)
		}
		seen[id] = true
		idx := int(e.Seq) + 1
		if idx <= last[key] {
			t.Fatalf("seed=%d S-I4 per-key order regressed", seed)
		}
		last[key] = idx
	}
	if len(seen) != len(changelog) {
		t.Fatalf("seed=%d S-I1 identity mismatch", seed)
	}
	for _, e := range oracle {
		if !seen[e.Key["id"].(string)+"/"+e.LSN+"/"+strconv.FormatUint(e.Seq, 10)] {
			t.Fatalf("seed=%d S-I1 missing oracle row", seed)
		}
	}
	// Current-state oracle equivalence is checked by replaying emitted events.
	merged := map[string]string{}
	for _, e := range changelog {
		k := e.Key["id"].(string)
		if e.Op == "d" {
			delete(merged, k)
		} else {
			merged[k] = e.After["value"].(string)
		}
	}
	if len(merged) != len(current) {
		t.Fatalf("seed=%d S-I2 rows differ: merged=%d source=%d", seed, len(merged), len(current))
	}
	for k, v := range current {
		if merged[k] != v {
			t.Fatalf("seed=%d S-I2 key %s differs", seed, k)
		}
	}
}
