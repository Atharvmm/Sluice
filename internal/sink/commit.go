// Package sink commits Kafka progress and changelog rows to one Iceberg snapshot.
package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iceberg-go"
	"slices"
	"sluice/internal/event"
	"sluice/internal/evolution"
	"sluice/internal/lake"
	"sluice/internal/progress"
)

var ErrFenced = errors.New("assignment superseded")

type Assignment struct {
	ID         string
	Generation int32
	Partitions []int32
}

func (a Assignment) claim(owners map[int32]string) {
	for _, p := range a.Partitions {
		owners[p] = a.ID
	}
}
func (a Assignment) owns(owners map[int32]string, records []progress.Record) bool {
	for _, r := range records {
		if a.ID == "" || owners[r.Partition] != a.ID {
			return false
		}
	}
	return true
}

type Writer struct {
	MaskPolicy   string
	Lake         *lake.Lake
	Policy       *evolution.Policy
	Topic        string
	Columns      []string
	BeforeCommit func() error
	AfterCommit  func() error
	Observed     func(event.Event, int, time.Duration)
}

func (w Writer) Claim(ctx context.Context, a Assignment) (progress.State, error) {
	return w.update(ctx, a, nil)
}
func (w Writer) Commit(ctx context.Context, a Assignment, records []progress.Record) error {
	if len(records) == 0 {
		return nil
	}
	for len(records) > 0 {
		end := 1
		for end < len(records) && records[end].Event.SchemaVersion == records[0].Event.SchemaVersion && slices.Equal(records[end].Event.Columns, records[0].Event.Columns) {
			end++
		}
		if _, err := w.update(ctx, a, records[:end]); err != nil {
			return err
		}
		records = records[end:]
	}
	return nil
}

// Always reread authoritative metadata after conflicts or ambiguous responses.
// An acquisition may not overwrite a claim made by someone else during a retry.
func (w Writer) update(ctx context.Context, a Assignment, records []progress.Record) (progress.State, error) {
	started := time.Now()
	var zero progress.State
	if a.ID == "" || len(a.Partitions) == 0 {
		return zero, errors.New("empty assignment")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var previous map[int32]string
	var last error
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-time.After(100 * time.Millisecond << attempt):
			}
		}
		tbl, err := w.Lake.Load(ctx, w.Topic, w.Columns)
		if err != nil {
			last = err
			continue
		}
		owners := map[int32]string{}
		generations := map[int32]int32{}
		var props iceberg.Properties
		if snap := tbl.CurrentSnapshot(); snap != nil {
			if snap.Summary == nil {
				return zero, errors.New("missing Iceberg summary")
			}
			props = snap.Summary.Properties
			if props[event.MaskHeader] != w.MaskPolicy {
				return zero, fmt.Errorf("%w: changed mask policy requires rebuild", ErrPaused)
			}
			if err := json.Unmarshal([]byte(props["sluice.generations"]), &generations); err != nil || generations == nil {
				return zero, errors.New("invalid ownership generation")
			}
			if err := json.Unmarshal([]byte(props["sluice.owners"]), &owners); err != nil || owners == nil {
				return zero, errors.New("missing or corrupt partition ownership")
			}
		}
		state, err := progress.Parse(w.Topic, props)
		if err != nil {
			return zero, fmt.Errorf("load %s progress: %w", w.Topic, err)
		}
		if records == nil {
			if previous == nil {
				previous = make(map[int32]string)
				for _, p := range a.Partitions {
					previous[p] = owners[p]
				}
			}
			same := true
			for _, p := range a.Partitions {
				if generations[p] > a.Generation || generations[p] > 0 && generations[p] == a.Generation && a.ID != owners[p] {
					return zero, ErrFenced
				}
				generations[p] = a.Generation
				if owners[p] != a.ID {
					same = false
					if owners[p] != previous[p] {
						return zero, ErrFenced
					}
				}
			}
			if same {
				return state, nil
			}
			a.claim(owners)
		} else if !a.owns(owners, records) {
			return zero, ErrFenced
		}
		next, events, err := state.Plan(records)
		if err != nil {
			return zero, err
		}
		if records != nil {
			advanced := false
			for _, r := range records {
				if next.Next(r.Partition) > state.Next(r.Partition) {
					advanced = true
					break
				}
			}
			if !advanced {
				return state, nil
			}
		}
		if len(events) > 0 {
			policy := evolution.Default()
			if w.Policy != nil {
				policy = *w.Policy
			}
			tbl, last = w.Lake.Evolve(ctx, tbl, events[0], policy)
			if errors.Is(last, lake.ErrPolicy) {
				return zero, last
			}
			if last != nil {
				continue
			}
		}
		summary := next.Properties(w.Topic)
		if w.MaskPolicy != "" {
			summary[event.MaskHeader] = w.MaskPolicy
		}
		encoded, err := json.Marshal(owners)
		if err != nil {
			return zero, err
		}
		summary["sluice.owners"] = string(encoded)
		gens, err := json.Marshal(generations)
		if err != nil {
			return zero, err
		}
		summary["sluice.generations"] = string(gens)
		before := w.BeforeCommit
		if records == nil {
			before = nil
		}
		_, last = w.Lake.Append(ctx, tbl, events, summary, before)
		if last != nil {
			continue
		}
		if len(events) > 0 && w.Observed != nil {
			w.Observed(events[len(events)-1], len(events), time.Since(started))
		}
		if records != nil && w.AfterCommit != nil {
			if err := w.AfterCommit(); err != nil {
				return zero, err
			}
		}
		return next, nil
	}
	return zero, fmt.Errorf("commit %s after retries: %w", w.Topic, last)
}
