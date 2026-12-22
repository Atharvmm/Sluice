// Package progress plans source-event deduplication and snapshot commit offsets.
package progress

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"math"
	"sluice/internal/event"
)

const offsetsKey = "sluice.offsets"
const positionsKey = "sluice.positions"

type Record struct {
	Quarantined bool
	Partition   int32
	Offset      int64
	Event       event.Event
}

type position struct {
	Empty bool   `json:"empty,omitempty"`
	LSN   uint64 `json:"lsn"`
	Phase uint8  `json:"phase"`
	Seq   uint64 `json:"seq"`
}

// State stores next broker offsets and greatest source tuple per partition.
// Its fields are private to preserve immutable planning.
type State struct {
	next      map[int32]int64
	positions map[int32]position
}

func (s State) clone() State {
	r := State{next: map[int32]int64{}, positions: map[int32]position{}}
	for k, v := range s.next {
		r.next[k] = v
	}
	for k, v := range s.positions {
		r.positions[k] = v
	}
	return r
}

func (s State) Next(partition int32) int64 {
	if n, ok := s.next[partition]; ok {
		return n
	}
	return 0
}

// Plan accepts contiguous unseen offsets, ignores old broker replays, and
// deduplicates source identities per partition. Inputs are not modified.
func (s State) Plan(records []Record) (State, []event.Event, error) {
	n := s.clone()
	out := make([]event.Event, 0, len(records))
	for _, r := range records {
		if r.Offset < 0 || r.Offset == math.MaxInt64 || r.Partition < 0 {
			return State{}, nil, fmt.Errorf("invalid partition or offset %d", r.Offset)
		}
		want := n.Next(r.Partition)
		if r.Offset < want {
			continue
		}
		if r.Offset > want {
			return State{}, nil, fmt.Errorf("partition %d offset gap: got %d, want %d", r.Partition, r.Offset, want)
		}
		if r.Quarantined {
			if _, exists := n.positions[r.Partition]; !exists {
				n.positions[r.Partition] = position{Empty: true}
			}
			n.next[r.Partition] = want + 1
			continue
		}
		hi, lo, ok := strings.Cut(r.Event.LSN, "/")
		h, eh := strconv.ParseUint(hi, 16, 32)
		l, el := strconv.ParseUint(lo, 16, 32)
		lsn := h<<32 | l
		if !ok || len(hi) > 8 || len(lo) > 8 || eh != nil || el != nil || lsn == 0 {
			return State{}, nil, fmt.Errorf("invalid source LSN %q", r.Event.LSN)
		}
		phase := uint8(1)
		if r.Event.Op == "r" {
			phase = 0
		}
		p := position{LSN: uint64(lsn), Phase: phase, Seq: r.Event.Seq}
		prev, ok := n.positions[r.Partition]
		if !ok || p.LSN > prev.LSN || p.LSN == prev.LSN && (p.Phase > prev.Phase || p.Phase == prev.Phase && p.Seq > prev.Seq) {
			out = append(out, r.Event)
			n.positions[r.Partition] = p
		}
		n.next[r.Partition] = want + 1
	}
	return n, out, nil
}

func (s State) Properties(topic string) map[string]string {
	parts := make([]int, 0, len(s.next))
	for p := range s.next {
		parts = append(parts, int(p))
	}
	sort.Ints(parts)
	items := make([]string, 0, len(parts))
	pos := map[string]position{}
	for _, v := range parts {
		p := int32(v)
		items = append(items, fmt.Sprintf("%s:%d:%d", topic, p, s.next[p]))
		if x, ok := s.positions[p]; ok {
			pos[strconv.Itoa(v)] = x
		}
	}
	b, _ := json.Marshal(pos)
	return map[string]string{offsetsKey: strings.Join(items, ","), positionsKey: string(b)}
}

func Parse(topic string, props map[string]string) (State, error) {
	if props == nil {
		return State{}, nil
	}
	o, ok := props[offsetsKey]
	if !ok {
		return State{}, errors.New("missing sluice.offsets")
	}
	raw, ok := props[positionsKey]
	if !ok {
		return State{}, errors.New("missing sluice.positions")
	}
	s := State{next: map[int32]int64{}, positions: map[int32]position{}}
	for _, item := range strings.Split(o, ",") {
		if o == "" {
			continue
		}
		fields := strings.Split(item, ":")
		if len(fields) != 3 || fields[0] != topic {
			return State{}, fmt.Errorf("invalid offset entry %q", item)
		}
		p, e := strconv.ParseInt(fields[1], 10, 32)
		if e != nil || p < 0 {
			return State{}, fmt.Errorf("invalid partition in %q", item)
		}
		n, e := strconv.ParseInt(fields[2], 10, 64)
		if e != nil || n <= 0 {
			return State{}, fmt.Errorf("invalid next offset in %q", item)
		}
		if _, exists := s.next[int32(p)]; exists {
			return State{}, fmt.Errorf("duplicate partition in %q", item)
		}
		s.next[int32(p)] = n
	}
	var positions map[string]position
	if err := json.Unmarshal([]byte(raw), &positions); err != nil {
		return State{}, fmt.Errorf("decode positions: %w", err)
	}
	if positions == nil {
		return State{}, errors.New("null source positions")
	}
	for k, v := range positions {
		if v.Empty && v != (position{Empty: true}) || !v.Empty && v.LSN == 0 || v.Phase > 1 {
			return State{}, errors.New("bad source position")
		}
		p, e := strconv.ParseInt(k, 10, 32)
		if e != nil || p < 0 {
			return State{}, fmt.Errorf("invalid position partition %q", k)
		}
		if _, ok := s.next[int32(p)]; !ok {
			return State{}, fmt.Errorf("position without offset for partition %d", p)
		}
		s.positions[int32(p)] = v
	}
	if len(s.next) != len(s.positions) {
		return State{}, errors.New("offset and position partitions mismatch")
	}
	return s, nil
}
