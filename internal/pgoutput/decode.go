// Package pgoutput decodes one text-mode protocol v1 message at a time (SL-F2).
package pgoutput

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	"sluice/internal/event"
)

type Message struct {
	RelationID  uint32
	Columns     []event.Column
	Kind        byte
	LSN, EndLSN uint64
	XID         uint32
	Time        time.Time
	Changes     []event.Event
}

type relation struct {
	table         string
	columns, keys []string
	descriptor    []event.Column
}

// Decoder owns the relation cache of one replication stream. Use a new instance
// after reconnecting and feed messages in WAL order from one goroutine.
type Decoder struct {
	relations   map[uint32]relation
	primaryKeys map[string][]string
}

func New() *Decoder {
	return &Decoder{relations: make(map[uint32]relation), primaryKeys: make(map[string][]string)}
}

// SetPrimaryKey configures a schema-qualified table before decoding its Relation.
// FULL replica identity flags all columns, so it needs the actual primary key.
func (d *Decoder) SetPrimaryKey(table string, columns []string) {
	d.primaryKeys[table] = slices.Clone(columns)
}

func (d *Decoder) Decode(data []byte) (Message, error) {
	p := cursor{data: data}
	m := Message{Kind: p.byte()}
	switch m.Kind {
	case 'B':
		m.LSN = p.u64()
		m.Time = p.timestamp()
		m.XID = p.u32()
	case 'C':
		if p.byte() != 0 {
			return Message{}, fmt.Errorf("invalid commit flags")
		}
		m.LSN = p.u64()
		m.EndLSN = p.u64()
		m.Time = p.timestamp()
	case 'R':
		id := p.u32()
		r, err := d.readRelation(&p)
		if err != nil {
			return Message{}, err
		}
		if err := p.finish(); err != nil {
			return Message{}, err
		}
		d.relations[id] = r
		m.RelationID = id
		m.Columns = r.descriptor
	case 'I', 'U', 'D':
		r, err := d.lookup(p.u32())
		if err != nil {
			return Message{}, err
		}
		m.Changes, err = r.changes(&p, m.Kind)
		for i := range m.Changes {
			m.Changes[i].Columns = r.descriptor
		}
		if err != nil {
			return Message{}, fmt.Errorf("%s %c: %w", r.table, m.Kind, err)
		}
	case 'T':
		count := p.u32()
		if p.byte() & ^byte(3) != 0 || count == 0 || uint64(count)*4 != uint64(len(p.data)) {
			return Message{}, fmt.Errorf("invalid truncate header")
		}
		for range count {
			r, err := d.lookup(p.u32())
			if err != nil {
				return Message{}, err
			}
			m.Changes = append(m.Changes, event.Event{Op: "t", Columns: r.descriptor, Table: r.table, SchemaVersion: 1})
		}
	case 'M':
		if p.byte() > 1 {
			return Message{}, fmt.Errorf("invalid logical message flags")
		}
		p.u64()
		p.name()
		p.take(int(p.u32()))
	case 'Y': // Type metadata, values remain text.
		p.u32()
		p.name()
		p.name()
	case 'O': // Origin
		p.u64()
		p.name()
	default:
		return Message{}, fmt.Errorf("unsupported pgoutput kind %q", m.Kind)
	}
	if err := p.finish(); err != nil {
		return Message{}, fmt.Errorf("pgoutput %c: %w", m.Kind, err)
	}
	return m, nil
}

func (d *Decoder) lookup(id uint32) (relation, error) {
	r, ok := d.relations[id]
	if !ok {
		return relation{}, fmt.Errorf("unknown relation OID %d", id)
	}
	return r, nil
}

func (d *Decoder) readRelation(p *cursor) (relation, error) {
	ns := p.name()
	if ns == "" {
		ns = "pg_catalog"
	}
	name := p.name()
	if name == "" {
		return relation{}, fmt.Errorf("empty relation name")
	}
	r := relation{table: ns + "." + name}
	identity := p.byte()
	n := p.u16()
	for range n {
		flags := p.byte()
		col := p.name()
		oid, mod := p.u32(), int32(p.u32())
		r.descriptor = append(r.descriptor, event.Column{Name: col, OID: oid, Modifier: mod, Key: flags == 1})
		if p.err != nil {
			return relation{}, p.err
		}
		if col == "" || flags > 1 || slices.Contains(r.columns, col) {
			return relation{}, fmt.Errorf("%s: invalid column metadata", r.table)
		}
		r.columns = append(r.columns, col)
		if flags == 1 {
			r.keys = append(r.keys, col)
		}
	}
	if configured, ok := d.primaryKeys[r.table]; ok {
		for _, name := range configured {
			if !slices.Contains(r.keys, name) {
				return relation{}, fmt.Errorf("%s: missing identity column %s", r.table, name)
			}
		}
		r.keys = configured
	} else if identity != 'd' {
		return relation{}, fmt.Errorf("%s: explicit primary key needed for replica identity %q", r.table, identity)
	}
	if len(r.keys) == 0 {
		return relation{}, fmt.Errorf("%s: no primary key", r.table)
	}
	return r, nil
}

type image struct {
	values, key map[string]any
	unchanged   []string
}

func (r relation) tuple(p *cursor, keyOnly bool) (image, error) {
	if int(p.u16()) != len(r.columns) {
		return image{}, fmt.Errorf("tuple width mismatch")
	}
	row := image{values: make(map[string]any), key: make(map[string]any)}
	for _, col := range r.columns {
		switch tag := p.byte(); tag {
		case 'n':
			row.values[col] = nil
		case 'u':
			row.unchanged = append(row.unchanged, col)
		case 't':
			raw := p.take(int(p.u32()))
			if !utf8.Valid(raw) {
				return image{}, fmt.Errorf("invalid UTF-8 in %s", col)
			}
			row.values[col] = string(raw)
		default:
			return image{}, fmt.Errorf("invalid text tuple tag %q", tag)
		}
		if p.err != nil {
			return image{}, p.err
		}
	}
	for _, key := range r.keys {
		if row.values[key] == nil {
			return image{}, fmt.Errorf("missing key %s", key)
		}
		row.key[key] = row.values[key]
	}
	// K tuples pad non-key columns with NULL. They are not known old values.
	if keyOnly {
		row.values = maps.Clone(row.key)
	}
	return row, nil
}

func (r relation) changes(p *cursor, kind byte) ([]event.Event, error) {
	tag := p.byte()
	var old image
	var err error
	if kind != 'I' && (tag == 'K' || tag == 'O') {
		old, err = r.tuple(p, tag == 'K')
		if err != nil {
			return nil, err
		}
		if kind == 'U' {
			tag = p.byte()
		}
	}
	del := event.Event{Table: r.table, SchemaVersion: 1, Op: "d", Key: old.key, Before: old.values}
	if kind == 'D' {
		if old.key == nil {
			return nil, fmt.Errorf("missing old tuple")
		}
		return []event.Event{del}, nil
	}
	if tag != 'N' {
		return nil, fmt.Errorf("missing new tuple")
	}
	next, err := r.tuple(p, false)
	if err != nil {
		return nil, err
	}
	change := event.Event{Table: r.table, SchemaVersion: 1, Op: "c", Key: next.key, After: next.values, Unchanged: next.unchanged}
	if kind == 'U' {
		if old.key != nil && !maps.Equal(old.key, next.key) {
			// Unchanged TOAST may need resolving against the previous key.
			if len(next.unchanged) > 0 {
				change.Before = maps.Clone(old.values)
			}
			return []event.Event{del, change}, nil
		}
		change.Op = "u"
		change.Before = old.values
	}
	return []event.Event{change}, nil
}

// cursor remembers the first short read. No message is returned or cached
// before finish verifies that the entire frame was consumed.
type cursor struct {
	data []byte
	err  error
}

func (p *cursor) take(n int) []byte {
	if n < 0 || n > len(p.data) {
		p.err = io.ErrUnexpectedEOF
		return nil
	}
	b := p.data[:n]
	p.data = p.data[n:]
	return b
}
func (p *cursor) byte() byte {
	if b := p.take(1); b != nil {
		return b[0]
	}
	return 0
}
func (p *cursor) u16() uint16 {
	if b := p.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}
func (p *cursor) u32() uint32 {
	if b := p.take(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}
func (p *cursor) u64() uint64 {
	if b := p.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}
func (p *cursor) timestamp() time.Time {
	us := int64(p.u64())
	return time.Unix(946684800+us/1e6, (us%1e6)*1000).UTC()
}
func (p *cursor) name() string {
	n := bytes.IndexByte(p.data, 0)
	if n < 0 {
		p.err = io.ErrUnexpectedEOF
		return ""
	}
	raw := p.take(n + 1)[:n]
	if !utf8.Valid(raw) {
		p.err = fmt.Errorf("invalid UTF-8 in identifier")
	}
	return string(raw)
}
func (p *cursor) finish() error {
	if p.err != nil {
		return p.err
	}
	if len(p.data) != 0 {
		return fmt.Errorf("unexpected trailing bytes: %d", len(p.data))
	}
	return nil
}
