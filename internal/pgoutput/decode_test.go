package pgoutput

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	oid = "\x00\x00\x00\x01"
	rel = "R" + oid + "public\x00orders\x00d\x00\x02" +
		"\x01id\x00\x00\x00\x00\x14\xff\xff\xff\xff" +
		"\x00note\x00\x00\x00\x00\x19\xff\xff\xff\xff"
	one = "\x00\x02t" + oid + "1"
	two = "\x00\x02t" + oid + "2"
)

func decodeOK(t *testing.T, d *Decoder, data string) Message {
	t.Helper()
	m, err := d.Decode([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	if m.Kind != data[0] {
		t.Fatalf("kind %q != %q", m.Kind, data[0])
	}
	return m
}

func TestSLF2Transaction(t *testing.T) {
	d := New()
	pos := "\x10\x20\x30\x40\x50\x60\x70\x80"
	ts := "\xff\xff\xff\xff\xff\xff\xff\xff"
	b := decodeOK(t, d, "B"+pos+ts+oid)
	c := decodeOK(t, d, "C\x00"+pos+"\x10\x20\x30\x40\x50\x60\x70\x90"+ts)
	if b.XID != 1 || b.LSN != 0x1020304050607080 || b.LSN != c.LSN || c.EndLSN != b.LSN+16 || b.Time != c.Time || c.Time != time.Date(1999, 12, 31, 23, 59, 59, 999999000, time.UTC) {
		t.Fatal(b, c)
	}
}

func TestSLF2ImagesAndToast(t *testing.T) {
	d := New()
	decodeOK(t, d, rel)
	ins := decodeOK(t, d, "I"+oid+"N"+one+"n").Changes[0]
	if ins.Table != "public.orders" || ins.SchemaVersion != 1 || ins.Op != "c" || ins.Key["id"] != "1" || !reflect.DeepEqual(ins.After, map[string]any{"id": "1", "note": nil}) {
		t.Fatal(ins)
	}
	up := decodeOK(t, d, "U"+oid+"N"+one+"u").Changes[0]
	if _, present := up.After["note"]; present || up.Op != "u" || up.Before != nil || !reflect.DeepEqual(up.Unchanged, []string{"note"}) {
		t.Fatal(up)
	}
	del := decodeOK(t, d, "D"+oid+"K"+one+"n").Changes[0]
	if del.Op != "d" || len(del.Before) != 1 || del.Before["id"] != "1" || del.Key["id"] != "1" || del.After != nil {
		t.Fatal(del)
	}
}

func TestSLF2PrimaryKeyUpdate(t *testing.T) {
	d := New()
	decodeOK(t, d, rel)
	changes := decodeOK(t, d, "U"+oid+"K"+one+"nN"+two+"t"+oid+"x").Changes
	if len(changes) != 2 || changes[0].Op != "d" || changes[0].Key["id"] != "1" || changes[1].Op != "c" || changes[1].Key["id"] != "2" || changes[1].After["note"] != "x" {
		t.Fatal(changes)
	}
}

func TestSLF2Truncate(t *testing.T) {
	d := New()
	decodeOK(t, d, rel)
	other := "\x00\x00\x00\x02"
	decodeOK(t, d, "R"+other+"public\x00items\x00"+rel[len("R"+oid+"public\x00orders\x00"):])
	changes := decodeOK(t, d, "T"+other+"\x03"+oid+other).Changes
	if len(changes) != 2 || changes[0].Op != "t" || changes[0].Table != "public.orders" || changes[1].Table != "public.items" {
		t.Fatal(changes)
	}
}

func TestSLF2MalformedInput(t *testing.T) {
	d := New()
	for _, data := range []string{rel, "I" + oid + "N" + one + "n", "U" + oid + "K" + one + "nN" + two + "n", "D" + oid + "K" + two + "n", "T" + oid + "\x00" + oid} {
		for i := 0; i < len(data); i++ {
			if _, err := d.Decode([]byte(data[:i])); err == nil {
				t.Fatalf("accepted truncated %q at %d", data, i)
			}
		}
		decodeOK(t, d, data)
	}
	for _, bad := range []string{"?", rel + "x", "I" + oid + "N" + one + "t\xff\xff\xff\xff", "I" + oid + "N\x00\x02nn", "T\xff\xff\xff\xff\x00", "D" + oid + "N" + one + "n"} {
		if _, err := d.Decode([]byte(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestSLF2FullIdentity(t *testing.T) {
	d := New()
	full := []byte(rel)
	full[len("R"+oid+"public\x00orders\x00")] = 'f'
	full[len(full)-len("\x00note\x00")-8] = 1
	if _, err := d.Decode(full); err == nil {
		t.Fatal("FULL needs explicit primary key")
	}
	d.SetPrimaryKey("public.orders", []string{"id"})
	decodeOK(t, d, string(full))
	up := decodeOK(t, d, "U"+oid+"O"+one+"t"+oid+"aN"+one+"t"+oid+"b").Changes[0]
	if up.Op != "u" || len(up.Key) != 1 || up.Before["note"] != "a" || up.After["note"] != "b" {
		t.Fatal(up)
	}
}

func TestSLF2PrimaryKeyUpdateWithToast(t *testing.T) {
	d := New()
	decodeOK(t, d, rel)
	changes := decodeOK(t, d, "U"+oid+"K"+one+"nN"+two+"u").Changes
	if len(changes) != 2 || changes[1].Before["id"] != "1" || !reflect.DeepEqual(changes[1].Unchanged, []string{"note"}) {
		t.Fatalf("old key needed to resolve unchanged values: %+v", changes)
	}
}

func TestSLF2MalformedRelationCannotReplaceKey(t *testing.T) {
	d := New()
	decodeOK(t, d, rel)
	for _, bad := range []string{
		"R" + oid + "public\x00\x00d" + rel[len("R"+oid+"public\x00orders\x00d"):],
		"R" + oid + "public\x00other\x00d" + rel[len("R"+oid+"public\x00orders\x00d"):] + "x",
	} {
		if _, err := d.Decode([]byte(bad)); err == nil {
			t.Fatalf("accepted invalid relation %q", bad)
		}
	}
	if got := decodeOK(t, d, "I"+oid+"N"+one+"n").Changes[0].Table; got != "public.orders" {
		t.Fatal(got)
	}
}

// SL-F11: transactional heartbeat metadata emits no user-table change.
func TestLogicalHeartbeat(t *testing.T) {
	d := New()
	valid := "M\x01" + strings.Repeat("\x00", 8) + "sluice\x00" + oid + "x"
	m := decodeOK(t, d, valid)
	if len(m.Changes) != 0 {
		t.Fatal(m)
	}
	if _, err := d.Decode([]byte(valid[:len(valid)-1])); err == nil {
		t.Fatal("truncated message")
	}
}
