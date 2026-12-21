package pgoutput_test

import (
	"bytes"
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"sluice/internal/pgoutput"
)

// SL-F2: PostgreSQL 17.6 frames captured by test/integration/TestRecordedPgoutput.
func TestPgoutputDecodeFixtures(t *testing.T) {
	raw, err := os.ReadFile("testdata/pg17.hex")
	if err != nil {
		t.Fatal(err)
	}
	decoder := pgoutput.New()
	var kinds, ops strings.Builder
	var begin pgoutput.Message
	for i, line := range bytes.Fields(raw) {
		b, err := hex.DecodeString(string(line))
		if err != nil {
			t.Fatal(err)
		}
		m, err := decoder.Decode(b)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		kinds.WriteByte(m.Kind)
		switch m.Kind {
		case 'B':
			if m.XID == 0 || m.Time.IsZero() || m.LSN == 0 {
				t.Fatal(m)
			}
			begin = m
		case 'C':
			if begin.LSN != m.LSN || begin.Time != m.Time || m.EndLSN <= m.LSN {
				t.Fatal(begin, m)
			}
		}
		for _, e := range m.Changes {
			ops.WriteString(e.Op)
			if e.Table != "public.orders" || (e.Op != "t" && e.Key["id"] != "42") {
				t.Fatal(e)
			}
			switch e.Op {
			case "c":
				if e.After["status"] != "new" {
					t.Fatal(e)
				}
			case "u":
				if e.After["status"] != "paid" || e.Before != nil {
					t.Fatal(e)
				}
			case "d":
				if e.Before["id"] != "42" || len(e.Before) != 1 || e.After != nil {
					t.Fatal(e)
				}
			}
		}
	}
	if kinds.String() != "BRIUDRTC" || ops.String() != "cudt" {
		t.Fatalf("frames %s, changes %s", kinds.String(), ops.String())
	}
}
