package avro

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/linkedin/goavro/v2"
	"sluice/internal/event"
)

func fixture() event.Event {
	columns := []event.Column{{Name: "id", OID: 20, Key: true, Modifier: -1}, {Name: "amount", OID: 1700, Modifier: 1234}, {Name: "optional", OID: 25, NullableAddition: true}, {Name: "body", OID: 25}}
	return event.Event{Table: "public.orders", Op: "u", LSN: "A/FF", Seq: math.MaxInt64, TxID: math.MaxUint32, TS: time.Date(2026, 12, 22, 1, 2, 3, 456789000, time.UTC), SchemaVersion: event.Version(columns), Columns: columns,
		Key: map[string]any{"id": "9007199254740993"}, Before: map[string]any{"id": "9007199254740993", "amount": "0.00"}, After: map[string]any{"id": "9007199254740993", "amount": "1000000000.100", "optional": nil}, Unchanged: []string{"body"}}
}

func testCodec(t *testing.T) (event.Codec, *goavro.Codec) {
	t.Helper()
	registered := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/subjects/sluice-envelope-value/versions" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var body struct{ Schema, SchemaType string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.SchemaType != "AVRO" {
			t.Errorf("registration %v %s", err, body.SchemaType)
		}
		registered <- body.Schema
		w.Write([]byte(`{"id":16909060}`))
	}))
	defer server.Close()
	c, err := New(t.Context(), server.URL+"/")
	if err != nil {
		t.Fatal(err)
	}
	native, err := goavro.NewCodec(<-registered)
	if err != nil {
		t.Fatal(err)
	}
	return c, native
}

// SL-F3, SL-F8: registry schema alone must decode native fields, including
// exact decimal strings, true nulls, TOAST and source field metadata.
func TestRegistryRoundTrip(t *testing.T) {
	c, native := testCodec(t)
	e := fixture()
	key, value, err := c.Encode(e)
	if err != nil {
		t.Fatal(err)
	}
	legacyKey, legacy, err := (event.JSON{}).Encode(e)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(key, legacyKey) || !bytes.Equal(value[:5], []byte{0, 1, 2, 3, 4}) {
		t.Fatal(string(key), value[:5])
	}
	decoded, left, err := native.NativeFromBinary(value[5:])
	if err != nil || len(left) != 0 {
		t.Fatal(err, len(left))
	}
	data := decoded.(map[string]any)
	if data["op"] != "u" || data["tx_id"] != int64(math.MaxUint32) || data["ts"] != e.TS || data["columns"] == nil {
		t.Fatal(data)
	}
	for _, payload := range [][]byte{value, legacy} {
		got, err := c.Decode(payload)
		if err != nil || !reflect.DeepEqual(got, e) {
			t.Fatal(got, err)
		}
	}
	e = event.Event{Table: e.Table, LSN: "1/1", Op: "t", TS: e.TS, SchemaVersion: 1}
	key, value, err = c.Encode(e)
	if err != nil || string(key) != "null" {
		t.Fatal(key, err)
	}
	got, err := c.Decode(value)
	if err != nil || !reflect.DeepEqual(got, e) {
		t.Fatal(got, err)
	}
}

// SL-F3, SL-F16: never silently reinterpret another schema's bytes.
func TestInvalidFrames(t *testing.T) {
	c, _ := testCodec(t)
	_, data, err := c.Encode(fixture())
	if err != nil {
		t.Fatal(err)
	}
	wrong := bytes.Clone(data)
	binary.BigEndian.PutUint32(wrong[1:], 11)
	for _, payload := range [][]byte{nil, {}, data[:4], data[:len(data)-1], append(bytes.Clone(data), 1), wrong, []byte("{}"), []byte("null")} {
		if _, err := c.Decode(payload); err == nil {
			t.Errorf("accepted malformed frame of length %d", len(payload))
		}
	}
	for _, mutate := range []func(*event.Event){
		func(e *event.Event) { e.Op = "?" }, func(e *event.Event) { e.Key = nil }, func(e *event.Event) { e.Seq = math.MaxUint64 }, func(e *event.Event) { e.LSN = "bad" }, func(e *event.Event) { e.SchemaVersion++ }, func(e *event.Event) { e.After["id"] = int64(9) },
	} {
		e := fixture()
		mutate(&e)
		if _, _, err := c.Encode(e); err == nil {
			t.Fatal("accepted invalid event")
		}
		_, legacy, _ := (event.JSON{}).Encode(e)
		if _, err := c.Decode(legacy); err == nil {
			t.Fatal("accepted invalid historical JSON")
		}
	}
}

// SL-F3: registry unavailability or an invalid ID must prevent startup.
func TestRegistrationFailure(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{{409, `{"id":1}`}, {200, `{"id":0}`}, {200, `{"id":-1}`}, {200, `{"id":4294967296}`}, {200, "{}"}, {200, "oops"}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status); w.Write([]byte(tc.body)) }))
		_, err := New(t.Context(), srv.URL)
		srv.Close()
		if err == nil {
			t.Fatal(tc)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := New(ctx, "http://localhost:8081"); err == nil {
		t.Fatal("ignored canceled registration")
	}
}

// SL-N5, SL-F16: an untrusted count must not become an unbounded allocation.
// This runs through an independent encoder to bypass producer validation.
func TestRejectOversizedCollection(t *testing.T) {
	c, native := testCodec(t)
	e := fixture()
	e.Columns = nil
	e.SchemaVersion = 1
	_, data, err := c.Encode(e)
	if err != nil {
		t.Fatal(err)
	}
	value, _, err := native.NativeFromBinary(data[5:])
	if err != nil {
		t.Fatal(err)
	}
	oversized := make(map[string]any)
	for i := range 1601 {
		oversized[strconv.Itoa(i)] = nil
	}
	record := value.(map[string]any)
	record["after"] = goavro.Union("map", oversized)
	bad, err := native.BinaryFromNative(data[:5:5], record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Decode(bad); err == nil {
		t.Fatal("accepted a row exceeding PostgreSQL column limit")
	}
}

// SL-F6/F16. A concurrent first registration can assign two IDs to identical schemas.
func TestConcurrentRegistrationAliases(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/subjects/sluice-envelope-value/versions":
			w.Write([]byte(`{"id":2}`))
		case "/schemas/ids/1":
			json.NewEncoder(w).Encode(map[string]string{"schema": schema})
		case "/schemas/ids/5":
			w.WriteHeader(404)
			w.Write([]byte(`{"error_code":40403}`))
		case "/schemas/ids/6":
			json.NewEncoder(w).Encode(map[string]string{"schema": strings.Replace(schema, `"name":"Column"`, `"name":"sluice.Column"`, 1)})
		case "/schemas/ids/7":
			json.NewEncoder(w).Encode(map[string]string{"schema": strings.Replace(schema, "timestamp-micros", "timestamp-millis", 1)})
		case "/schemas/ids/3":
			json.NewEncoder(w).Encode(map[string]string{"schema": "{}"})
		default:
			w.WriteHeader(503)
		}
	}))
	defer server.Close()
	c, err := New(t.Context(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, raw, err := c.Encode(fixture())
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(raw[1:5], 1)
	if _, err = c.Decode(raw); err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(raw[1:5], 3)
	if _, err = c.Decode(raw); err == nil {
		t.Fatal("accepted mismatched schema")
	}
	binary.BigEndian.PutUint32(raw[1:5], 5)
	if _, err = c.Decode(raw); err == nil || errors.Is(err, event.ErrRegistryUnavailable) {
		t.Fatal("confirmed unknown ID must be quarantined", err)
	}
	binary.BigEndian.PutUint32(raw[1:5], 6)
	if _, err = c.Decode(raw); err != nil {
		t.Fatal("qualified alias", err)
	}
	binary.BigEndian.PutUint32(raw[1:5], 7)
	if _, err = c.Decode(raw); err == nil {
		t.Fatal("accepted mismatched logical type")
	}
	binary.BigEndian.PutUint32(raw[1:5], 4)
	if _, err = c.Decode(raw); !errors.Is(err, event.ErrRegistryUnavailable) {
		t.Fatal(err)
	}
}
