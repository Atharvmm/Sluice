package event

import (
	"reflect"
	"testing"
	"time"
)

// SL-F3: preserve text precision, NULL, unchanged and composite keys.
func TestJSON(t *testing.T) {
	e := Event{Op: "u", Table: "public.orders", LSN: "1/2", TxID: 7, TS: time.Unix(42, 0).UTC(), SchemaVersion: 1, Key: map[string]any{"b": "2", "a": "1"}, After: map[string]any{"id": "9007199254740993", "note": nil}, Unchanged: []string{"body"}}
	var c Codec = JSON{}
	k, v, err := c.Encode(e)
	if err != nil || string(k) != `{"a":"1","b":"2"}` {
		t.Fatalf("%s %v", k, err)
	}
	got, err := c.Decode(v)
	if err != nil || !reflect.DeepEqual(got, e) {
		t.Fatalf("%+v %v", got, err)
	}
}
