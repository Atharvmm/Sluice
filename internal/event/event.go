// Package event defines the versioned SL-F3 Kafka wire contract.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const MaskHeader = "sluice.mask"

type Event struct {
	// Carried in Kafka headers to keep legacy Avro schema IDs readable.
	MaskPolicy    string         `json:"-"`
	Columns       []Column       `json:"columns,omitempty"`
	Op            string         `json:"op"`
	Table         string         `json:"table"`
	LSN           string         `json:"lsn"`
	Seq           uint64         `json:"seq"`
	TxID          uint32         `json:"tx_id"`
	TS            time.Time      `json:"ts"`
	SchemaVersion int            `json:"schema_version"`
	Key           map[string]any `json:"key"`
	Before        map[string]any `json:"before"`
	After         map[string]any `json:"after"`
	Unchanged     []string       `json:"unchanged,omitempty"`
}

var ErrRegistryUnavailable = errors.New("cannot resolve schema ID")

type Codec interface {
	Encode(Event) (key, value []byte, err error)
	Decode([]byte) (Event, error)
}

type JSON struct{}

func (JSON) Encode(e Event) ([]byte, []byte, error) {
	if e.Op != "t" && len(e.Key) == 0 {
		return nil, nil, fmt.Errorf("missing key for %s", e.Table)
	}
	key, err := json.Marshal(e.Key)
	if err != nil {
		return nil, nil, fmt.Errorf("encode key: %w", err)
	}
	value, err := json.Marshal(e)
	if err != nil {
		return nil, nil, fmt.Errorf("encode value: %w", err)
	}
	return key, value, nil
}
func (JSON) Decode(data []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return Event{}, fmt.Errorf("decode envelope: %w", err)
	}
	return e, nil
}
