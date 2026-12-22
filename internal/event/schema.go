package event

import (
	"encoding/json"
	"hash/crc32"
)

// Column carries pgoutput Relation metadata. Key membership is part of the contract.
type Column struct {
	NullableAddition bool   `json:"nullable_addition,omitempty"`
	Name             string `json:"name"`
	OID              uint32 `json:"oid"`
	Modifier         int32  `json:"modifier"`
	Key              bool   `json:"key"`
}

// Version is an opaque, reproducible positive int32 identifier. Always compare
// full descriptors too. The number alone never authorizes a schema change.
func Version(columns []Column) int {
	if len(columns) == 0 {
		return 1
	}
	b, _ := json.Marshal(columns)
	return int(crc32.ChecksumIEEE(b)%2147483646) + 2
}
