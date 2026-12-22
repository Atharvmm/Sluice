// Package avro provides the SL-F3 registry-backed value codec. Primary keys
// remain canonical JSON so switching codecs does not change Kafka key bytes.
package avro

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/linkedin/goavro/v2"
	"sluice/internal/event"
)

//go:embed envelope.avsc
var schema string

type codec struct {
	id   uint32
	wire *goavro.Codec
}

// New registers one generic envelope. Source relation changes are represented
// by columns and schema_version, so encoding and decoding require no network.
func New(ctx context.Context, registryURL string) (event.Codec, error) {
	wire, err := goavro.NewCodec(schema)
	if err != nil {
		return nil, fmt.Errorf("compile Avro schema: %w", err)
	}
	body, err := json.Marshal(map[string]string{"schema": schema, "schemaType": "AVRO"})
	if err != nil {
		return nil, fmt.Errorf("encode registration: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	endpoint := strings.TrimRight(registryURL, "/") + "/subjects/sluice-envelope-value/versions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create registration request: %w", err)
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("register Avro envelope: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return nil, fmt.Errorf("register Avro envelope: HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if err != nil {
		return nil, fmt.Errorf("read registration: %w", err)
	}
	var result struct {
		ID int32 `json:"id"`
	}
	if err := json.Unmarshal(data, &result); err != nil || result.ID <= 0 || len(data) == 64<<10 {
		return nil, fmt.Errorf("registry returned invalid schema ID")
	}
	return &codec{id: uint32(result.ID), wire: wire}, nil
}
