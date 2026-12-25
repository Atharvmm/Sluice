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
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/linkedin/goavro/v2"
	"sluice/internal/event"
)

//go:embed envelope.avsc
var schema string

type codec struct {
	registry string
	aliases  sync.Map
	id       uint32
	wire     *goavro.Codec
}

// New registers one generic envelope. Source relation changes are represented
// by columns and schema_version, so known IDs decode without network access.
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
	return &codec{registry: strings.TrimRight(registryURL, "/"), id: uint32(result.ID), wire: wire}, nil
}

// Concurrent initial registrations on a fresh registry can assign different
// IDs to identical envelopes. Compare the entire schema, including logical
// types. Never skip a row because a registry request failed.
func (c *codec) checkID(id uint32) error {
	if id == c.id {
		return nil
	}
	if _, ok := c.aliases.Load(id); ok {
		return nil
	}
	if id == 0 || id > 2147483647 {
		return fmt.Errorf("invalid schema ID")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var resp *http.Response
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/schemas/ids/%d", c.registry, id), nil)
		if err != nil {
			return event.ErrRegistryUnavailable
		}
		resp, err = http.DefaultClient.Do(req)
		if err != nil {
			return fmt.Errorf("%w for %d", event.ErrRegistryUnavailable, id)
		}
		if resp.StatusCode == http.StatusOK {
			break
		}
		var detail struct {
			Code int `json:"error_code"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&detail)
		resp.Body.Close()
		// A proxy 404 is not evidence that the registry lacks this ID.
		if resp.StatusCode != http.StatusNotFound || detail.Code != 40403 {
			return fmt.Errorf("%w for %d (HTTP %d)", event.ErrRegistryUnavailable, id, resp.StatusCode)
		}
		if attempt == 2 {
			return fmt.Errorf("unknown Avro schema ID %d", id)
		}
		select {
		case <-ctx.Done():
			return event.ErrRegistryUnavailable
		case <-time.After(100 * time.Millisecond << attempt):
		}
	}
	defer resp.Body.Close()
	var payload struct{ Schema string }
	var got, want any
	if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&payload) != nil || json.Unmarshal([]byte(payload.Schema), &got) != nil || json.Unmarshal([]byte(schema), &want) != nil {
		return event.ErrRegistryUnavailable
	}
	qualifyRecords(got, "")
	qualifyRecords(want, "")
	if !reflect.DeepEqual(got, want) {
		return fmt.Errorf("unexpected schema ID %d", id)
	}
	c.aliases.Store(id, true)
	return nil
}

// Registries may expand a nested Avro name to its fully qualified form.
// Normalize only record names. Keep field order, defaults and logical types.
func qualifyRecords(value any, namespace string) {
	switch v := value.(type) {
	case []any:
		for _, item := range v {
			qualifyRecords(item, namespace)
		}
	case map[string]any:
		if v["type"] == "record" {
			name, ok := v["name"].(string)
			if !ok {
				return
			}
			if ns, ok := v["namespace"].(string); ok {
				namespace = ns
			}
			if i := strings.LastIndexByte(name, '.'); i >= 0 {
				namespace = name[:i]
			} else if namespace != "" {
				v["name"] = namespace + "." + name
			}
			delete(v, "namespace")
		}
		for _, key := range []string{"fields", "type", "items", "values"} {
			qualifyRecords(v[key], namespace)
		}
	}
}
