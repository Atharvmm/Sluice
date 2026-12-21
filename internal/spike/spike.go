// Package spike exercises the SL-F5 Iceberg commit boundary against a REST catalog.
package spike

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud/s3" // Register S3 FileIO for MinIO.
	"github.com/apache/iceberg-go/table"
)

const (
	offsetKey  = "sluice.offsets"
	nextOffset = "orders:0:1"
)

// Run creates an isolated table and returns its committed metadata URI for
// independent verification in DuckDB. The local stack owns the table's lifetime.
func Run(ctx context.Context, catalogURL, endpoint, warehouse string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	cat, err := rest.NewCatalog(ctx, "sluice", catalogURL,
		rest.WithWarehouseLocation(warehouse),
		rest.WithAdditionalProps(iceberg.Properties{iceio.S3EndpointURL: endpoint}))
	if err != nil {
		return "", fmt.Errorf("connect to Iceberg REST catalog: %w", err)
	}
	defer cat.Close()

	return writeAndReload(ctx, cat, "orders_"+strings.ToLower(rand.Text()))
}

func writeAndReload(ctx context.Context, cat *rest.Catalog, name string) (string, error) {
	id := table.Identifier{"sluice_spike", name}
	if err := cat.CreateNamespace(ctx, id[:1], iceberg.Properties{}); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
		return "", fmt.Errorf("create spike namespace: %w", err)
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Required: true, Type: iceberg.PrimitiveTypes.Int64,
	})
	tbl, err := cat.CreateTable(ctx, id, schema)
	if err != nil {
		return "", fmt.Errorf("create %s: %w", name, err)
	}
	if err := appendRow(ctx, tbl); err != nil {
		return "", fmt.Errorf("append to %s: %w", name, err)
	}

	// Reload through REST so validation cannot pass from local transaction state.
	reloaded, err := cat.LoadTable(ctx, id)
	if err != nil {
		return "", fmt.Errorf("reload %s: %w", name, err)
	}
	if err := validateSnapshot(reloaded.CurrentSnapshot()); err != nil {
		return "", err
	}
	location := reloaded.MetadataLocation()
	if !strings.HasPrefix(location, "s3://") {
		return "", fmt.Errorf("expected S3 metadata location, got %q", location)
	}
	return location, nil
}

func appendRow(ctx context.Context, tbl *table.Table) error {
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		return fmt.Errorf("convert Iceberg schema to Arrow with field IDs: %w", err)
	}
	builder := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer builder.Release()
	ids, ok := builder.Field(0).(*array.Int64Builder)
	if !ok {
		return fmt.Errorf("expected int64 id, got %s", schema.Field(0).Type)
	}
	ids.Append(42)
	row := builder.NewRecordBatch()
	defer row.Release()
	reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{row})
	if err != nil {
		return fmt.Errorf("create Arrow reader: %w", err)
	}
	defer reader.Release()
	if _, err := tbl.Append(ctx, reader, iceberg.Properties{offsetKey: nextOffset}); err != nil {
		return fmt.Errorf("commit Parquet data with offsets: %w", err)
	}
	return nil
}

func validateSnapshot(snapshot *table.Snapshot) error {
	if snapshot == nil || snapshot.Summary == nil {
		return errors.New("missing committed snapshot or summary")
	}
	if got := snapshot.Summary.Properties[offsetKey]; got != nextOffset {
		return fmt.Errorf("committed %s = %q, want %q", offsetKey, got, nextOffset)
	}
	return nil
}
