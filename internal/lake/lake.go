// Package lake stages Parquet changelog rows and fences Iceberg commits (SL-F5).
package lake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud/s3" // Register the MinIO FileIO.
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
)

type Lake struct{ cat catalog.Catalog }

func New(ctx context.Context, catalogURL, endpoint, warehouse string) (*Lake, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cat, err := rest.NewCatalog(ctx, "sluice", catalogURL, rest.WithWarehouseLocation(warehouse),
		rest.WithAdditionalProps(iceberg.Properties{iceio.S3EndpointURL: endpoint}))
	if err != nil {
		return nil, fmt.Errorf("connect Iceberg catalog: %w", err)
	}
	return &Lake{cat: cat}, nil
}

func (l *Lake) Close() { _ = l.cat.Close() }

const envelopeFields = 10

func schemaFor(columns []string) (*iceberg.Schema, error) {
	p := iceberg.PrimitiveTypes
	fields := []iceberg.NestedField{
		{ID: 1, Name: "op", Type: p.String, Required: true},
		{ID: 2, Name: "lsn", Type: p.String, Required: true},
		{ID: 3, Name: "seq", Type: p.Int64, Required: true},
		{ID: 4, Name: "tx_id", Type: p.Int64, Required: true},
		{ID: 5, Name: "commit_ts", Type: p.TimestampTz, Required: true},
		{ID: 6, Name: "schema_version", Type: p.Int32, Required: true},
		{ID: 7, Name: "key_json", Type: p.String, Required: true},
		{ID: 8, Name: "before_json", Type: p.String, Required: true},
		{ID: 9, Name: "after_json", Type: p.String, Required: true},
		{ID: 10, Name: "unchanged_json", Type: p.String, Required: true},
	}
	seen := map[string]bool{}
	for _, f := range fields {
		seen[f.Name] = true
	}
	for _, name := range columns {
		key := strings.ToLower(name)
		if name == "" || seen[key] {
			return nil, fmt.Errorf("invalid or colliding changelog column %q", name)
		}
		seen[key] = true
		fields = append(fields, iceberg.NestedField{ID: len(fields) + 1, Name: name, Type: p.String})
	}
	return iceberg.NewSchema(0, fields...), nil
}

// Load creates a missing changelog only when supplied with a source schema.
func (l *Lake) Load(ctx context.Context, topic string, columns []string) (*table.Table, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	schema, name, ok := strings.Cut(topic, ".")
	if !ok || schema == "" || name == "" || strings.ContainsAny(schema+name, "./\\") {
		return nil, fmt.Errorf("invalid source topic %q", topic)
	}
	id := table.Identifier{"sluice", schema + "_" + name + "_changelog"}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{5}, FieldID: 1000, Name: "commit_day", Transform: iceberg.DayTransform{}})
	expected, err := schemaFor(columns)
	if err != nil {
		return nil, err
	}
	tbl, err := l.cat.LoadTable(ctx, id)
	if errors.Is(err, catalog.ErrNoSuchTable) || errors.Is(err, catalog.ErrNoSuchNamespace) {
		if len(columns) == 0 {
			return nil, fmt.Errorf("load %s: %w", topic, catalog.ErrNoSuchTable)
		}
		if err := l.cat.CreateNamespace(ctx, id[:1], iceberg.Properties{}); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
			return nil, fmt.Errorf("create sluice namespace: %w", err)
		}
		tbl, err = l.cat.CreateTable(ctx, id, expected, catalog.WithPartitionSpec(&spec),
			catalog.WithProperties(iceberg.Properties{"sluice.topic": topic}))
		if errors.Is(err, catalog.ErrTableAlreadyExists) {
			tbl, err = l.cat.LoadTable(ctx, id)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("load or create %s: %w", topic, err)
	}
	if err := validateTable(tbl, topic, columns, spec); err != nil {
		return nil, err
	}
	return tbl, nil
}

func validateTable(tbl *table.Table, topic string, columns []string, spec iceberg.PartitionSpec) error {
	// Mapping schema.table to schema_table can collide across schemas.
	if tbl.Properties()["sluice.topic"] != topic {
		return fmt.Errorf("changelog does not belong to %s", topic)
	}
	if len(columns) == 0 || tbl.Properties()[relationProperty] != "" {
		columns = nil
		fields := tbl.Schema().Fields()
		if len(fields) <= envelopeFields {
			return fmt.Errorf("%s has no source columns", topic)
		}
		for _, f := range fields[envelopeFields:] {
			columns = append(columns, f.Name)
		}
	}
	want, err := schemaFor(columns)
	if err != nil {
		return err
	}
	if !tbl.Schema().Equals(want) || !spec.Equals(tbl.Spec()) {
		return fmt.Errorf("incompatible changelog schema or partition spec for %s", topic)
	}
	return nil
}

// Append stages a snapshot even for empty batches so ownership or duplicate-only
// offsets advance with the same atomic precondition as a data-bearing commit.
func (l *Lake) Append(ctx context.Context, t *table.Table, events []event.Event, props iceberg.Properties, beforeCommit func() error) (*table.Table, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	txn := t.NewTransaction()
	// The caller calculated progress against exactly this head. A transparent
	// rebase would publish data and positions derived from stale ownership.
	if err := txn.AssertRefSnapshotID(table.MainBranch); err != nil {
		return nil, fmt.Errorf("pin snapshot: %w", err)
	}
	reader, err := buildReader(t, events)
	if err != nil {
		return nil, fmt.Errorf("build changelog: %w", err)
	}
	defer reader.Release()
	if err := txn.Append(ctx, reader, props); err != nil {
		return nil, fmt.Errorf("stage changelog: %w", err)
	}
	if beforeCommit != nil {
		if err := beforeCommit(); err != nil {
			return nil, fmt.Errorf("before commit: %w", err)
		}
	}
	committed, err := txn.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("commit changelog: %w", err)
	}
	return committed, nil
}
