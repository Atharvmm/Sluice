package lake

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

const keyColumn = "_sluice_key"
const watermark = "sluice.watermark"

func currentID(topic string) table.Identifier {
	return table.Identifier{"sluice", strings.ReplaceAll(topic, ".", "_") + "_current"}
}

// Current loads a previously materialized table without creating or evolving it.
func (l *Lake) Current(ctx context.Context, topic string) (*table.Table, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	schema, name, ok := strings.Cut(topic, ".")
	if !ok || schema == "" || name == "" || strings.ContainsAny(schema+name, "./\\") {
		return nil, fmt.Errorf("invalid source topic %q", topic)
	}
	tbl, err := l.cat.LoadTable(ctx, currentID(topic))
	if err != nil {
		return nil, fmt.Errorf("load current %s: %w", topic, err)
	}
	if tbl.Properties()["sluice.topic"] != topic {
		return nil, fmt.Errorf("current table does not belong to %s", topic)
	}
	return tbl, nil
}

func (l *Lake) ensureCurrent(ctx context.Context, topic string, log, cur *table.Table) (*table.Table, error) {
	fields := []iceberg.NestedField{{ID: 1, Name: keyColumn, Type: iceberg.PrimitiveTypes.String, Required: true}}
	for _, col := range log.Schema().Fields()[envelopeFields:] {
		if strings.EqualFold(col.Name, keyColumn) {
			return nil, fmt.Errorf("reserved column %s", col.Name)
		}
		// One key field replaces the ten changelog metadata fields. Source IDs
		// remain stable across additive changes and non-key renames.
		col.ID -= envelopeFields - 1
		fields = append(fields, col)
	}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "key_bucket", Transform: iceberg.BucketTransform{NumBuckets: 16}})
	if cur == nil {
		// A concurrent creator may already have merged a newer schema. Do not
		// load its head and apply our older view. Retry Merge from scratch.
		return l.cat.CreateTable(ctx, currentID(topic), iceberg.NewSchema(0, fields...), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"sluice.topic": topic}))
	}
	if !spec.Equals(cur.Spec()) {
		return nil, fmt.Errorf("invalid bucket spec for %s", topic)
	}
	actual := cur.Schema().Fields()
	if len(actual) > len(fields) {
		return nil, fmt.Errorf("refusing to drop current fields for %s", topic)
	}
	txn := cur.NewTransaction()
	if err := txn.AssertRefSnapshotID(table.MainBranch); err != nil {
		return nil, err
	}
	update := txn.UpdateSchema(true, false)
	changed := false
	for i, want := range fields {
		if i >= len(actual) {
			update.AddColumn([]string{want.Name}, want.Type, "", false, nil)
			changed = true
			continue
		}
		got := actual[i]
		if got.ID != want.ID || got.Required != want.Required || !got.Type.Equals(want.Type) || i == 0 && got.Name != keyColumn {
			return nil, fmt.Errorf("incompatible current field %s", got.Name)
		}
		if got.Name != want.Name {
			update.RenameColumn([]string{got.Name}, want.Name)
			changed = true
		}
	}
	if !changed {
		return cur, nil
	}
	if err := update.Commit(); err != nil {
		return nil, fmt.Errorf("stage current schema: %w", err)
	}
	// Fence writers that loaded the previous schema even if no row changed.
	// The empty snapshot leaves the consumed changelog position unchanged.
	props := iceberg.Properties{watermark: "0", "sluice.initializing": "true"}
	if snap := cur.CurrentSnapshot(); snap != nil && snap.Summary.Properties[watermark] != "0" {
		props = iceberg.Properties{watermark: snap.Summary.Properties[watermark]}
	}
	reader, err := currentReader(cur, nil)
	if err != nil {
		return nil, err
	}
	defer reader.Release()
	if err := txn.Append(ctx, reader, props); err != nil {
		return nil, fmt.Errorf("fence current schema: %w", err)
	}
	return txn.Commit(ctx)
}
