package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
	"sluice/internal/evolution"
)

var ErrPolicy = errors.New("schema policy violation")

const relationProperty = "sluice.relation"

func matches(t *table.Table, e event.Event) bool {
	if len(e.Columns) == 0 {
		return e.SchemaVersion == 1 && t.Properties()[relationProperty] == ""
	}
	raw, _ := json.Marshal(e.Columns)
	return e.SchemaVersion == event.Version(e.Columns) && t.Properties()[relationProperty] == string(raw)
}

// Evolve pins schema changes to the ownership snapshot. The schema transaction
// also publishes a fresh empty head retaining every Sluice progress field. This
// prevents a stale writer from reusing the old schema after a concurrent change.
func (l *Lake) Evolve(ctx context.Context, t *table.Table, e event.Event, p evolution.Policy) (*table.Table, error) {
	if matches(t, e) {
		return t, nil
	}
	if len(e.Columns) == 0 || event.Version(e.Columns) != e.SchemaVersion {
		return nil, errors.New("missing or inconsistent relation metadata")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var old []event.Column
	if desc := t.Properties()[relationProperty]; desc != "" {
		if err := json.Unmarshal([]byte(desc), &old); err != nil {
			return nil, err
		}
	} else {
		// Prior to the first event, the configured columns define the base schema.
		for _, f := range t.Schema().Fields()[envelopeFields:] {
			found := false
			for _, c := range e.Columns {
				if c.Name == f.Name {
					old = append(old, c)
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("%w: configured column %s missing in initial relation", ErrPolicy, f.Name)
			}
		}
	}
	names := make([]string, len(e.Columns))
	for i, c := range e.Columns {
		names[i] = c.Name
	}
	if _, err := schemaFor(names); err != nil {
		return nil, err
	}
	delta, err := p.Diff(old, e.Columns)
	if err != nil {
		return nil, fmt.Errorf("%w for %s: %w", ErrPolicy, e.Table, err)
	}
	// A historical TOAST marker stores the column name. Reusing that
	// name for a different field ID would make old files ambiguous.
	for _, version := range t.Schemas() {
		for _, f := range version.Fields() {
			for _, name := range delta.Add {
				if name == f.Name {
					return nil, fmt.Errorf("%w: historical field name %s cannot be reused", ErrPolicy, name)
				}
			}
			for from, name := range delta.Rename {
				if name == f.Name {
					prior, ok := t.Schema().FindFieldByName(from)
					if !ok || prior.ID != f.ID {
						return nil, fmt.Errorf("%w: ambiguous rename to %s", ErrPolicy, name)
					}
				}
			}
		}
	}
	txn := t.NewTransaction()
	if err := txn.AssertRefSnapshotID(table.MainBranch); err != nil {
		return nil, err
	}
	if len(delta.Add)+len(delta.Rename) > 0 {
		update := txn.UpdateSchema(true, false)
		for _, c := range old {
			if name := delta.Rename[c.Name]; name != "" {
				update.RenameColumn([]string{c.Name}, name)
			}
		}
		for _, name := range delta.Add {
			update.AddColumn([]string{name}, iceberg.PrimitiveTypes.String, "", false, nil)
		}
		if err := update.Commit(); err != nil {
			return nil, fmt.Errorf("evolve Iceberg fields: %w", err)
		}
	}
	raw, err := json.Marshal(e.Columns)
	if err != nil {
		return nil, err
	}
	if err := txn.SetProperties(iceberg.Properties{relationProperty: string(raw)}); err != nil {
		return nil, err
	}
	props := iceberg.Properties{}
	if snap := t.CurrentSnapshot(); snap != nil && snap.Summary != nil {
		for k, v := range snap.Summary.Properties {
			if strings.HasPrefix(k, "sluice.") {
				props[k] = v
			}
		}
	}
	reader, err := buildReader(t, nil)
	if err != nil {
		return nil, err
	}
	defer reader.Release()
	if err := txn.Append(ctx, reader, props); err != nil {
		return nil, err
	}
	return txn.Commit(ctx)
}
