// Package evolution evaluates PostgreSQL relation changes before lake writes.
package evolution

import (
	"fmt"
	"sluice/internal/event"
)

type Policy struct {
	AddNullable, WidenNumeric bool
	Rename                    map[string]string
}
type Delta struct {
	Add    []string
	Rename map[string]string
}

func Default() Policy { return Policy{AddNullable: true, WidenNumeric: true} }

// Allowed source types use PostgreSQL's UTF-8 text representation in the
// changelog. Numeric stays lossless even when its source precision increases.
func Supported(oid uint32) bool {
	switch oid {
	case 16, 20, 21, 23, 25, 114, 700, 701, 1042, 1043, 1082, 1114, 1184, 1700, 2950, 3802:
		return true
	}
	return false
}
func wider(a, b event.Column) bool {
	switch a.OID {
	case 21:
		return b.OID == 23 || b.OID == 20
	case 23:
		return b.OID == 20
	case 700:
		return b.OID == 701
	case 1700:
		if b.OID != 1700 || a.Modifier < 4 {
			return false
		}
		return b.Modifier == -1 || b.Modifier > a.Modifier && (a.Modifier-4)&65535 == (b.Modifier-4)&65535
	}
	return false
}

func (p Policy) Diff(old, next []event.Column) (Delta, error) {
	d := Delta{Rename: map[string]string{}}
	byName := make(map[string]event.Column)
	for _, c := range next {
		if _, ok := byName[c.Name]; ok || c.Name == "" || !Supported(c.OID) {
			return d, fmt.Errorf("invalid or unsupported column %q oid=%d", c.Name, c.OID)
		}
		byName[c.Name] = c
	}
	for _, a := range old {
		name := a.Name
		if _, exists := byName[name]; !exists && p.Rename[name] != "" && !a.Key {
			name = p.Rename[name]
			d.Rename[a.Name] = name
		}
		b, ok := byName[name]
		if !ok {
			return d, fmt.Errorf("drop or unmapped rename of %s", a.Name)
		}
		if a.Key != b.Key {
			return d, fmt.Errorf("key change on %s", name)
		}
		if (a.OID != b.OID || a.Modifier != b.Modifier) && (a.Key || !p.WidenNumeric || !wider(a, b)) {
			return d, fmt.Errorf("incompatible change on %s from oid %d to %d", name, a.OID, b.OID)
		}
		delete(byName, name)
	}
	for _, b := range next {
		if _, add := byName[b.Name]; add {
			if b.Key || !p.AddNullable || !b.NullableAddition {
				return d, fmt.Errorf("addition denied for %s", b.Name)
			}
			d.Add = append(d.Add, b.Name)
		}
	}
	return d, nil
}
