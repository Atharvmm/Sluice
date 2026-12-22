// Package contract loads strict per-table data contracts (SL-F9).
package contract

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v3"
	"sluice/internal/evolution"
)

type Mask struct {
	Column string `yaml:"column"`
	Action string `yaml:"action"`
}
type Evolution struct {
	Allow       []string          `yaml:"allow"`
	OnViolation string            `yaml:"on_violation"`
	RenameMap   map[string]string `yaml:"rename_map"`
}
type Contract struct {
	Table               string    `yaml:"table"`
	Owner               string    `yaml:"owner"`
	PrimaryKey          []string  `yaml:"primary_key"`
	FreshnessSLOSeconds int       `yaml:"freshness_slo_seconds"`
	Evolution           Evolution `yaml:"evolution"`
	PII                 []Mask    `yaml:"pii"`
}

func Load(dir string) (map[string]Contract, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read contracts: %w", err)
	}
	files := []string{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ext := filepath.Ext(e.Name())
		if ext == ".yaml" || ext == ".yml" {
			files = append(files, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(files)
	out := map[string]Contract{}
	for _, path := range files {
		c, err := loadFile(path)
		if err != nil {
			return nil, err
		}
		if _, ok := out[c.Table]; ok {
			return nil, fmt.Errorf("duplicate contract for %s", c.Table)
		}
		out[c.Table] = c
	}
	if len(out) == 0 {
		return nil, errors.New("no YAML table contracts found")
	}
	return out, nil
}
func loadFile(path string) (Contract, error) {
	f, err := os.Open(path)
	if err != nil {
		return Contract{}, err
	}
	defer f.Close()
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	var c Contract
	if err := d.Decode(&c); err != nil {
		return c, fmt.Errorf("decode %s: %w", path, err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return Contract{}, fmt.Errorf("%s must contain exactly one YAML document", path)
	}
	if err := c.validate(); err != nil {
		return Contract{}, fmt.Errorf("validate %s: %w", path, err)
	}
	return c, nil
}
func (c Contract) validate() error {
	if !validQualified(c.Table) || strings.TrimSpace(c.Owner) == "" || c.FreshnessSLOSeconds <= 0 {
		return errors.New("table, owner and positive freshness_slo_seconds are required")
	}
	if len(c.PrimaryKey) == 0 {
		return errors.New("primary_key must be non-empty")
	}
	seen := map[string]bool{}
	for _, k := range c.PrimaryKey {
		if !validIdent(k) || seen[k] {
			return fmt.Errorf("invalid or duplicate primary key column %q", k)
		}
		seen[k] = true
	}
	if c.Evolution.OnViolation != "dead_letter_and_pause_table" {
		return fmt.Errorf("unsupported on_violation %q", c.Evolution.OnViolation)
	}
	if _, err := c.PolicyChecked(); err != nil {
		return err
	}
	seenPII := map[string]bool{}
	for _, m := range c.PII {
		if !validIdent(m.Column) || (m.Action != "hash" && m.Action != "drop") {
			return fmt.Errorf("invalid PII mask for %q", m.Column)
		}
		if seenPII[m.Column] {
			return fmt.Errorf("duplicate PII mask for %s", m.Column)
		}
		seenPII[m.Column] = true
		for _, key := range c.PrimaryKey {
			if key == m.Column {
				return fmt.Errorf("cannot mask primary key %s", m.Column)
			}
		}
	}
	seenDest := map[string]string{}
	for from, to := range c.Evolution.RenameMap {
		if !validIdent(from) || !validIdent(to) || from == to {
			return fmt.Errorf("invalid rename map %q -> %q", from, to)
		}
		if prior, ok := seenDest[to]; ok {
			return fmt.Errorf("ambiguous rename destination %s from %s and %s", to, prior, from)
		}
		seenDest[to] = from
	}
	return nil
}
func (c Contract) Policy() evolution.Policy { p, _ := c.PolicyChecked(); return p }
func (c Contract) PolicyChecked() (evolution.Policy, error) {
	p := evolution.Policy{Rename: map[string]string{}}
	seen := map[string]bool{}
	for k, v := range c.Evolution.RenameMap {
		p.Rename[k] = v
	}
	for _, a := range c.Evolution.Allow {
		if seen[a] {
			return evolution.Policy{}, fmt.Errorf("duplicate evolution allow policy %q", a)
		}
		seen[a] = true
		switch a {
		case "add_nullable_column":
			p.AddNullable = true
		case "widen_numeric":
			p.WidenNumeric = true
		default:
			return evolution.Policy{}, fmt.Errorf("unsupported evolution allow policy %q", a)
		}
	}
	return p, nil
}

func (c Contract) Validate(ctx context.Context, db *pgx.Conn) ([]string, error) {
	if db == nil {
		return nil, errors.New("nil PostgreSQL connection")
	}
	parts := strings.Split(c.Table, ".")
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid table %q", c.Table)
	}
	rows, err := db.Query(ctx, `SELECT a.attname,COALESCE(k.ord,0) FROM pg_attribute a JOIN pg_class r ON r.oid=a.attrelid JOIN pg_namespace n ON n.oid=r.relnamespace LEFT JOIN pg_index i ON i.indrelid=r.oid AND i.indisprimary LEFT JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY k(attnum,ord) ON k.attnum=a.attnum AND k.ord<=i.indnkeyatts WHERE n.nspname=$1 AND r.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, parts[0], parts[1])
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := []string{}
	actualPK := make([]string, len(c.PrimaryKey))
	exists := map[string]bool{}
	for rows.Next() {
		var name string
		var pk int
		if err := rows.Scan(&name, &pk); err != nil {
			return nil, err
		}
		cols = append(cols, name)
		exists[name] = true
		if pk > 0 {
			if pk > len(actualPK) {
				return nil, fmt.Errorf("contract omits primary key column %s", name)
			}
			actualPK[pk-1] = name
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("source table %s not found", c.Table)
	}
	if strings.Join(actualPK, "\x00") != strings.Join(c.PrimaryKey, "\x00") {
		return nil, fmt.Errorf("contract primary key %v does not match PostgreSQL %v", c.PrimaryKey, actualPK)
	}
	for _, m := range c.PII {
		if !exists[m.Column] {
			return nil, fmt.Errorf("PII column %s does not exist", m.Column)
		}
	}
	return cols, nil
}
func validIdent(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}
func validQualified(s string) bool {
	p := strings.Split(s, ".")
	return len(p) == 2 && validIdent(p[0]) && validIdent(p[1])
}
