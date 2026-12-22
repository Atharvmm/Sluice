package contract

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadStrictAndUnique(t *testing.T) {
	d := t.TempDir()
	valid := `table: public.orders
owner: team
primary_key: [id]
freshness_slo_seconds: 30
evolution:
  allow: [add_nullable_column, widen_numeric]
  on_violation: dead_letter_and_pause_table
  rename_map: {old: new}
pii: [{column: email, action: hash}]
`
	if err := os.WriteFile(filepath.Join(d, "orders.yaml"), []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	cs, err := Load(d)
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 1 || cs["public.orders"].Policy().Rename["old"] != "new" {
		t.Fatalf("unexpected contracts %#v", cs)
	}
	bad := valid + "unexpected: true\n"
	if err := os.WriteFile(filepath.Join(d, "orders.yaml"), []byte(bad), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(d); err == nil {
		t.Fatal("accepted unknown field")
	}
}

func TestLoadRejectsDuplicateTable(t *testing.T) {
	d := t.TempDir()
	v := []byte("table: public.orders\nowner: team\nprimary_key: [id]\nfreshness_slo_seconds: 5\nevolution: {allow: [], on_violation: dead_letter_and_pause_table}\n")
	for _, name := range []string{"a.yaml", "b.yml"} {
		if err := os.WriteFile(filepath.Join(d, name), v, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Load(d); err == nil {
		t.Fatal("accepted duplicate table")
	}
}

func TestPolicyRejectsUnsupportedAllow(t *testing.T) {
	c := Contract{Evolution: Evolution{Allow: []string{"auto_drop_everything"}}}
	if _, err := c.PolicyChecked(); err == nil {
		t.Fatal("accepted unsupported evolution policy")
	}
}

func TestValidateRejectsDuplicatePolicyAndPII(t *testing.T) {
	c := Contract{Evolution: Evolution{Allow: []string{"add_nullable_column", "add_nullable_column"}}, PII: []Mask{{Column: "email", Action: "hash"}, {Column: "email", Action: "drop"}}}
	if _, err := c.PolicyChecked(); err == nil {
		t.Fatal("accepted duplicate evolution policy")
	}
	c.Evolution.Allow = nil
	if err := c.validate(); err == nil {
		t.Fatal("accepted duplicate PII actions")
	}
}

func TestValidateRejectsKeyMaskAndAmbiguousRename(t *testing.T) {
	c := Contract{Table: "public.orders", Owner: "team", PrimaryKey: []string{"id"}, FreshnessSLOSeconds: 30, Evolution: Evolution{OnViolation: "dead_letter_and_pause_table", RenameMap: map[string]string{"old_a": "new", "old_b": "new"}}, PII: []Mask{{Column: "id", Action: "hash"}}}
	if err := c.validate(); err == nil {
		t.Fatal("accepted primary-key masking and ambiguous rename destination")
	}
}
