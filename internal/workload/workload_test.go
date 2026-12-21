package workload

import "testing"

func TestPlanExactCountAndDeterministic(t *testing.T) {
	a, err := Plan(17, 5)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Plan(17, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 17 {
		t.Fatalf("got %d rows, want 17", len(a))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("row %d is not deterministic", i)
		}
	}
}
