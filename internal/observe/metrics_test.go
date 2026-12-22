package observe

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposePipelineSignals(t *testing.T) {
	m, err := New()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m.Lag(ctx, "public.orders", 7, 99)
	m.Published(ctx, "public.orders", 3)
	m.Committed(ctx, "public.orders", 2, time.Now().Add(-time.Second), 50*time.Millisecond)
	r := httptest.NewRecorder()
	m.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	body := r.Body.String()
	for _, name := range []string{"sluice_source_lag_records", "sluice_source_lag_wal_bytes", "sluice_events_published_total", "sluice_events_committed_total", "sluice_commit_latency_seconds_bucket", "sluice_freshness_seconds_bucket"} {
		if !strings.Contains(body, name) {
			t.Errorf("missing %s", name)
		}
	}
	if err := m.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
