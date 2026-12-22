// Package observe exposes bounded-cardinality CDC pipeline metrics.
package observe

import (
	"context"
	"net/http"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	otelmetric "go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type Metrics struct {
	provider             *sdkmetric.MeterProvider
	handler              http.Handler
	lagRecords, lagBytes otelmetric.Int64Gauge
	published, committed otelmetric.Int64Counter
	latency, freshness   otelmetric.Float64Histogram
}

func New() (*Metrics, error) {
	registry := prom.NewRegistry()
	exporter, err := prometheus.New(prometheus.WithRegisterer(registry))
	if err != nil {
		return nil, err
	}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
	m := provider.Meter("sluice")
	newGauge := func(name, desc string) (otelmetric.Int64Gauge, error) {
		return m.Int64Gauge(name, otelmetric.WithDescription(desc))
	}
	lagRecords, err := newGauge("sluice_source_lag_records", "Estimated outstanding source records by source table")
	if err != nil {
		return nil, err
	}
	lagBytes, err := newGauge("sluice_source_lag_wal_bytes", "Estimated retained WAL bytes by source table")
	if err != nil {
		return nil, err
	}
	published, err := m.Int64Counter("sluice_events_published_total")
	if err != nil {
		return nil, err
	}
	committed, err := m.Int64Counter("sluice_events_committed_total")
	if err != nil {
		return nil, err
	}
	latency, err := m.Float64Histogram("sluice_commit_latency_seconds", otelmetric.WithUnit("s"), otelmetric.WithExplicitBucketBoundaries(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300))
	if err != nil {
		return nil, err
	}
	freshness, err := m.Float64Histogram("sluice_freshness_seconds", otelmetric.WithUnit("s"), otelmetric.WithExplicitBucketBoundaries(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300))
	if err != nil {
		return nil, err
	}
	return &Metrics{provider: provider, handler: promhttp.HandlerFor(registry, promhttp.HandlerOpts{}), lagRecords: lagRecords, lagBytes: lagBytes, published: published, committed: committed, latency: latency, freshness: freshness}, nil
}
func (m *Metrics) Handler() http.Handler { return m.handler }
func (m *Metrics) Lag(ctx context.Context, topic string, records, walBytes int64) {
	a := otelmetric.WithAttributes(attribute.String("table", topic))
	m.lagRecords.Record(ctx, records, a)
	m.lagBytes.Record(ctx, walBytes, a)
}
func (m *Metrics) Published(ctx context.Context, topic string, n int) {
	m.published.Add(ctx, int64(n), otelmetric.WithAttributes(attribute.String("table", topic)))
}
func (m *Metrics) Committed(ctx context.Context, topic string, n int, latestCommit time.Time, latency time.Duration) {
	a := otelmetric.WithAttributes(attribute.String("table", topic))
	m.committed.Add(ctx, int64(n), a)
	m.latency.Record(ctx, latency.Seconds(), a)
	age := time.Since(latestCommit).Seconds()
	if age < 0 {
		age = 0
	}
	m.freshness.Record(ctx, age, a)
}
func (m *Metrics) Close(ctx context.Context) error { return m.provider.Shutdown(ctx) }
