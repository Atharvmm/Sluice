//go:build integration

package integration

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	"sluice/internal/spike"
)

// SL-F5, SL-F14: DuckDB must resolve the committed Iceberg metadata independently.
func TestIcebergSpikeRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	path, err := spike.Run(ctx, "http://127.0.0.1:8181", "http://127.0.0.1:9000", "s3://warehouse/")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(path, "s3://warehouse/") || !strings.HasSuffix(path, ".metadata.json") {
		t.Fatalf("unexpected metadata path %q", path)
	}
	cmd := exec.CommandContext(ctx, "duckdb", "-csv", "-noheader", ":memory:")
	cmd.Stdin = strings.NewReader(`
 LOAD httpfs;
 LOAD iceberg;
 CREATE SECRET (TYPE s3, KEY_ID getenv('AWS_ACCESS_KEY_ID'),
 SECRET getenv('AWS_SECRET_ACCESS_KEY'), REGION 'us-east-1',
 ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);
 SELECT id FROM iceberg_scan('` + strings.ReplaceAll(path, "'", "''") + `');
 `)
	out, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Log(string(exit.Stderr))
		}
		t.Fatal(err)
	}
	if strings.TrimSpace(string(out)) != "true\n42" {
		t.Fatalf("expected only id 42, got %q", out)
	}
}
