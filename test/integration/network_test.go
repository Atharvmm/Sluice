//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"sluice/internal/lake"
)

// SL-F5/S7.4: opt-in isolated REST fault injection. The REST catalog and
// Toxiproxy are disposable containers; no host service is contacted.
func TestIcebergRESTProxyFaultRecovery(t *testing.T) {
	if os.Getenv("SLUICE_NETWORK") != "1" {
		t.Skip("set SLUICE_NETWORK=1 to run isolated Toxiproxy integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	rest, err := tc.GenericContainer(ctx, tc.GenericContainerRequest{ContainerRequest: tc.ContainerRequest{Image: "tabulario/iceberg-rest:1.6.0", ExposedPorts: []string{"8181/tcp"}, Env: map[string]string{"CATALOG_WAREHOUSE": "s3://warehouse/"}, WaitingFor: wait.ForListeningPort("8181/tcp").WithStartupTimeout(2 * time.Minute)}, Started: true})
	tc.CleanupContainer(t, rest)
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := tc.GenericContainer(ctx, tc.GenericContainerRequest{ContainerRequest: tc.ContainerRequest{Image: "ghcr.io/shopify/toxiproxy:2.12.0", ExposedPorts: []string{"8474/tcp", "8666/tcp"}, WaitingFor: wait.ForListeningPort("8474/tcp")}, Started: true})
	tc.CleanupContainer(t, proxy)
	if err != nil {
		t.Fatal(err)
	}
	restIP, err := rest.ContainerIP(ctx)
	if err != nil {
		t.Fatal(err)
	}
	proxyHost, err := proxy.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	apiPort, err := proxy.MappedPort(ctx, "8474")
	if err != nil {
		t.Fatal(err)
	}
	dataPort, err := proxy.MappedPort(ctx, "8666")
	if err != nil {
		t.Fatal(err)
	}
	admin := "http://" + proxyHost + ":" + apiPort.Port()
	client := &http.Client{Timeout: 5 * time.Second}
	create := map[string]any{"name": "iceberg-rest", "listen": "0.0.0.0:8666", "upstream": fmt.Sprintf("%s:8181", restIP)}
	postJSON(t, client, admin+"/proxies", create)
	through := "http://" + proxyHost + ":" + dataPort.Port() + "/v1/config"
	if code := getCode(client, through); code != http.StatusOK {
		t.Fatalf("initial proxy status %d", code)
	}
	cat, err := lake.New(ctx, "http://"+proxyHost+":"+dataPort.Port(), "http://127.0.0.1:9000", "s3://warehouse/")
	if err != nil {
		t.Fatal(err)
	}
	cat.Close()
	postJSON(t, client, admin+"/proxies/iceberg-rest/toxics", map[string]any{"name": "delay", "type": "latency", "stream": "downstream", "toxicity": 1, "attributes": map[string]any{"latency": 1200, "jitter": 0}})
	started := time.Now()
	if code := getCode(client, through); code != http.StatusOK {
		t.Fatalf("delayed proxy status %d", code)
	}
	if time.Since(started) < time.Second {
		t.Fatal("latency toxic did not delay catalog response")
	}
	req, err := http.NewRequest(http.MethodDelete, admin+"/proxies/iceberg-rest/toxics/delay", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	postJSON(t, client, admin+"/proxies/iceberg-rest/toxics", map[string]any{"name": "partition", "type": "timeout", "stream": "downstream", "toxicity": 1, "attributes": map[string]any{"timeout": 100}})
	_, err = client.Get(through)
	if err == nil {
		t.Fatal("partition toxic unexpectedly returned a successful response")
	}
	req, err = http.NewRequest(http.MethodDelete, admin+"/proxies/iceberg-rest/toxics/partition", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if code := getCode(client, through); code != http.StatusOK {
		t.Fatalf("proxy did not recover after partition: %d", code)
	}
	stopTimeout := 5 * time.Second
	if err := rest.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	if err := rest.Start(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if getCode(client, through) == http.StatusOK {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	deadline = time.Now().Add(30 * time.Second)
	for {
		cat, err = lake.New(ctx, "http://"+proxyHost+":"+dataPort.Port(), "http://127.0.0.1:9000", "s3://warehouse/")
		if err == nil {
			cat.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("catalog did not recover after restart: %v", err)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func postJSON(t *testing.T, c *http.Client, url string, v any) {
	t.Helper()
	b, _ := json.Marshal(v)
	r, err := c.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		data, _ := io.ReadAll(r.Body)
		t.Fatalf("POST %s: %d %s", url, r.StatusCode, data)
	}
}
func getCode(c *http.Client, url string) int {
	r, err := c.Get(url)
	if err != nil {
		return 0
	}
	defer r.Body.Close()
	io.Copy(io.Discard, r.Body)
	return r.StatusCode
}
