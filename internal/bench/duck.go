package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Duck reads the live metadata through DuckDB, independent of the Go reader.
func Duck(ctx context.Context, path, expr string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "duckdb", "-csv", "-noheader", ":memory:")
	cmd.Stdin = strings.NewReader(`SET threads=2; SET memory_limit='256MB';
 LOAD httpfs; LOAD iceberg;
 CREATE SECRET (TYPE s3, KEY_ID getenv('AWS_ACCESS_KEY_ID'),SECRET getenv('AWS_SECRET_ACCESS_KEY'),REGION 'us-east-1',ENDPOINT '127.0.0.1:9000',URL_STYLE 'path',USE_SSL false);
 SELECT ` + expr + ` FROM iceberg_scan('` + strings.ReplaceAll(path, "'", "''") + `');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("DuckDB: %w %s", err, out)
	}
	data, ok := strings.CutPrefix(string(out), "true\n")
	if !ok {
		return "", fmt.Errorf("unexpected DuckDB output: %.100s", out)
	}
	return strings.TrimSpace(data), nil
}

type Observations map[int]float64

func NewObservations(n int) Observations { return make(Observations, n) }
func (o Observations) Add(data string, observed time.Time) error {
	inPoll := map[int]bool{}
	for _, line := range strings.Fields(data) {
		a, b, ok := strings.Cut(line, ",")
		id, ei := strconv.Atoi(a)
		ts, et := strconv.ParseInt(b, 10, 64)
		if !ok || ei != nil || et != nil || id <= 0 || inPoll[id] {
			return fmt.Errorf("invalid or duplicate heartbeat %q", line)
		}
		inPoll[id] = true
		if _, exists := o[id]; !exists {
			if ts > observed.UnixMicro() {
				return fmt.Errorf("PostgreSQL clock ahead of poller")
			}
			o[id] = float64(observed.UnixMicro()-ts) / 1000
		}
	}
	return nil
}

// Poll independently fetches the REST head and reads each new snapshot with
// DuckDB. Time includes CLI startup and polling, so this is an upper estimate.
func Poll(ctx context.Context, topic string, want int) ([]float64, error) {
	uri := "http://127.0.0.1:8181/v1/namespaces/sluice/tables/" + strings.ReplaceAll(topic, ".", "_") + "_changelog"
	client := http.Client{Timeout: 5 * time.Second}
	var last string
	observations := NewObservations(want)
	for len(observations) < want {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == 404 {
			resp.Body.Close()
			continue
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			return nil, fmt.Errorf("heartbeat catalog: %s", resp.Status)
		}
		var table struct {
			Path     string `json:"metadata-location"`
			Metadata struct {
				Snapshot int64 `json:"current-snapshot-id"`
			} `json:"metadata"`
		}
		err = json.NewDecoder(resp.Body).Decode(&table)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if table.Metadata.Snapshot <= 0 || table.Path == last {
			continue
		}
		last = table.Path
		data, err := Duck(ctx, last, "id,value")
		if err != nil {
			return nil, err
		}
		if err = observations.Add(data, time.Now()); err != nil {
			return nil, err
		}
	}
	values := make([]float64, want)
	for i := range values {
		ms, ok := observations[i+1]
		if !ok {
			return nil, fmt.Errorf("missing heartbeat %d", i+1)
		}
		values[i] = ms
	}
	return values, nil
}
