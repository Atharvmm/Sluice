//go:build integration

package integration

import (
	"crypto/rand"
	"fmt"
	randv2 "math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/progress"
	"sluice/internal/sink"
	"sluice/internal/source"
	"sluice/internal/verify"
)

// SL-F15. Inspect every projected field of the real Iceberg files independently.
func TestMaskFiles(t *testing.T) {
	ctx, db, _ := snapshotDB(t)
	name := "mask" + strings.ToLower(rand.Text())
	topic := "public." + name
	_, err := db.Exec(ctx, "ALTER TABLE orders RENAME TO "+name+";ALTER TABLE "+topic+" ADD COLUMN secret text;INSERT INTO "+topic+" VALUES(1,'v1','sensitive')")
	if err != nil {
		t.Fatal(err)
	}
	c := contract.Contract{Table: topic, PII: []contract.Mask{{Column: "value", Action: "hash"}, {Column: "secret", Action: "drop"}}}
	e := fixtureEvents(topic, 1)[0]
	e.Columns = []event.Column{{Name: "id", OID: 23, Key: true}, {Name: "value", OID: 25}, {Name: "secret", OID: 25}}
	e.After["secret"] = "sensitive"
	m, err := c.MaskEvent(e)
	if err != nil {
		t.Fatal(err)
	}
	w := sinkTestWriter(t, ctx, topic)
	w.MaskPolicy = c.MaskID()
	a := sink.Assignment{ID: "mask", Partitions: []int32{0}}
	if _, err = w.Claim(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err = w.Commit(ctx, a, []progress.Record{{Event: m}}); err != nil {
		t.Fatal(err)
	}
	log, err := w.Lake.Load(ctx, topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := w.Lake.Merge(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	for _, uri := range []string{log.MetadataLocation(), cur.MetadataLocation()} {
		cmd := exec.CommandContext(ctx, "duckdb", "-csv", ":memory:")
		cmd.Stdin = strings.NewReader(fmt.Sprintf(`LOAD httpfs; LOAD iceberg;
 CREATE SECRET (TYPE s3,KEY_ID getenv('AWS_ACCESS_KEY_ID'),SECRET getenv('AWS_SECRET_ACCESS_KEY'),REGION 'us-east-1',ENDPOINT '127.0.0.1:9000',URL_STYLE 'path',USE_SSL false);
 SELECT * FROM iceberg_scan('%s');`, strings.ReplaceAll(uri, "'", "''")))
		data, err := cmd.CombinedOutput()
		if err != nil || strings.Contains(string(data), "sensitive") || strings.Contains(string(data), "secret") || strings.Contains(string(data), "v1") {
			t.Fatalf("masked projection check failed: %v", err)
		}
	}
	report, err := verify.Compare(ctx, db, topic, cur.MetadataLocation(), "http://127.0.0.1:9000", c.PII...)
	if err != nil || report.LakeCount != 1 || len(report.Differences) > 0 {
		t.Fatal(report, err)
	}
}

// SL-N1. Isolate every seed and compare both tables after a real process kill.
func TestSeededRecovery(t *testing.T) {
	first, count := 1, 2
	if os.Getenv("SLUICE_CHAOS_100") == "1" {
		count = 100
	}
	if v := os.Getenv("SLUICE_SEED"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatal(err)
		}
		first, count = n, 1
	}
	for i := range count {
		seed := first + i
		t.Run(strconv.Itoa(seed), func(t *testing.T) {
			ctx := t.Context()
			rng := randv2.New(randv2.NewPCG(uint64(seed), 7))
			topic := "public.seed" + strings.ToLower(rand.Text())
			w := sinkTestWriter(t, ctx, topic)
			k, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"), kgo.RecordDeliveryTimeout(15*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			if err = source.CreateTopics(ctx, k, topic); err != nil {
				t.Fatal(err)
			}
			records := fixtureEvents(topic, 1+rng.IntN(3))
			copies := rng.IntN(3)
			batch := append(records, records[:min(copies, len(records))]...)
			if err = source.Publisher(k, event.JSON{})(ctx, batch); err != nil {
				t.Fatal(err)
			}
			when := []string{"before", "after"}[rng.IntN(2)]
			killSink(t, ctx, topic, when)
			start := time.Now()
			skip := 0
			if when == "after" {
				skip = 1
			}
			for range len(batch) - skip {
				sinkOnce(t, ctx, w)
			}
			if len(batch) == skip {
				if _, err = w.Claim(ctx, sink.Assignment{ID: rand.Text(), Partitions: []int32{0}}); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("seed=%d kill=%s restart_to_drain=%v", seed, when, time.Since(start))
			checkChangelogAt(t, ctx, w, len(records), len(batch))
			cur, err := w.Lake.Merge(ctx, topic)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(ctx, "duckdb", "-csv", "-noheader", ":memory:")
			cmd.Stdin = strings.NewReader(fmt.Sprintf(`LOAD httpfs; LOAD iceberg;
 CREATE SECRET (TYPE s3,KEY_ID getenv('AWS_ACCESS_KEY_ID'),SECRET getenv('AWS_SECRET_ACCESS_KEY'),REGION 'us-east-1',ENDPOINT '127.0.0.1:9000',URL_STYLE 'path',USE_SSL false);
 WITH actual AS (SELECT id,value FROM iceberg_scan('%s')), expected AS (SELECT i::varchar id,'v'||i AS value FROM range(1,%d) r(i))
 SELECT count(*) FROM ((FROM actual EXCEPT ALL FROM expected) UNION ALL (FROM expected EXCEPT ALL FROM actual));`, strings.ReplaceAll(cur.MetadataLocation(), "'", "''"), len(records)+1))
			out, err := cmd.CombinedOutput()
			if err != nil || strings.TrimSpace(string(out)) != "true\n0" {
				t.Fatalf("current: %v %s", err, out)
			}
		})
	}
}
