// Package bench drives Sluice's fixed-rate generator and records observations.
package bench

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

func Percentile(v []float64, pct int) float64 {
	ordered := slices.Clone(v)
	slices.Sort(ordered)
	return ordered[int(math.Ceil(float64(pct*len(v))/100))-1]
}

// Usage is for the entire harness process, including source and sink goroutines.
// Maxrss is a process lifetime high-water mark; CPU time is cumulative.
func Usage() (rssMiB, cpuSeconds float64, err error) {
	var ru syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return
	}
	rssMiB = float64(ru.Maxrss) / 1024
	if runtime.GOOS == "darwin" {
		rssMiB /= 1024
	}
	cpuSeconds = float64(ru.Stime.Nano()+ru.Utime.Nano()) / 1e9
	return
}

type Load struct {
	Table, Heartbeat    string
	Rate, Seconds, Base int
	AddColumn           bool
}

func (p Load) Count() int { return p.Seconds * p.Rate }
func (p Load) Steps() int { return 10 * p.Seconds }
func (p Load) Beats() int { return p.Seconds * 2 }

type Run struct {
	Started, Finished time.Time
	MaxLateMS, DDLMS  float64
}

// Generate schedules transactions at absolute 100ms intervals. Late work is
// retained rather than skipped, and schedule slippage is reported separately.
func (p Load) Generate(ctx context.Context, db *pgx.Conn) (Run, error) {
	r := Run{Started: time.Now()}
	if p.Rate <= 0 || p.Rate%40 != 0 || p.Seconds <= 0 {
		return r, fmt.Errorf("invalid load schedule")
	}
	per := p.Rate / 40
	for i := 1; i <= p.Steps(); i++ {
		due := r.Started.Add(time.Duration(i) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-time.After(time.Until(due)):
		}
		r.MaxLateMS = max(r.MaxLateMS, float64(time.Since(due).Microseconds())/1000)
		if p.AddColumn && i == p.Steps()/2+1 {
			started := time.Now()
			if _, err := db.Exec(ctx, "ALTER TABLE "+p.Table+" ADD COLUMN note text"); err != nil {
				return r, err
			}
			r.DDLMS = time.Since(started).Seconds() * 1000
		}
		first := p.Base + (i-1)*2*per + 1
		note := ""
		if p.AddColumn && i > p.Steps()/2 {
			note = ",note='evolved'"
		}
		// The simple-query batch forms one implicit transaction. IDs are unique
		// per arrival, and the update and delete cover disjoint halves.
		sql := fmt.Sprintf(`INSERT INTO %s(id,value) SELECT i,'new-'||i FROM generate_series(%d,%d) i;
  UPDATE %s SET value='paid-'||id%s WHERE id BETWEEN %d AND %d;
  DELETE FROM %s WHERE id BETWEEN %d AND %d;`, p.Table, first, first+2*per-1, p.Table, note, first, first+per-1, p.Table, first+per, first+2*per-1)
		if p.Heartbeat != "" && i%5 == 0 {
			sql += fmt.Sprintf(" INSERT INTO %s VALUES (%d,((extract(epoch FROM clock_timestamp())*1000000)::bigint)::text);", p.Heartbeat, i/5)
		}
		if _, err := db.Exec(ctx, sql); err != nil {
			return r, fmt.Errorf("arrival %d: %w", i, err)
		}
	}
	r.Finished = time.Now()
	return r, nil
}
