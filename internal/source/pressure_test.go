package source

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// SL-F11: pause at the high watermark and keep reporting the previous LSN
// until the backlog drains below the low watermark.
func TestSlowSinkFeedback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		samples := []int64{101, 80, 60, 49}
		feedback := 0
		gate := Gate{High: 100, Read: func(context.Context) (int64, error) { v := samples[0]; samples = samples[1:]; return v, nil }}
		start := time.Now()
		if err := gate.Wait(t.Context(), func() error { feedback++; return nil }); err != nil {
			t.Fatal(err)
		}
		if feedback != 3 || len(samples) != 0 || time.Since(start) < 3*time.Second {
			t.Fatal(feedback, samples)
		}
	})
}
