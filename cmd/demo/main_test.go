package main

import (
	"image/gif"
	"os"
	"testing"
)

// SL-F6/N6. The packaged, offline demo covers both crash boundaries.
func TestPackagedPlayback(t *testing.T) {
	f, err := os.Open("../../docs/demo.gif")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	g, err := gif.DecodeAll(f)
	if err != nil {
		t.Fatal(err)
	}
	var ticks int
	for _, delay := range g.Delay {
		ticks += delay
	}
	if ticks != 12000 || len(g.Image) != 9 {
		t.Fatalf("%d frames over %d centiseconds", len(g.Image), ticks)
	}
}
