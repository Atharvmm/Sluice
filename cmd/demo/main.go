// Command demo renders captured TestMVP log evidence as an original terminal GIF.
package main

import (
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/gif"
	"os"
	"strings"

	"golang.org/x/image/font"
	"golang.org/x/image/font/basicfont"
	"golang.org/x/image/math/fixed"
)

func main() {
	logPath := flag.String("log", "bin/demo.log", "captured TestMVP output")
	outPath := flag.String("out", "docs/demo.gif", "GIF output")
	flag.Parse()
	b, err := os.ReadFile(*logPath)
	if err != nil {
		fatal(err)
	}
	if !strings.Contains(string(b), "--- PASS: TestMVP ") {
		fatal(fmt.Errorf("missing passing TestMVP result"))
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	stages := []string{"snapshot complete:", "SIGKILL before", "SIGKILL after", "initial reconciliation:", "mixed update/delete/insert reconciliation:", "schema evolution reconciliation:", "primary-key move reconciliation:", "truncate reconciliation:", "injected divergence detected:"}
	captions := []string{"Exported PostgreSQL snapshot is published before WAL streaming starts.", "The first worker dies after staging Parquet. The snapshot offset stays at zero.", "The second worker commits and dies. A new group must resume at offset one.", "Independent DuckDB reconciliation checks the initial table state.", "Committed updates, deletes and inserts are reconciled against PostgreSQL.", "A nullable column is added. The next 1,000 inserts use the new field.", "Primary-key movement is merged while preserving current state.", "TRUNCATE is applied and history is checked independently.", "Deliberate source edits are reported as three row differences."}
	frames := make([]*image.Paletted, 0, len(stages))
	delays := make([]int, len(stages))
	palette := color.Palette{color.RGBA{R: 12, G: 17, B: 27, A: 255}, color.RGBA{R: 42, G: 54, B: 72, A: 255}, color.RGBA{R: 110, G: 231, B: 183, A: 255}, color.RGBA{R: 255, G: 255, B: 255, A: 255}, color.RGBA{R: 255, G: 196, B: 95, A: 255}}
	for i, prefix := range stages {
		found := ""
		for _, line := range lines {
			if strings.Contains(line, prefix) {
				found = strings.TrimSpace(line)
			}
		}
		if found == "" {
			fatal(fmt.Errorf("captured output missing evidence %q", prefix))
		}
		im := image.NewPaletted(image.Rect(0, 0, 1100, 600), palette)
		draw.Draw(im, im.Bounds(), &image.Uniform{C: palette[0]}, image.Point{}, draw.Src)
		draw.Draw(im, image.Rect(0, 0, 1100, 50), &image.Uniform{C: palette[1]}, image.Point{}, draw.Src)
		d := font.Drawer{Dst: im, Src: &image.Uniform{C: palette[2]}, Face: basicfont.Face7x13, Dot: fixed.P(28, 31)}
		d.DrawString("SLUICE / LIVE MVP TEST EVIDENCE")
		d.Src = &image.Uniform{C: palette[4]}
		d.Dot = fixed.P(28, 100)
		d.DrawString(fmt.Sprintf("STAGE %02d / %s", i+1, strings.ToUpper(strings.TrimSuffix(prefix, ":"))))
		d.Src = &image.Uniform{C: palette[3]}
		d.Dot = fixed.P(28, 154)
		d.DrawString("$ go test -race -v -tags=integration -run '^TestMVP$' ./test/integration")
		d.Dot = fixed.P(28, 190)
		d.Src = &image.Uniform{C: palette[3]}
		d.DrawString(captions[i])
		d.Dot = fixed.P(28, 242)
		d.Src = &image.Uniform{C: palette[2]}
		d.DrawString("OBSERVED TEST OUTPUT")
		// Accumulate verified checkpoints to make the narrative build over time.
		row := 276
		for j := 0; j <= i; j++ {
			for _, line := range lines {
				if strings.Contains(line, stages[j]) {
					line = strings.TrimSpace(line)
					if len(line) > 142 {
						line = line[:139] + "..."
					}
					d.Dot = fixed.P(28, row)
					d.Src = &image.Uniform{C: palette[3]}
					d.DrawString("> " + line)
					row += 29
					break
				}
			}
		}
		d.Dot = fixed.P(28, 550)
		d.Src = &image.Uniform{C: palette[2]}
		d.DrawString("Recorded test output  /  Playback paced for reading")
		frames = append(frames, scale2x(im))
		delays[i] = 12000 / len(stages)
		if i == len(stages)-1 {
			delays[i] += 12000 % len(stages)
		}
	}
	file, err := os.Create(*outPath)
	if err != nil {
		fatal(err)
	}
	defer file.Close()
	if err := gif.EncodeAll(file, &gif.GIF{Image: frames, Delay: delays, LoopCount: 0}); err != nil {
		fatal(err)
	}
}
func scale2x(src *image.Paletted) *image.Paletted {
	dst := image.NewPaletted(image.Rect(0, 0, src.Bounds().Dx()*2, src.Bounds().Dy()*2), src.Palette)
	for y := 0; y < src.Bounds().Dy(); y++ {
		for x := 0; x < src.Bounds().Dx(); x++ {
			c := src.ColorIndexAt(x, y)
			dst.SetColorIndex(x*2, y*2, c)
			dst.SetColorIndex(x*2+1, y*2, c)
			dst.SetColorIndex(x*2, y*2+1, c)
			dst.SetColorIndex(x*2+1, y*2+1, c)
		}
	}
	return dst
}
func fatal(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
