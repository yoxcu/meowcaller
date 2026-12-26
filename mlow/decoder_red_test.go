package mlow

import (
	"bytes"
	"encoding/hex"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// toneFrames encodes n 60 ms frames of a 550 Hz tone.
func toneFrames(t *testing.T, n int) [][]byte {
	t.Helper()
	enc := NewMlowEncoder()
	frames := make([][]byte, n)
	for f := range frames {
		pcm := make([]float32, opusFrameSamps)
		for i := range pcm {
			pcm[i] = float32(0.5 * math.Sin(2*math.Pi*550*float64(f*opusFrameSamps+i)/16000))
		}
		frame, err := enc.Encode(pcm)
		if err != nil {
			t.Fatalf("frame %d: encode: %v", f, err)
		}
		frames[f] = frame
	}
	return frames
}

// wrapRed builds a SplitRed payload: a header per redundant block, the main marker, the
// blocks, the main frame.
func wrapRed(main []byte, redundant ...[]byte) []byte {
	var p []byte
	for i, r := range redundant {
		p = append(p, 0x80|byte(len(redundant)-i), byte(len(r)))
	}
	p = append(p, 0x00)
	for _, r := range redundant {
		p = append(p, r...)
	}
	return append(p, main...)
}

func energy(pcm []float32) (e float64) {
	for _, v := range pcm {
		e += float64(v) * float64(v)
	}
	return e
}

func warnings(log string) int { return strings.Count(log, `"level":"warn"`) }

// A SplitRed payload plays its main frame, sample for sample as the bare frame would, and
// the log says once that redundancy is there.
func TestDecodePlaysSplitRedMainFrame(t *testing.T) {
	frames := toneFrames(t, 10)
	for _, blocks := range []int{0, 1, 2} {
		var log bytes.Buffer
		bare, red := NewMlowDecoder(), NewMlowDecoder(WithLogger(zerolog.New(&log).Level(zerolog.DebugLevel)))
		for f, frame := range frames {
			want, got := bare.Decode(frame), red.Decode(wrapRed(frame, frames[max(0, f-blocks):f]...))
			if !slices.Equal(got, want) {
				t.Fatalf("%d redundant blocks, frame %d: %d samples with energy %.3f, bare %d with %.3f",
					blocks, f, len(got), energy(got), len(want), energy(want))
			}
			if f > 0 && energy(got) < 10 {
				t.Fatalf("frame %d is silent", f)
			}
		}
		if n := strings.Count(log.String(), "SplitRed"); n != 1 || warnings(log.String()) != 0 {
			t.Errorf("%d redundant blocks: redundancy logged %d times:\n%s", blocks, n, &log)
		}
	}
}

// A pause behind redundant speech is a pause, and no reason to warn.
func TestDecodeSplitRedPauseStaysSilent(t *testing.T) {
	speech := toneFrames(t, 2)[1]
	var log bytes.Buffer
	dec := NewMlowDecoder(WithLogger(zerolog.New(&log).Level(zerolog.DebugLevel)))
	for _, c := range []struct {
		pause   []byte
		samples int
	}{{[]byte{0x90, 0xb8, 0x14, 0x14, 0xc4}, opusFrameSamps}, {[]byte{0x90}, opusFrameSamps}, {[]byte{0x00}, 160}} {
		if pcm := dec.Decode(wrapRed(c.pause, speech)); len(pcm) != c.samples || energy(pcm) != 0 {
			t.Errorf("pause % x: %d samples, energy %.3f", c.pause, len(pcm), energy(pcm))
		}
	}
	if warnings(log.String()) != 0 {
		t.Errorf("a pause was reported:\n%s", &log)
	}
}

// WhatsApp's captured bare frames are not taken for SplitRed: speech decodes from the whole
// payload, pauses are silence of their TOC's length, and nothing is reported.
func TestDecodeKeepsCapturedBareFrames(t *testing.T) {
	var captured []string
	loadJSON(t, "inbound_capture_frames.json", &captured)
	var log bytes.Buffer
	dec, ref := NewMlowDecoder(WithLogger(zerolog.New(&log).Level(zerolog.DebugLevel))), NewMlowDecoder()
	for i, h := range captured {
		frame, err := hex.DecodeString(h)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		var want []float32
		switch frame[0] {
		case 0x00:
			want = make([]float32, 160)
		case 0x90:
			want = make([]float32, opusFrameSamps)
		default:
			want = ref.decodeActiveFrame(frame, opusFrameSamps)
		}
		if got := dec.Decode(frame); !slices.Equal(got, want) {
			t.Fatalf("frame %d (TOC 0x%02x, %d bytes) decodes differently", i, frame[0], len(frame))
		}
	}
	if log.Len() != 0 {
		t.Errorf("bare frames were reported:\n%s", &log)
	}
}

// The SID bit on an active frame changes nothing: with DTX on it is set on speech too.
func TestDecodeActiveFrameWithSIDBit(t *testing.T) {
	var captured []string
	loadJSON(t, "inbound_capture_frames.json", &captured)
	plain, sid := NewMlowDecoder(), NewMlowDecoder()
	n := 0
	for i, h := range captured {
		frame, err := hex.DecodeString(h)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if frame[0] != 0x12 { // 0x50 with bit 7 is a standard Opus TOC
			continue
		}
		n++
		want := plain.Decode(frame)
		frame[0] |= 0x80
		if got := sid.Decode(frame); !slices.Equal(got, want) || energy(got) == 0 {
			t.Fatalf("frame %d: energy %.6f with the SID bit, %.6f without", i, energy(got), energy(want))
		}
	}
	if n == 0 {
		t.Fatal("no 0x12 frames in the capture")
	}
}

func TestDecodeDtxIsSilentAndNotReported(t *testing.T) {
	var log bytes.Buffer
	dec := NewMlowDecoder(WithLogger(zerolog.New(&log).Level(zerolog.DebugLevel)))
	for _, p := range [][]byte{
		{0x00}, {0x10}, {0x88}, {0x90}, {0x90, 0xb8, 0x14, 0x14, 0xc4}, {0x08, 1, 2}, {0x0a, 1, 2}, {0x30, 1, 2, 3},
	} {
		if pcm := dec.Decode(p); len(pcm) == 0 || energy(pcm) != 0 {
			t.Errorf("% x: %d samples, energy %.3f", p, len(pcm), energy(pcm))
		}
	}
	if log.Len() != 0 {
		t.Errorf("DTX was reported:\n%s", &log)
	}
}

// What becomes silence without being a pause is reported, throttled, by its first byte and
// its lengths only.
func TestDecodeReportsUnknownSilence(t *testing.T) {
	secret := []byte{0xde, 0xad, 0xbe, 0xef}
	for name, p := range map[string][]byte{
		"empty":                    {},
		"SplitRed, no known main":  append([]byte{0x83, 0x02, 0x00, 1, 2, 0x48}, bytes.Repeat(secret, 8)...),
		"SplitRed, cut":            append([]byte{0x83, 0xff}, bytes.Repeat(secret, 8)...),
		"non-zero main marker":     append([]byte{0x01, 0x50}, bytes.Repeat(secret, 8)...),
		"long inactive 60 ms":      append([]byte{0x90}, bytes.Repeat(secret, 8)...),
		"standard Opus":            append([]byte{0xf8}, bytes.Repeat(secret, 8)...),
		"active at another length": append([]byte{0x48}, bytes.Repeat(secret, 8)...),
	} {
		var log bytes.Buffer
		dec := NewMlowDecoder(WithLogger(zerolog.New(&log).Level(zerolog.DebugLevel)))
		for range 150 {
			if pcm := dec.Decode(p); len(pcm) == 0 || energy(pcm) != 0 {
				t.Fatalf("%s: %d samples, energy %.3f", name, len(pcm), energy(pcm))
			}
		}
		out := log.String()
		if warnings(out) != 2 || strings.Count(out, "\n") != 2 {
			t.Errorf("%s: want 2 warnings for 150 payloads:\n%s", name, out)
		}
		first := ""
		if len(p) > 0 {
			first = hex.EncodeToString(p[:1])
		}
		if !strings.Contains(out, `"first_byte":"`+first+`"`) || strings.Contains(out, hex.EncodeToString(secret[:2])) {
			t.Errorf("%s: warning without the first byte or with content:\n%s", name, out)
		}
	}
}

func TestDecodeArbitraryPayloadsDoesNotPanic(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	frames := toneFrames(t, 3)
	dec := NewMlowDecoder()
	decode := func(p []byte) {
		if pcm := dec.Decode(p); len(pcm) == 0 {
			t.Fatalf("no samples for a %d-byte payload", len(p))
		}
	}
	for _, whole := range [][]byte{wrapRed(frames[2]), wrapRed(frames[2], frames[1]), wrapRed(frames[2], frames[0], frames[1])} {
		for n := range len(whole) + 1 {
			decode(whole[:n])
		}
		for range 100 {
			mutated := slices.Clone(whole)
			for range 3 {
				mutated[rng.Intn(len(mutated))] = byte(rng.Intn(256))
			}
			decode(mutated)
		}
	}
	for b := range 256 {
		for range 4 {
			p := make([]byte, 1+rng.Intn(60))
			rng.Read(p)
			p[0] = byte(b)
			decode(p)
		}
	}
}
