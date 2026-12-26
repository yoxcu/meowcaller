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

func energy(pcm []float32) (e float64) {
	for _, v := range pcm {
		e += float64(v) * float64(v)
	}
	return e
}

func warnings(log string) int { return strings.Count(log, `"level":"warn"`) }

// WhatsApp's captured bare frames: speech decodes from the whole payload, pauses are silence
// of their TOC's length, and nothing is reported.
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
		"RED header":               append([]byte{0x86, 0x02, 0x00, 1, 2, 0x50}, bytes.Repeat(secret, 8)...),
		"RED main marker":          append([]byte{0x00, 0x50}, bytes.Repeat(secret, 8)...),
		"no valid container":       append([]byte{0x92, 0x01}, bytes.Repeat(secret, 8)...),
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
	for _, whole := range [][]byte{frames[2], slices.Concat([]byte{0x92, 2, byte(len(frames[1]))}, frames[1], frames[2])} {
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
