package meowcaller

import (
	"testing"
	"time"
)

// While no key frame comes, the requests thin out: 8 in 20 s, where one every 300 ms made 67.
func TestKeyframeAsksThinOut(t *testing.T) {
	var asks keyframeAsks
	start := time.Unix(100, 0)
	var at []time.Duration
	for ms := range 20_000 {
		if d := time.Duration(ms) * time.Millisecond; asks.ask(start.Add(d), 1) {
			at = append(at, d)
		}
	}
	want := []time.Duration{0, 300, 900, 2100, 4500, 9300, 14300, 19300}
	if len(at) != len(want) {
		t.Fatalf("asked at %v, want %v", at, want)
	}
	for i := range want {
		if at[i] != want[i]*time.Millisecond {
			t.Fatalf("asked at %v, want %v", at, want)
		}
	}
}

// Each loss on a link that answers is asked about at once, as before.
func TestKeyframeAsksStartAnew(t *testing.T) {
	var asks keyframeAsks
	now := time.Unix(100, 0)
	for i := range 20 {
		if !asks.ask(now, 1) {
			t.Fatalf("loss %d: not asked at once", i)
		}
		if asks.ask(now.Add(videoPLIInterval-time.Millisecond), 1) {
			t.Fatalf("loss %d: asked twice at once", i)
		}
		asks.came(1)
		now = now.Add(videoPLIInterval)
	}
	// After a long wait for one key frame too.
	for range 400 {
		now = now.Add(50 * time.Millisecond)
		asks.ask(now, 1)
	}
	asks.came(1)
	if now = now.Add(videoPLIInterval); !asks.ask(now, 1) {
		t.Fatal("the first loss after a key frame waits for the old gap")
	}
	if !asks.ask(now, 2) {
		t.Fatal("another stream waits for this one's gap")
	}
	asks.came(3) // never asked for
}
