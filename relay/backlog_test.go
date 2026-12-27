package relay

import (
	"testing"
	"time"
)

// The wait is that of the oldest byte still buffered, also of a packet acknowledged in part.
func TestSendBacklogWait(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	var b sendBacklog
	b.wrote(at(0), 100, 100)
	b.wrote(at(10), 100, 200)
	b.wrote(at(20), 100, 300)
	for _, step := range []struct {
		buffered uint64
		want     time.Duration
	}{{300, 100 * time.Millisecond}, {201, 100 * time.Millisecond}, {200, 90 * time.Millisecond}, {50, 80 * time.Millisecond}, {0, 0}} {
		if got := b.wait(at(100), step.buffered); got != step.want {
			t.Errorf("wait with %d bytes buffered = %v, want %v", step.buffered, got, step.want)
		}
	}
	b.wrote(at(200), 100, 100)
	if got := b.wait(at(230), 100); got != 30*time.Millisecond {
		t.Errorf("wait after an empty buffer = %v, want 30ms", got)
	}
}
