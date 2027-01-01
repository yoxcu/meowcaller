package rtp

import (
	"bytes"
	"testing"
	"time"
)

func reorderTestIDR(t *testing.T) [][]byte {
	t.Helper()
	idr := make([]byte, 2400)
	idr[0] = 0x65
	for i := 1; i < len(idr); i++ {
		idr[i] = byte(i)
	}
	packets := PackageH264NALU(idr)
	if len(packets) != 4 {
		t.Fatalf("IDR packet count = %d, want 4", len(packets))
	}
	return packets
}

func TestH264ReorderingAssemblerRestoresReorderedFragments(t *testing.T) {
	packets := reorderTestIDR(t)
	start := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	var frames []VideoAccessUnit
	recovery := false
	for i, index := range []int{0, 2, 1, 3} {
		got, rec := r.Push(start.Add(time.Duration(i)*time.Millisecond), uint16(100+index), 0, index == 3, -1, packets[index])
		frames = append(frames, got...)
		recovery = recovery || rec
	}
	if recovery {
		t.Fatal("reordered packets inside the hold asked for a keyframe")
	}
	if len(frames) != 1 || !AUHasIDR(frames[0].Data) {
		t.Fatalf("got %d access units, want the reordered IDR", len(frames))
	}

	delta := []byte{0x41, 0x9a, 0x01}
	got, rec := r.Push(start.Add(10*time.Millisecond), 104, 0, true, -1, delta)
	if rec || len(got) != 1 || !bytes.Equal(got[0].Data, append([]byte{0, 0, 0, 1}, delta...)) {
		t.Fatalf("delta after reorder = %x recovery:%t", got, rec)
	}
}

func TestH264ReorderingAssemblerSkipsAnUnfilledGapAfterTheHold(t *testing.T) {
	packets := reorderTestIDR(t)
	start := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	if got, rec := r.Push(start, 100, 0, false, -1, packets[0]); got != nil || rec {
		t.Fatalf("first fragment = %d frames recovery:%t", len(got), rec)
	}
	if got, rec := r.Push(start.Add(time.Millisecond), 102, 0, false, -1, packets[2]); got != nil || rec {
		t.Fatalf("held fragment = %d frames recovery:%t", len(got), rec)
	}
	if got, rec := r.Push(start.Add(VideoGapHold-time.Millisecond), 103, 0, true, -1, packets[3]); got != nil || rec {
		t.Fatalf("still inside the hold = %d frames recovery:%t", len(got), rec)
	}
	delta := []byte{0x41, 0x9a, 0x01}
	if got, rec := r.Push(start.Add(VideoGapHold+time.Millisecond), 104, 0, true, -1, delta); got != nil || !rec {
		t.Fatalf("after the hold = %d frames recovery:%t, want 0 frames and a keyframe request", len(got), rec)
	}
	if got, rec := r.Push(start.Add(VideoGapHold+2*time.Millisecond), 101, 0, false, -1, packets[1]); got != nil || !rec {
		t.Fatalf("packet after its gap was skipped = %d frames recovery:%t, want 0 frames and still a keyframe request", len(got), rec)
	}
	keyframe := []byte{0x65, 0x88, 0x84}
	got, rec := r.Push(start.Add(VideoGapHold+3*time.Millisecond), 105, 0, true, -1, keyframe)
	if rec || len(got) != 1 || !bytes.Equal(got[0].Data, append([]byte{0, 0, 0, 1}, keyframe...)) {
		t.Fatalf("keyframe after loss = %x recovery:%t", got, rec)
	}
}

func TestH264ReorderingAssemblerBoundsTheHold(t *testing.T) {
	start := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	r.Push(start, 0, 0, true, -1, []byte{0x65, 0x01})
	for seq := uint16(2); seq < 2+videoGapHoldMax; seq++ {
		if got, rec := r.Push(start, seq, 0, true, -1, []byte{0x41, byte(seq)}); got != nil || rec {
			t.Fatalf("seq %d released early: %d frames recovery:%t", seq, len(got), rec)
		}
	}
	if _, rec := r.Push(start, 2+videoGapHoldMax, 0, true, -1, []byte{0x41, 0x00}); !rec {
		t.Fatal("a full hold did not give up its gap")
	}
	if len(r.held) != 0 {
		t.Fatalf("held %d packets after giving up", len(r.held))
	}
}

func TestH264ReorderingAssemblerFollowsAStreamRestart(t *testing.T) {
	start := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	r.Push(start, 5000, 0, true, -1, []byte{0x65, 0x01})
	keyframe := []byte{0x65, 0x02}
	got, _ := r.Push(start.Add(time.Millisecond), 10, 0, true, -1, keyframe)
	if len(got) != 1 || !bytes.Equal(got[0].Data, append([]byte{0, 0, 0, 1}, keyframe...)) {
		t.Fatalf("restarted stream = %x, want its keyframe at once", got)
	}
	delta := []byte{0x41, 0x03}
	got, rec := r.Push(start.Add(2*time.Millisecond), 11, 0, true, -1, delta)
	if rec || len(got) != 1 {
		t.Fatalf("delta after restart = %d frames recovery:%t", len(got), rec)
	}
}

// Each access unit keeps its own timestamp when one packet releases several.
func TestH264ReorderingAssemblerKeepsTimestamps(t *testing.T) {
	now := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	r.Push(now, 10, 1000, true, -1, []byte{0x65, 0x01})
	if got, _ := r.Push(now, 12, 3000, true, -1, []byte{0x41, 0x03}); got != nil {
		t.Fatalf("a packet behind a gap was released: %v", got)
	}
	got, needed := r.Push(now, 11, 2000, true, -1, []byte{0x41, 0x02})
	if needed || len(got) != 2 || got[0].RTPTimestamp != 2000 || got[1].RTPTimestamp != 3000 {
		t.Fatalf("released %v, keyframe needed %t; want the units of 2000 and 3000", got, needed)
	}
}

// The need for a key frame lasts until the IDR, also over packets that release nothing.
func TestH264ReorderingAssemblerNeedsAKeyframeUntilTheIDR(t *testing.T) {
	now := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	r.Push(now, 10, 0, true, -1, []byte{0x65, 0x01})
	r.Push(now, 12, 0, true, -1, []byte{0x41, 0x02})
	now = now.Add(VideoGapHold)
	for _, step := range []struct {
		seq  uint16
		nalu byte
		want bool
	}{{13, 0x41, true}, {15, 0x41, true}, {14, 0x41, true}, {16, 0x65, false}, {17, 0x41, false}} {
		if _, needed := r.Push(now, step.seq, 0, true, -1, []byte{step.nalu, 0x02}); needed != step.want {
			t.Fatalf("packet %d: keyframe needed %t, want %t", step.seq, needed, step.want)
		}
	}
}

// Each access unit has the orientation of its own packets, not that of the packet which
// released it nor an earlier picture's; packets that are dropped as late change none.
func TestH264ReorderingAssemblerKeepsOrientations(t *testing.T) {
	now := time.Unix(1000, 0)
	var r H264ReorderingAssembler
	if got, _ := r.Push(now, 10, 0, true, -1, []byte{0x65, 0x01}); len(got) != 1 || got[0].Orientation != -1 {
		t.Fatalf("released %v, want one unit of unknown orientation", got)
	}
	r.Push(now, 12, 2, true, 1, []byte{0x65, 0x03})
	got, _ := r.Push(now, 11, 1, true, 0, []byte{0x41, 0x02})
	if len(got) != 2 || got[0].Orientation != 0 || got[1].Orientation != 1 {
		t.Fatalf("released %v, want the orientations 0 and 1", got)
	}
	r.Push(now, 11, 1, true, 3, []byte{0x41, 0x02})
	if got, _ = r.Push(now, 13, 3, true, -1, []byte{0x41, 0x04}); len(got) != 1 || got[0].Orientation != -1 {
		t.Fatalf("released %v, want one unit of unknown orientation", got)
	}
	// Named by one of a picture's packets only.
	r.Push(now, 14, 4, false, 2, []byte{0x7c, 0x81, 0x01})
	if got, _ = r.Push(now, 15, 4, true, -1, []byte{0x7c, 0x41, 0x02}); len(got) != 1 || got[0].Orientation != 2 {
		t.Fatalf("released %v, want one unit of orientation 2", got)
	}
}

// A relay sends packets again long after newer ones: they are late however far behind.
func TestH264ReorderingAssemblerDropsOldPackets(t *testing.T) {
	now := time.Unix(1000, 0)
	for _, behind := range []uint16{1, 255, 256, 475, 2000} {
		var r H264ReorderingAssembler
		r.Push(now, 5000, 50_000_000, true, -1, []byte{0x65, 0x01})
		if got, needed := r.Push(now, 5000-behind, 50_000_000-uint32(behind)*5000, true, -1, []byte{0x65, 0x02}); got != nil || needed {
			t.Errorf("%d behind: %d pictures, keyframe needed %t; want it dropped", behind, len(got), needed)
		}
		if got, needed := r.Push(now, 5001, 50_006_000, true, -1, []byte{0x41, 0x03}); len(got) != 1 || needed {
			t.Errorf("%d behind: the next picture = %d, keyframe needed %t; want it shown", behind, len(got), needed)
		}
	}
}
