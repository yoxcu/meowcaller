package meowcaller

import (
	"fmt"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
)

// capacityTest is a linkCapacity on a clock of its own.
type capacityTest struct {
	*testing.T
	linkCapacity
	now  time.Time
	h    rtp.RtpHeader // the peer's latest packet
	logs *syncBuffer
}

const capacityTestBytes = 900

func newCapacityTest(t *testing.T) *capacityTest {
	logs := &syncBuffer{}
	return &capacityTest{T: t, linkCapacity: linkCapacity{log: zerolog.New(logs)}, now: time.Unix(1000, 0),
		h: rtp.RtpHeader{Ssrc: 1, SequenceNumber: 65530, Timestamp: 1}, logs: logs}
}

// after takes the peer's next packet, which comes that much later.
func (c *capacityTest) after(gap time.Duration, marker bool) {
	c.now = c.now.Add(gap)
	if c.h.Marker {
		c.h.Timestamp += 6000
	}
	c.h.SequenceNumber++
	c.h.Marker = marker
	c.packet(c.now, c.h, capacityTestBytes)
}

// pictures takes n pictures of 6 packets, gap apart within one: 5 pairs each, 15 a second.
func (c *capacityTest) pictures(n int, gap time.Duration) {
	for range n {
		c.after(66*time.Millisecond, false)
		for i := range 5 {
			c.after(gap, i == 4)
		}
	}
}

// at is the gap between two packets on a link of that many bit/s.
func at(bps float64) time.Duration {
	return time.Duration(capacityTestBytes * 8 / bps * float64(time.Second))
}

// told is the capacity we tell now, 0 for no fast RR.
func (c *capacityTest) told() uint32 {
	c.Helper()
	r := c.fastRR(c.now)
	if r == nil {
		return 0
	}
	if r.Rate != 0 || r.State != 1 || r.Capacity == 0 {
		c.Errorf("fast RR %+v, want state 1 with a capacity and no rate", *r)
	}
	return r.Capacity
}

func (c *capacityTest) wantAbout(want uint32, when string) {
	c.Helper()
	if got := c.told(); got < want-want/50 || got > want+want/50 {
		c.Errorf("told %d %s, want about %d", got, when, want)
	}
}

func (c *capacityTest) wantLines(n int, parts ...string) {
	c.Helper()
	if got := c.logs.count(parts...); got != n {
		c.Errorf("%d lines with %q, want %d in\n%s", got, parts, n, c.logs.buf.String())
	}
}

func TestLinkCapacityOfFastAndSlowLinks(t *testing.T) {
	for _, tc := range []struct {
		link float64
		want uint32
	}{{100e6, 1_500_000}, {7.2e6, 1_500_000}, {1.2e6, 1_200_000}, {500e3, 500_000}, {300e3, 300_000}} {
		t.Run(fmt.Sprint(tc.link), func(t *testing.T) {
			c := newCapacityTest(t)
			if c.told() != 0 {
				t.Error("told before the peer's first packet")
			}
			c.pictures(1, at(tc.link))
			c.after(66*time.Millisecond, false)
			for range 4 {
				c.after(at(tc.link), false)
			}
			if got := c.told(); got != 0 {
				t.Errorf("told %d after 9 pairs", got)
			}
			c.after(at(tc.link), true)
			c.wantAbout(tc.want, "after 10 pairs")
			c.wantLines(1, `"message":"told the peer our link's capacity"`, `"pairs":10,`,
				fmt.Sprintf(`"capacity_kbps":%d,`, tc.want/1000))
			c.pictures(16, at(tc.link))
			c.wantAbout(tc.want, "a second later")
			c.wantLines(1, "capacity")
		})
	}
}

// Bursts that arrive at one instant are a fast link, and one gap among ten says little.
func TestLinkCapacityOfOddGaps(t *testing.T) {
	c := newCapacityTest(t)
	c.pictures(2, 0)
	if got := c.told(); got != capacityCeiling {
		t.Errorf("told %d without any gap", got)
	}
	for _, odd := range []time.Duration{0, 2 * at(600e3)} {
		c = newCapacityTest(t)
		c.pictures(1, at(600e3))
		c.after(66*time.Millisecond, false)
		for i := range 5 {
			gap := at(600e3)
			if i == 2 {
				gap = odd
			}
			c.after(gap, i == 4)
		}
		if got := c.told(); got < 540_000 || got > 670_000 {
			t.Errorf("told %d with one gap of %v on a link of 600 kbit/s", got, odd)
		}
	}
}

func TestLinkCapacityCountsOnlyNeighboursOfAPicture(t *testing.T) {
	for name, next := range map[string]func(*rtp.RtpHeader){
		"a picture with the timestamp of the one before": func(h *rtp.RtpHeader) { h.SequenceNumber++; h.Marker = true },
		"a lost packet between":                          func(h *rtp.RtpHeader) { h.SequenceNumber += 2 },
		"the packet before":                              func(h *rtp.RtpHeader) { h.SequenceNumber-- },
		"the same packet":                                func(*rtp.RtpHeader) {},
		"another picture":                                func(h *rtp.RtpHeader) { h.SequenceNumber++; h.Timestamp++ },
	} {
		c := newCapacityTest(t)
		c.h.Marker = name == "a picture with the timestamp of the one before"
		for range 50 {
			c.packet(c.now, c.h, capacityTestBytes)
			c.now = c.now.Add(66 * time.Millisecond)
			next(&c.h)
		}
		if c.stream.pairs != 0 || c.told() != 0 {
			t.Errorf("%s: %d pairs", name, c.stream.pairs)
		}
	}

	c := newCapacityTest(t)
	c.pictures(3, at(500e3))
	c.h.Ssrc++
	c.pictures(1, at(5e6))
	if got := c.told(); got != 0 {
		t.Errorf("told %d after 5 pairs of a new stream", got)
	}
	c.pictures(1, at(5e6))
	if got := c.told(); got != capacityCeiling {
		t.Errorf("told %d: the new stream does not start from nothing", got)
	}
}

// The measurement forgets, also while our camera is off and nobody is told.
func TestLinkCapacityFollowsTheLink(t *testing.T) {
	c := newCapacityTest(t)
	second := func(link float64) uint32 {
		for end := c.now.Add(time.Second); c.now.Before(end); {
			c.pictures(1, at(link))
		}
		return c.told()
	}
	within := func(seconds int, link float64, ok func(uint32) bool) {
		t.Helper()
		var got uint32
		for range seconds {
			if got = second(link); ok(got) {
				return
			}
		}
		t.Errorf("still told %d after %d s at %.0f", got, seconds, link)
	}
	// A phone at its first 128 kbit/s does not jump below 1.03 Mbit/s.
	noJump, high := func(v uint32) bool { return v < 1_028_000 }, func(v uint32) bool { return v == capacityCeiling }
	low := func(v uint32) bool { return v < 330_000 }
	within(1, 10e6, high)
	within(1, 300e3, noJump)
	within(5, 300e3, low)
	c.wantLines(1, `"why":"gaps"`, `"received_kbps":0,`)
	within(8, 10e6, high)
	c.wantLines(1, `"why":"recovered"`)

	for range 60 {
		for range 14 {
			c.pictures(1, at(10e6))
		}
	}
	for range 3 {
		for range 14 {
			c.pictures(1, at(300e3))
		}
	}
	if got := c.told(); !noJump(got) {
		t.Errorf("told %d after a minute at 10 Mbit/s and seconds at 300 kbit/s, unsaid", got)
	}
}

func TestLinkCapacityUnderLoss(t *testing.T) {
	c := newCapacityTest(t)
	var lostSoFar int32
	packets := func(n int32, ssrc uint32, lost uint8, received uint32) {
		lostSoFar += n
		c.reported(&rtp.RtcpReceptionReport{Ssrc: ssrc, FractionLost: lost, CumulativeLost: lostSoFar, ReceiveRateBps: received})
		c.pictures(15, at(10e6))
	}
	report := func(ssrc uint32, lost uint8, received uint32) {
		packets(int32(min(lost, 3)), ssrc, lost, received)
	}
	want := func(want uint32, when string) {
		t.Helper()
		if got := c.told(); got != want {
			t.Errorf("told %d %s, want %d", got, when, want)
		}
	}
	report(1, 0, 600_000)
	want(capacityCeiling, "without loss")
	report(1, 12, 550_000) // 4.7 %
	want(capacityCeiling, "with less than 5 %")
	report(2, 100, 100_000)
	want(capacityCeiling, "with loss in another stream")
	report(1, 13, 400_000)
	want(400_000, "with 5 %")
	report(1, 50, 200_000)
	want(200_000, "with more")
	c.wantLines(1, `"why":"loss"`, `"capacity_kbps":400,`, `"received_kbps":400,`)
	report(1, 50, 0)
	want(0, "with loss and no receive rate yet")
	report(1, 50, 9_000_000)
	want(200_000, "with loss and more received than the ceiling")
	report(1, 0, 300_000)
	want(200_000, "once a report is clean")
	c.wantLines(1, `"why":"overload before"`)
	c.wantLines(0, `"why":"recovered"`)

	c.allowed = 0 // as if it had risen again
	packets(2, 1, 28, 100_000)
	want(capacityCeiling, "with two lost of a few packets")
	packets(3, 1, 28, 100_000)
	want(100_000, "with three")
	c.allowed = 0

	// The peer's camera was off: what was lost and measured before says nothing now.
	c.now = c.now.Add(fastRRInterval)
	c.pictures(1, at(500e3))
	want(0, "after 5 pairs since the silence")
	c.pictures(1, at(500e3))
	c.wantAbout(500_000, "after 10 pairs since the silence")
	packets(2, 1, 28, 100_000)
	want(capacityCeiling, "with two lost since the silence")
}

// second has the peer send for one at a link of that many bit/s.
func (c *capacityTest) second(link float64) {
	for end := c.now.Add(time.Second); c.now.Before(end); {
		c.pictures(1, at(link))
	}
}

// As live on a limit of 400 kbit/s that lets bursts pass: the first value is the ceiling, as
// nothing tells such a link from a fast one before its queue builds. From the first loss on,
// what we tell stays at what got through, though the gaps look fast again, and then rises in
// small steps; the next overload ends that.
func TestLinkCapacityAfterAnOverload(t *testing.T) {
	c := newCapacityTest(t)
	lost := int32(0)
	report := func(fraction uint8, received uint32) {
		if fraction > 0 {
			lost += 20
		}
		c.reported(&rtp.RtcpReceptionReport{Ssrc: 1, FractionLost: fraction, CumulativeLost: lost, ReceiveRateBps: received})
	}
	c.second(44e6)
	if got := c.told(); got != capacityCeiling {
		t.Fatalf("told %d at first", got)
	}
	report(151, 298_000)
	c.second(700e3)
	c.wantAbout(298_000, "with loss")

	climb := func() (held int, top uint32) {
		t.Helper()
		last := c.told()
		for s := range 200 {
			report(0, 110_000)
			c.second(10e6)
			got := c.told()
			if got < last || got > last+last*11/100 {
				t.Fatalf("told %d after %d, %d s after the overload", got, last, s)
			}
			if got == last && held == s {
				held++
			}
			if last = got; got == capacityCeiling {
				t.Logf("back at the ceiling after %d s", s)
				break
			}
		}
		return held, last
	}
	c.second(10e6) // told has just been asked
	if held, top := climb(); held < 25 || held > 31 || top != capacityCeiling {
		t.Errorf("held for %d s, then up to %d", held, top)
	}

	report(60, 400_000)
	c.second(10e6)
	c.wantAbout(400_000, "with loss again")
	report(60, 25_000)
	c.second(10e6)
	if got := c.told(); got != capacityFloor {
		t.Errorf("told %d when next to nothing arrives after an overload, want the floor", got)
	}
}

// As live after an overload: the gaps of the few packets that come look slower than what arrives,
// which is no overload, and no reason to tell less than that.
func TestLinkCapacityIsNoLessThanWhatArrives(t *testing.T) {
	c := newCapacityTest(t)
	c.second(138e3)
	c.reported(&rtp.RtcpReceptionReport{Ssrc: 1, ReceiveRateBps: 178_000})
	c.second(138e3)
	c.wantAbout(178_000, "with slow gaps")
	c.reported(&rtp.RtcpReceptionReport{Ssrc: 1, ReceiveRateBps: 30_000})
	for range 10 {
		c.second(38e3)
	}
	if got := c.told(); got != capacityFloor {
		t.Errorf("told %d with little arriving slowly, want the floor", got)
	}
	for range 10 {
		c.second(40e6)
	}
	if got := c.told(); got != capacityCeiling {
		t.Errorf("told %d after slow gaps without loss", got)
	}
}

// A dip of the measurement alone, with no loss and no more arriving, is no overload: the value
// follows at once, or a good link would lose the jump.
func TestLinkCapacityAfterADip(t *testing.T) {
	c := newCapacityTest(t)
	c.reported(&rtp.RtcpReceptionReport{Ssrc: 1, ReceiveRateBps: 130_000})
	c.second(700e3)
	c.wantAbout(700_000, "at first")
	for range 5 {
		c.second(40e6)
	}
	if got := c.told(); got != capacityCeiling {
		t.Errorf("told %d after a dip", got)
	}
}

func TestLinkCapacityIsToldOnceASecond(t *testing.T) {
	c := newCapacityTest(t)
	c.pictures(2, time.Millisecond)
	start, n := c.now, 0
	for c.now.Sub(start) < 10*time.Second {
		for range 4 { // our picture's packets
			if c.told() != 0 {
				n++
			}
		}
		c.pictures(1, time.Millisecond)
	}
	if n < 9 || n > 10 {
		t.Errorf("told %d times in 10 s", n)
	}
	c.now = c.now.Add(time.Second)
	if c.told() != 0 {
		t.Error("told though nothing comes of the peer")
	}
}

// In the call: element 13 goes with a video packet of ours once the peer's video was measured,
// only in a 1:1 call and only while its video comes. Our video is what carries it: without
// our camera there is none.
func TestFastRRInTheCall(t *testing.T) {
	gt := newGroupVideoTest(t)
	// told is how many fast RRs went out while the peer sent some pictures and we did.
	told := func(theirs, ours int) (n int) {
		gt.Helper()
		var video [][]byte
		for i := range max(theirs, ours) {
			if i < theirs {
				gt.receive(gt.a.picture(97, true)...)
				time.Sleep(20 * time.Millisecond) // the media loop takes them
			}
			if i < ours {
				_ = gt.call.SendVideo(append(testIDR, make([]byte, 5000)...)) // several packets
			}
		}
		video, _ = gt.sent(100 * time.Millisecond)
		if len(video) < 2*ours || ours == 0 && len(video) != 0 {
			gt.Fatalf("%d packets for %d pictures of ours", len(video), ours)
		}
		for _, packet := range video {
			_, data, _ := rtp.RtpExtensionProfileAndData(packet)
			for id, v := range rtp.ExtensionElements(data) {
				if id != 13 {
					continue
				}
				n++
				capacity := uint32(v[4])<<24 | uint32(v[5])<<16 | uint32(v[6])<<8 | uint32(v[7])
				if len(v) != 9 || [4]byte(v) != [4]byte{9} || capacity == 0 || capacity > capacityCeiling || v[8] != 1 {
					gt.Errorf("element 13 is %x", v)
				}
			}
		}
		return n
	}
	want := func(want, got int, when string) {
		gt.Helper()
		if got != want {
			gt.Errorf("%d fast RRs %s, want %d", got, when, want)
		}
	}

	want(0, told(10, 10), "in a group call")

	gt.eng.mu.Lock()
	gt.eng.calls["CID"].group = false
	gt.eng.mu.Unlock()
	gt.members(3, gt.member)
	want(0, told(0, 2), "before the peer's first video packet")
	want(0, told(4, 4), "after 8 pairs")
	want(0, told(2, 0), "without our camera")
	want(1, told(1, 3), "after more than 10 pairs")
	time.Sleep(fastRRInterval)
	want(0, told(0, 2), "while nothing comes of the peer")
	want(0, told(4, 4), "after 8 pairs since the silence")
	want(1, told(2, 3), "after more than 10")

	gt.members(4, gt.member, mediaTestJID("333", 7))
	if !gt.eng.multiParty("CID") {
		t.Fatal("still a 1:1 call")
	}
	time.Sleep(fastRRInterval)
	want(0, told(12, 12), "once it is a group call")
}
