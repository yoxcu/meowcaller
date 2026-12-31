package meowcaller

import (
	"slices"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/signaling"
)

func TestSilentCameraTiming(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(s int) time.Time { return start.Add(time.Duration(s) * time.Second) }
	// asked are the seconds, up to 60 after from, in which a request goes out.
	asked := func(c *silentCamera, from int, videoCall bool) (got []int) {
		for s := from; s <= from+60; s++ {
			if _, _, n := c.due(at(s), videoCall); n > 0 {
				got = append(got, s-from)
			}
		}
		return got
	}
	all := []int{1, 2, 4, 8, 16}
	expect := func(what string, got, want []int) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("%s: asked after %v s, want %v", what, got, want)
		}
	}
	c := &silentCamera{}
	expect("nothing said in a voice call", asked(c, 0, false), nil)
	expect("nothing said in a video call", asked(c, 0, true), all)
	c.restart(at(100))
	expect("a new key", asked(c, 100, true), all)
	c.stanza(at(200), signaling.VideoStateEnabled)
	expect("said on", asked(c, 200, false), all)
	if n, silence := c.packet(at(300), 7); n != len(all) || silence != 100*time.Second {
		t.Errorf("a packet ends a silence of %v with %d requests", silence, n)
	}
	if ssrc, _, n := c.due(at(301), false); n != 1 || ssrc != 7 {
		t.Errorf("request %d on stream %d, want the first on 7", n, ssrc)
	}
	c.stanza(at(400), signaling.VideoStateStopped)
	c.restart(at(401))
	expect("said off", asked(c, 401, true), nil)
}

// A member's camera stops without a word: they are asked for a key frame though no packet of
// theirs comes, the other member, whose camera is off, is not, and nobody in a 1:1 call.
func TestSilentCameraIsAsked(t *testing.T) {
	requests := func(gt *groupVideoTest, wait time.Duration) (a, b int) {
		_, control := gt.sent(wait)
		for _, plain := range control {
			if rtp.RtcpRequestsKeyframe(plain, gt.a.ssrc) {
				a++
			}
			if rtp.RtcpRequestsKeyframe(plain, gt.b.ssrc) {
				b++
			}
		}
		return a, b
	}
	begin := func(t *testing.T) *groupVideoTest {
		gt := newGroupVideoTest(t)
		gt.receive(gt.a.picture(97, true)...)
		gt.receive(gt.b.picture(97, true)...)
		gt.sent(200 * time.Millisecond)
		return gt
	}
	t.Run("group", func(t *testing.T) {
		gt := begin(t)
		gt.eng.mu.Lock()
		receivers := gt.eng.calls["CID"].groupReceivers
		gt.eng.mu.Unlock()
		receivers.noteVideoStanza(gt.b.device, signaling.VideoStateStopped)
		if a, b := requests(gt, 3500*time.Millisecond); a < 1 || a > 2 || b != 0 {
			t.Errorf("%d requests to the silent camera and %d to the one that is off", a, b)
		}
		gt.receive(gt.a.picture(97, true)...)
		gt.sent(200 * time.Millisecond)
		if gt.log.count("a silent camera sends again") != 1 {
			t.Error("the end of the silence is not logged")
		}
	})
	t.Run("1:1", func(t *testing.T) {
		gt := begin(t)
		gt.eng.mu.Lock()
		gt.eng.calls["CID"].peerOnly = true
		gt.eng.mu.Unlock()
		if a, b := requests(gt, 2500*time.Millisecond); a+b != 0 {
			t.Errorf("%d requests in a 1:1 call", a+b)
		}
	})
}
