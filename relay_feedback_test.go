package meowcaller

import (
	"encoding/base64"
	"encoding/binary"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/rs/zerolog"
)

// relayRTCP is an RTCP packet from the relay itself: type, format, the stream it is about and
// the rest.
func relayRTCP(payloadType, format uint8, media uint32, rest ...byte) []byte {
	p := []byte{0x80 | format, payloadType, 0, byte(2 + len(rest)/4), 0, 0, 0, relayFeedbackSSRC}
	return append(binary.BigEndian.AppendUint32(p, media), rest...)
}

func protectRelayRTCP(t *testing.T, seed []byte, layout int, index uint32, plain []byte) []byte {
	t.Helper()
	keys, err := srtp.DeriveHbhSrtcpKeys(seed)
	if err != nil {
		t.Fatal(err)
	}
	packet, err := srtp.ProtectSrtcp(&keys[layout], relayFeedbackSSRC, index, plain)
	if err != nil {
		t.Fatal(err)
	}
	return packet
}

// The relay's packets are summed up once a second by what they are, with both key layouts,
// and one that does not authenticate changes nothing.
func TestRelayFeedbackLines(t *testing.T) {
	const ours, theirs = 0x11, 0x22
	seed := iota32()[:30]
	content := []byte(base64.StdEncoding.EncodeToString(seed))
	log := &syncBuffer{}
	f := relayFeedback{ours: ours, log: zerolog.New(log)}
	now := time.Unix(1000, 0)
	take := func(layout int, plain []byte, want bool) {
		t.Helper()
		if got := f.take(now, content, protectRelayRTCP(t, seed, layout, 1, plain)); got != want {
			t.Errorf("asks for a key frame: %t, want %t", got, want)
		}
	}
	line := func(what string, parts ...string) {
		t.Helper()
		if log.count(append(parts, `"message":"relay feedback"`)...) != 1 {
			t.Errorf("%s: no line with %q in\n%s", what, parts, log.buf.String())
		}
	}

	take(0, relayRTCP(205, 1, ours, 0, 9, 0, 5), false) // 9, 10 and 12
	line("the first", `"packets":1,"unreadable":0,"nack_our_video":3,"nack_other":0,"keyframe_requests":0`)

	now = now.Add(100 * time.Millisecond)
	take(1, append(relayRTCP(205, 1, theirs, 0, 9, 0, 0), relayRTCP(206, 1, ours)...), true)
	take(1, relayRTCP(206, 0x11, theirs), false)
	take(0, relayRTCP(206, 15, 0, 'R', 'E', 'M', 'B', 0, 2<<2, 0x27, 0x10), false) // 10000 << 2
	take(0, relayRTCP(205, 7, 0, 0xab, 0, 0, 0), false)
	if n := log.count("relay feedback"); n != 1 {
		t.Fatalf("%d lines within a second", n)
	}
	f.flush(now.Add(time.Second))
	line("the sum", `"packets":4,"unreadable":0,"nack_our_video":0,"nack_other":1,"keyframe_requests":1,"remb_kbps":40,`+
		`"other":{"205/7":1,"206/1":1},"sample":"91ce00020000000100000022"`)
	f.flush(now.Add(3 * time.Second))
	if n := log.count("relay feedback"); n != 2 {
		t.Errorf("%d lines, one of them about nothing", n)
	}

	now = now.Add(5 * time.Second)
	wrong := iota32()[1:31]
	if f.take(now, content, protectRelayRTCP(t, wrong, 0, 1, relayRTCP(206, 1, ours))) {
		t.Error("a packet with another key asks for a key frame")
	}
	line("another key", `"packets":0,"unreadable":1,`, `"sample":"81ce000200000001"`)
	now = now.Add(5 * time.Second)
	if !f.take(now, wrong, protectRelayRTCP(t, wrong, 0, 1, relayRTCP(206, 1, ours))) {
		t.Error("the new key is not used")
	}
}

// The relay's key frame request for our camera reaches our source like a member's; a
// member's names who asked.
func TestRelayKeyframeRequestReachesOurSource(t *testing.T) {
	gt := newGroupVideoTest(t)
	seed := iota32()[:30]
	gt.eng.mu.Lock()
	gt.eng.calls["CID"].groupUpdate.Relay.HBHKey = seed
	gt.eng.mu.Unlock()
	gt.sent(audienceSettle + 300*time.Millisecond)
	for len(gt.keyframe) > 0 {
		<-gt.keyframe
	}
	asked := func(what string, want bool) {
		gt.Helper()
		select {
		case <-gt.keyframe:
			if !want {
				gt.Errorf("%s: our source was asked", what)
			}
		case <-time.After(300 * time.Millisecond):
			if want {
				gt.Errorf("%s: our source was not asked", what)
			}
		}
	}
	gt.receive(protectRelayRTCP(t, seed, 1, 1, relayRTCP(rtp.RtcpPtPsfb, 1, gt.ours)))
	asked("the relay", true)
	gt.receive(protectRelayRTCP(t, seed, 1, 2, relayRTCP(rtp.RtcpPtPsfb, 1, gt.a.ssrc)))
	asked("the relay, for a member's camera", false)

	gt.receive(gt.a.pli(gt.ours))
	asked("a member", true)
	gt.sent(50 * time.Millisecond)
	if n := gt.log.count("peer requested a video keyframe", `"pid":2,`); n != 1 {
		t.Errorf("%d lines name the member who asked", n)
	}
}
