package meowcaller

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/purpshell/meowcaller/stun"
	waBinary "go.mau.fi/whatsmeow/binary"
)

// SetMediaPaused on the real media loop: while paused neither audio nor video leaves,
// everything else does, and the member is still heard; at the resume the audio goes on as
// after an outage, the packets of the pause missing in both its sequence numbers and its
// timestamps, and the video at the first IDR, without a gap in its sequence numbers.
func TestSetMediaPaused(t *testing.T) {
	mt := newMoveTest(t)
	heard, keyframes := make(chan ParticipantAudioFrame, 64), make(chan struct{}, 8)
	mt.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f })
	mt.call.OnVideoKeyframeRequest(func() { keyframes <- struct{}{} })
	mt.eng.calls["CID"].localVideo = true
	ch := mt.start()
	mt.roster(2, true, relayA)
	member := mt.memberSide()
	voice := newParticipantVoice(t, iota32(), mt.self, mt.member, 440)
	keys, err := srtp.DeriveE2eKeysFromRaw(iota32(), rtp.FormatE2ESrtpParticipantID(mt.member.String()))
	if err != nil {
		t.Fatal(err)
	}
	voice.pipe.installSendKeys(keys)

	idr, delta := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}, []byte{0, 0, 0, 1, 0x41, 1, 2, 3}
	video := func(au []byte) {
		t.Helper()
		if err := mt.call.SendVideoWithDuration(au, 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	// next is the next packet of the kind; seen counts the others on the way.
	next := func(want string, seen map[string]int) (h rtp.RtpHeader, packet []byte) {
		t.Helper()
		for {
			p := ch.next(t)
			kind := "stun"
			switch relay.ClassifyRelayPacket(p) {
			case relay.RelayPacketRtp:
				h, _ = rtp.ParseRtpHeader(p)
				if kind = "audio"; h.PayloadType == rtp.RtpPayloadTypeH264 {
					kind = "video"
				}
			case relay.RelayPacketRtcp:
				kind = "rtcp"
			default:
				if mt, ok := stun.StunMessageType(p); ok && mt == stun.MsgBindingSuccess {
					kind = "consent"
				}
			}
			if kind == want {
				return h, p
			}
			seen[kind]++
		}
	}
	video(idr)
	video(delta)
	next("video", map[string]int{})
	lastVideo, _ := next("video", map[string]int{})

	before, _ := next("audio", map[string]int{})
	mt.call.SetMediaPaused(true)
	mt.call.SetMediaPaused(true)
	time.Sleep(100 * time.Millisecond) // a packet under way
	for len(ch.sent) > 0 {
		if p := <-ch.sent; relay.ClassifyRelayPacket(p) == relay.RelayPacketRtp {
			if h, _ := rtp.ParseRtpHeader(p); h.PayloadType != rtp.RtpPayloadTypeH264 {
				before = h
			}
		}
	}
	started := time.Now()
	video(idr)
	video(delta)
	ch.toUs <- stun.EncodeStunRequest(stun.MsgBindingRequest, [12]byte{1, 2, 3}, nil, []byte("key of "+relayA), false)
	ch.toUs <- voice.packet(t)
	seen := map[string]int{}
	next("consent", seen)
	next("rtcp", seen)
	next("rtcp", seen)
	time.Sleep(time.Until(started.Add(3 * time.Second)))
	for len(ch.sent) > 0 {
		if relay.ClassifyRelayPacket(<-ch.sent) == relay.RelayPacketRtp {
			seen["audio"]++
		} else {
			seen["stun"]++
		}
	}
	if seen["audio"]+seen["video"] != 0 || seen["stun"] < 4 { // an allocate and a ping a second
		t.Errorf("sent while paused: %v", seen)
	}
	select {
	case <-heard:
	default:
		t.Error("the member is not heard while our media is paused")
	}
	if len(keyframes) != 0 {
		t.Error("a key frame was asked for during the pause")
	}

	mt.call.SetMediaPaused(false)
	select {
	case <-keyframes:
	default:
		t.Error("no key frame was asked for at the resume")
	}
	after, packet := next("audio", map[string]int{})
	gap := after.SequenceNumber - before.SequenceNumber
	if gap < 45 || gap > 60 || after.Timestamp-before.Timestamp != uint32(gap)*FrameSamples || after.Ssrc != before.Ssrc {
		t.Errorf("audio %d at %d follows %d at %d after 3.1 s", after.SequenceNumber, after.Timestamp, before.SequenceNumber, before.Timestamp)
	}
	if _, ok := member.DecodeAudio(packet); !ok {
		t.Error("the member cannot decrypt the audio after the pause")
	}
	video(delta)
	video(idr)
	h, _ := next("video", map[string]int{})
	if h.SequenceNumber != lastVideo.SequenceNumber+1 || h.VideoExtension == nil || h.VideoExtension.MediaFrameInfo != rtp.VideoMediaFrameInfoIDR {
		t.Errorf("video resumes with %+v after packet %d, want the IDR next", h, lastVideo.SequenceNumber)
	}
}

// A pause ends no call from here, however long and however quiet the relay is: how long the
// peer waits for us is WhatsApp's to decide. A relay that is lost does end it.
func TestMediaPauseEndsNoCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng, call := testEngineWithOutgoingCall()
		ch := newFakeRelayChannel()
		eng.connectRelay = func(context.Context, *net.UDPAddr) (relayChannel, error) { return ch, nil }
		var terminates int
		eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
			if node.GetChildren()[0].Tag == "terminate" {
				terminates++
			}
			return nil
		}
		reason := ""
		call.OnEnd(func(r string) { reason = r })
		m := eng.calls["CID"]
		m.callKey, m.selfLID, m.peerLID = iota32(), "111111111111111:0@lid", "222222222222222:0@lid"
		m.relay = &relayData{
			relayKeyASCII: []byte("key"), relayTokens: [][]byte{[]byte("token")},
			endpoints: []relayEndpoint{{relayName: "test", addresses: []relayAddress{{ipv4: relayA, port: 3478}}}},
		}
		call.SetMediaPaused(true)
		eng.maybeStartMedia("CID")
		time.Sleep(2 * time.Minute)
		if reason != "" || terminates != 0 || eng.lookup("CID") != m {
			t.Fatalf("the paused call ended: %q, %d terminates", reason, terminates)
		}
		_ = ch.Close()
		synctest.Wait()
		if reason != "media_lost" || terminates != 1 {
			t.Fatalf("after the loss of the relay: end reason %q, %d terminates", reason, terminates)
		}
	})
}
