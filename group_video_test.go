package meowcaller

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

var testIDR, testP = []byte{0, 0, 0, 1, 0x65, 1, 2, 3}, []byte{0, 0, 0, 1, 0x41, 1, 2, 3}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// count is the number of log lines that hold all of parts.
func (b *syncBuffer) count(parts ...string) (n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for line := range strings.Lines(b.buf.String()) {
		if !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(line, p) }) {
			n++
		}
	}
	return n
}

// testCamera is a member's camera with keys of its own: pictures of three packets.
type testCamera struct {
	t         *testing.T
	pipe      *MediaPipeline
	device    types.JID
	ssrc      uint32
	seq       uint16
	ts        uint32
	srtcpKeys srtp.E2eSrtpKeys
	extension *rtp.VideoRtpExtension // of its packets, nil: none
}

func newTestCamera(t *testing.T, self, device types.JID, slot uint32) *testCamera {
	t.Helper()
	id := rtp.FormatE2ESrtpParticipantID(device.String())
	ssrc, err := rtp.DeriveWasmParticipantSsrc("CID", id, slot)
	if err != nil {
		t.Fatal(err)
	}
	pipe, err := NewMediaPipeline(iota32(), device.String(), self.String(), ssrc, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := srtp.DeriveE2eSRTCPKeysFromRaw(iota32(), id)
	if err != nil {
		t.Fatal(err)
	}
	return &testCamera{t: t, pipe: pipe, device: device, ssrc: ssrc, srtcpKeys: keys}
}

// picture is the next picture's packets, of payload type pt.
func (c *testCamera) picture(pt uint8, idr bool) (packets [][]byte) {
	c.t.Helper()
	nal := byte(0x41)
	if idr {
		nal = 0x65
	}
	c.ts += 6000
	for i, bounds := range []byte{0x80, 0, 0x40} {
		c.seq++
		packet, err := c.pipe.ProtectRTP(&rtp.RtpHeader{
			PayloadType: pt, SequenceNumber: c.seq, Timestamp: c.ts, Ssrc: c.ssrc, Marker: i == 2,
			VideoExtension: c.extension,
		}, []byte{nal&0xe0 | 28, nal&0x1f | bounds, 0xaa, byte(c.seq)})
		if err != nil {
			c.t.Fatal(err)
		}
		packets = append(packets, packet)
	}
	return packets
}

// pli is the member's key frame request for the stream mediaSSRC.
func (c *testCamera) pli(mediaSSRC uint32) []byte {
	c.t.Helper()
	sender := &mediaSrtcpSender{keys: c.srtcpKeys, ssrc: c.ssrc, profile: true, index: 1}
	packet, err := sender.pictureLossIndication(mediaSSRC)
	if err != nil {
		c.t.Fatal(err)
	}
	return packet
}

// groupVideoTest is a running group call with two other members, A and B.
type groupVideoTest struct {
	*moveTest
	ch       *fakeRelayChannel
	a, b     *testCamera
	ours     uint32 // our camera's SSRC
	log      *syncBuffer
	pictures chan ParticipantVideoFrame
	keyframe chan bool // our source is asked for one; whether our video waits for it
}

func newGroupVideoTest(t *testing.T) *groupVideoTest {
	gt := &groupVideoTest{moveTest: newMoveTest(t), log: &syncBuffer{},
		pictures: make(chan ParticipantVideoFrame, 256), keyframe: make(chan bool, 64)}
	gt.eng.c.log = zerolog.New(gt.log).Level(zerolog.InfoLevel)
	gt.eng.calls["CID"].localVideo = true
	gt.call.OnParticipantVideoFrame(func(f ParticipantVideoFrame) { gt.pictures <- f })
	gt.call.OnVideoKeyframeRequest(func() { gt.keyframe <- gt.call.VideoWaitsForKeyframe() })
	gt.ch = gt.start()
	other := mediaTestJID("333", 7)
	gt.a, gt.b = newTestCamera(t, gt.self, gt.member, rtp.VideoSlotWord), newTestCamera(t, gt.self, other, rtp.VideoSlotWord)
	gt.ours = newTestCamera(t, gt.member, gt.self, rtp.VideoSlotWord).ssrc
	gt.members(2, gt.member, other)
	return gt
}

// members commits a roster of us and the devices, with PIDs from 2.
func (gt *groupVideoTest) members(tx uint32, devices ...types.JID) {
	gt.Helper()
	update := groupCallUpdate{CallID: "CID", CallCreator: gt.self.ToNonAD(), TransactionID: tx}
	for i, device := range append([]types.JID{gt.self}, devices...) {
		update.Participants = append(update.Participants, groupCallParticipant{JID: device.ToNonAD(), State: "connected",
			Devices: []groupCallDevice{{JID: device, PID: uint32(i + 1), HasPID: true}}})
	}
	if !gt.eng.applyGroupUpdate(update) {
		gt.Fatal("the roster was not applied")
	}
	for range 200 { // the media loop takes it over by itself
		if gt.log.count(fmt.Sprintf(`"transaction_id":%d,`, tx), "applied group media receive roster") == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	gt.Fatal("the media loop did not take the roster")
}

func (gt *groupVideoTest) receive(packets ...[]byte) {
	for _, packet := range packets {
		gt.ch.toUs <- packet
	}
}

// sent collects for a while what we send: our video packets, and our decrypted SRTCP.
func (gt *groupVideoTest) sent(wait time.Duration) (video, control [][]byte) {
	gt.Helper()
	member := gt.memberSide()
	for end := time.After(wait); ; {
		select {
		case packet := <-gt.ch.sent:
			switch relay.ClassifyRelayPacket(packet) {
			case relay.RelayPacketRtp:
				if h, _ := rtp.ParseRtpHeader(packet); h.PayloadType == rtp.RtpPayloadTypeH264 {
					video = append(video, packet)
				}
			case relay.RelayPacketRtcp:
				from, _ := rtp.ParseRtcpSenderSsrc(packet)
				if plain, _, ok := member.UnprotectSRTCP(from, packet); ok {
					control = append(control, plain)
				}
			}
		case <-end:
			return video, control
		}
	}
}

// shown counts the pictures so far, per device.
func (gt *groupVideoTest) shown() map[types.JID]int {
	n := map[types.JID]int{}
	for len(gt.pictures) > 0 {
		n[(<-gt.pictures).Device]++
	}
	return n
}

// A member's lost packet: their pictures stop until an IDR, and we ask them for it again and
// again, as a request can get lost too. The other member's go on and are not asked.
func TestMemberKeyframeRequestIsRepeated(t *testing.T) {
	gt := newGroupVideoTest(t)
	gt.receive(gt.a.picture(97, true)...)
	gt.receive(gt.b.picture(97, true)...)
	gt.sent(100 * time.Millisecond)
	gt.shown()
	gt.receive(gt.a.picture(97, false)[1:]...)
	asked := map[uint32]int{}
	for range 10 {
		gt.receive(gt.a.picture(97, false)...)
		gt.receive(gt.b.picture(97, false)...)
		_, control := gt.sent(100 * time.Millisecond)
		for _, plain := range control {
			for _, c := range []*testCamera{gt.a, gt.b} {
				if rtp.RtcpRequestsKeyframe(plain, c.ssrc) {
					asked[c.ssrc]++
				}
			}
		}
	}
	if n := asked[gt.a.ssrc]; n < 3 || n > 4 || asked[gt.b.ssrc] != 0 {
		t.Errorf("in 1 s asked the damaged camera %d times and the other %d times, want about 3 and 0", n, asked[gt.b.ssrc])
	}
	if n := gt.shown(); n[gt.a.device] != 0 || n[gt.b.device] != 10 {
		t.Errorf("%d and %d pictures after the loss, want 0 and 10", n[gt.a.device], n[gt.b.device])
	}
	gt.receive(gt.a.picture(97, true)...)
	gt.receive(gt.a.picture(97, false)...)
	gt.sent(50 * time.Millisecond)
	if n := gt.shown()[gt.a.device]; n != 2 {
		t.Errorf("%d of 2 pictures from the IDR on", n)
	}
}

// The phone is turned, and the last packet of the picture before comes after the whole key
// frame that shows it: each picture has the orientation it was sent with.
func TestOrientationOfReorderedPictures(t *testing.T) {
	gt := newGroupVideoTest(t)
	turned := func(orientation uint8, idr bool) [][]byte {
		gt.a.extension = &rtp.VideoRtpExtension{MediaFrameInfo: orientation}
		return gt.a.picture(97, idr)
	}
	first, before, key := turned(0, true), turned(0, false), turned(1, true)
	gt.receive(first...)
	gt.receive(before[0], before[1])
	gt.receive(key...)
	gt.receive(before[2])
	gt.receive(turned(1, false)...)
	for i, want := range []int{0, 0, 1, 1} {
		select {
		case f := <-gt.pictures:
			if f.Orientation != want {
				t.Errorf("picture %d has orientation %d, want %d", i, f.Orientation, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("picture %d did not come", i)
		}
	}
}

// Without a picture of ours the members still get our reports on theirs, as Receiver
// Reports; with one, as Sender Reports.
func TestVideoReportsWithoutOurCamera(t *testing.T) {
	gt := newGroupVideoTest(t)
	reports := func(kind uint8) map[uint32]int {
		gt.Helper()
		var control [][]byte
		for range 5 { // two ticks: a new member's stream counts from the first one on
			gt.receive(gt.a.picture(97, true)...)
			gt.receive(gt.b.picture(97, true)...)
			_, more := gt.sent(700 * time.Millisecond)
			control = append(control, more...)
		}
		about := map[uint32]int{}
		for _, plain := range control {
			if from, _ := rtp.ParseRtcpSenderSsrc(plain); from == gt.ours {
				if plain[1] != kind {
					gt.Fatalf("a report of type %d, want %d", plain[1], kind)
				}
				head := map[uint8]int{rtp.RtcpPtRr: 8, rtp.RtcpPtSr: 28}[kind]
				if plain[0]&0x1f != 1 || len(plain) < head+24 {
					gt.Fatalf("a report of %d bytes with %d blocks", len(plain), plain[0]&0x1f)
				}
				about[binary.BigEndian.Uint32(plain[head:])]++
			}
		}
		return about
	}
	if n := reports(rtp.RtcpPtRr); n[gt.a.ssrc] == 0 || n[gt.b.ssrc] == 0 || len(n) != 2 {
		t.Errorf("reports with our camera off: %v, want both cameras (%d, %d)", n, gt.a.ssrc, gt.b.ssrc)
	}
	_ = gt.call.SendVideo(testIDR)
	if n := reports(rtp.RtcpPtSr); n[gt.a.ssrc] == 0 || n[gt.b.ssrc] == 0 {
		t.Errorf("reports with our camera on: %v", n)
	}
}

// A 1:1 call stays without them also after its roster, which makes it a group call by name only.
func TestNoVideoReportsInDirectCall(t *testing.T) {
	gt := newGroupVideoTest(t)
	gt.eng.mu.Lock()
	gt.eng.calls["CID"].group = false
	gt.eng.mu.Unlock()
	gt.members(3, gt.member)
	if gt.eng.multiParty("CID") {
		t.Fatal("the call has more than one member")
	}
	for range 5 { // two ticks, as above
		gt.receive(gt.a.picture(97, true)...)
		_, control := gt.sent(700 * time.Millisecond)
		for _, plain := range control {
			if from, _ := rtp.ParseRtcpSenderSsrc(plain); from == gt.ours {
				t.Fatalf("a packet of type %d from our camera, which is off", plain[1])
			}
		}
	}
	if gt.shown()[gt.a.device] != 5 {
		t.Error("the peer's camera did not arrive")
	}
}

// One member's key frame request reaches our source and stops nothing: the others can
// decode what comes until the IDR.
func TestMemberPLIKeepsOurVideo(t *testing.T) {
	gt := newGroupVideoTest(t)
	_ = gt.call.SendVideo(testIDR)
	gt.sent(audienceSettle + 300*time.Millisecond)
	for len(gt.keyframe) > 0 {
		<-gt.keyframe
	}
	gt.receive(gt.a.pli(gt.ours))
	select {
	case waits := <-gt.keyframe:
		if waits {
			t.Error("our video waits for the key frame a member asked for")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("our source was not asked")
	}
	for range 5 {
		_ = gt.call.SendVideo(testP)
	}
	if video, _ := gt.sent(300 * time.Millisecond); len(video) != 5 {
		t.Errorf("%d of 5 pictures went out before the IDR", len(video))
	}
}

// Whoever joins gets a key frame, and so does everybody after a new key: one, once their
// devices can use it. A roster without anybody new asks for none.
func TestKeyframeForWhoJoins(t *testing.T) {
	gt := newGroupVideoTest(t)
	_ = gt.call.SendVideo(testIDR)
	gt.sent(audienceSettle + 300*time.Millisecond)
	for len(gt.keyframe) > 0 {
		<-gt.keyframe
	}
	asked := func(what string, want int) {
		gt.Helper()
		gt.sent(audienceSettle + 300*time.Millisecond)
		if len(gt.keyframe) != want {
			gt.Errorf("%s: our source was asked %d times, want %d", what, len(gt.keyframe), want)
		}
		for len(gt.keyframe) > 0 {
			if <-gt.keyframe {
				gt.Errorf("%s: our video stops until the key frame", what)
			}
		}
	}
	third, fourth := mediaTestJID("444", 0), mediaTestJID("555", 0)
	newKey := func(tx uint32) {
		gt.Helper()
		key := iota32()
		key[0] = byte(tx)
		if err := gt.eng.installGroupEpoch("CID", tx, key, GroupKeyOurs); err != nil {
			gt.Fatal(err)
		}
	}
	gt.members(3, gt.member, gt.b.device)
	asked("the same members", 0)
	gt.members(4, gt.member, gt.b.device, third)
	asked("a third", 1)
	newKey(4)
	asked("a new key", 1)
	gt.members(5, gt.member, gt.b.device, third, fourth)
	newKey(5)
	asked("a fourth with a new key", 1)
	gt.members(6, gt.member, gt.b.device)
	asked("they left", 0)
}

// A camera we cannot read says so once for each person and reason, and not for the FEC
// beside every camera.
func TestUnreadableCameraIsLogged(t *testing.T) {
	gt := newGroupVideoTest(t)
	stranger := newTestCamera(t, gt.self, mediaTestJID("999", 0), rtp.VideoSlotWord)
	second := newTestCamera(t, gt.self, gt.b.device, 7)
	broken := *gt.b
	for range 2 * streamFaultPackets / 3 {
		gt.receive(gt.a.picture(98, true)...)
		gt.receive(gt.a.picture(rtp.RtpPayloadTypeVideoFEC, true)...)
		gt.receive(second.picture(97, true)...)
		gt.receive(stranger.picture(97, true)...)
		for _, packet := range broken.picture(97, true) {
			packet[len(packet)-1] ^= 1
			gt.receive(packet)
		}
	}
	gt.sent(100 * time.Millisecond)
	const said = "a stream cannot be read"
	for _, parts := range [][]string{
		{`"payload_type":98`, "unknown payload type", `"pid":2`},
		{"not the camera's first stream", `"pid":3`, `"stream":6`},
		{"authentication failed", `"pid":3`, `"stream":3`},
		{"unknown stream", `"pid":0`},
	} {
		if n := gt.log.count(append(parts, said)...); n != 1 {
			t.Errorf("%d lines with %q, want 1", n, parts)
		}
	}
	if n := gt.log.count(said); n != 4 {
		t.Errorf("%d lines in all, want 4", n)
	}
}

func TestStreamFaults(t *testing.T) {
	f, now, one := streamFaults{}, time.Unix(1000, 0), streamFault{ssrc: 1, why: "x"}
	for i := 1; i <= 100; i++ {
		if n, report := f.add(now, one); n != i || report != (i == streamFaultPackets) {
			t.Fatalf("packet %d: %d, report %t", i, n, report)
		}
	}
	if _, report := f.add(now.Add(streamFaultGap), one); !report {
		t.Error("not reported again after the gap")
	}
	if n, _ := f.add(now, streamFault{ssrc: 2, why: "x"}); n != 1 {
		t.Error("two streams share a count")
	}
}

func TestKeyframeWait(t *testing.T) {
	var w keyframeWait
	start := time.Unix(1000, 0)
	at := func(after time.Duration, withheld, asked, want bool, requests int) {
		t.Helper()
		still, n, report := w.after(start.Add(after), withheld, asked)
		if report != want || report && (still != after || n != requests) {
			t.Errorf("after %v: %v, %d requests, report %t; want %t with %d", after, still, n, report, want, requests)
		}
	}
	at(0, false, false, false, 0)
	at(0, true, true, false, 0)
	at(time.Second, false, false, false, 0) // a short one is nobody's concern
	at(0, true, true, false, 0)
	at(time.Second, true, true, false, 0)
	at(stillPicture, true, false, true, 2)
	at(2*stillPicture, true, true, false, 0)
	at(3*stillPicture, false, false, true, 3)
	at(4*stillPicture, false, false, false, 0)
}

// A video stanza names the device it came from; from the call itself, its participant or
// nobody.
func TestVideoStateNamesItsSender(t *testing.T) {
	member, call := mediaTestJID("222", 3), types.NewJID("CID", "call")
	for _, tc := range []struct {
		attrs waBinary.Attrs
		want  types.JID
	}{
		{waBinary.Attrs{"from": member}, member},
		{waBinary.Attrs{"from": call, "participant": member}, member},
		{waBinary.Attrs{"from": call}, types.EmptyJID},
		{waBinary.Attrs{}, types.EmptyJID},
	} {
		eng, c := testEngineWithOutgoingCall()
		eng.calls[c.ID()].group = true
		var got *VideoState
		c.OnVideoState(func(s VideoState) { got = &s })
		node := videoStateNode(signaling.VideoStateStopped)
		node.Attrs["device_orientation"] = "2"
		eng.onCallRaw(&waBinary.Node{Tag: "call", Attrs: tc.attrs, Content: []waBinary.Node{*node}})
		if got == nil || got.Sender != tc.want || got.Raw != signaling.VideoStateStopped || got.Orientation != 2 {
			t.Errorf("%v: got %+v, want the sender %v", tc.attrs, got, tc.want)
		}
	}
}
