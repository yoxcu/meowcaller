package meowcaller

import (
	"slices"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/whatsmeow/types"
)

// cameraOn is a camera of from's on a stream with this SSRC.
func cameraOn(t *testing.T, from *testCamera, self types.JID, ssrc, ts uint32) *testCamera {
	c := newTestCamera(t, self, from.device, rtp.VideoSlotWord)
	c.ssrc, c.ts = ssrc, ts
	return c
}

// A member's camera moves to a stream with a random SSRC, as WhatsApp Web's did live, and back:
// its pictures go on, from a key frame each time, with even timestamps.
func TestCameraMovesToAnotherStream(t *testing.T) {
	gt := newGroupVideoTest(t)
	show := func(what string, camera *testCamera, idr bool, want int) []ParticipantVideoFrame {
		gt.Helper()
		gt.receive(camera.picture(97, idr)...)
		time.Sleep(60 * time.Millisecond)
		var got []ParticipantVideoFrame
		for len(gt.pictures) > 0 {
			got = append(got, <-gt.pictures)
		}
		if len(got) != want {
			gt.Fatalf("%s: %d pictures, want %d", what, len(got), want)
		}
		for _, f := range got {
			if f.Device != camera.device || f.SSRC != camera.ssrc {
				gt.Fatalf("%s: a picture of %s on %d", what, f.Device, f.SSRC)
			}
		}
		return got
	}
	second := cameraOn(t, gt.a, gt.self, 0xdecafbad, 0xffff0000)
	show("the first stream", gt.a, true, 1)
	last := show("the first stream", gt.a, false, 1)
	next := func(got []ParticipantVideoFrame) {
		gt.Helper()
		if step := int32(got[0].RTPTimestamp - last[0].RTPTimestamp); step < 90 || step > 90*2000 {
			gt.Errorf("the timestamp goes on by %d", step)
		}
		last = got
	}
	gt.sent(0)
	show("the second stream without a key frame", second, false, 0)
	_, control := gt.sent(200 * time.Millisecond)
	if !slices.ContainsFunc(control, func(p []byte) bool { return rtp.RtcpRequestsKeyframe(p, second.ssrc) }) {
		t.Error("the second stream is not asked for a key frame")
	}
	next(show("the second stream", second, true, 1))
	show("the older stream beside it", gt.a, true, 0)
	next(show("the second stream", second, false, 1))
	show("another member", gt.b, true, 1)
	time.Sleep(cameraPause)
	next(show("back on the first stream", gt.a, true, 1))
	next(show("the first stream", gt.a, false, 1))
	show("a rest of the second stream", second, false, 0)
}

// Nobody's stream is tried a few times only, until the key changes; a member's goes with them.
func TestStreamsAreAdoptedWithinBounds(t *testing.T) {
	self, member := mediaTestJID("111", 14), mediaTestJID("222", 0)
	r, err := newParticipantReceiveRegistry("CID", iota32(), self.String(), member.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	roster := func(tx uint32, devices ...types.JID) {
		t.Helper()
		update := groupCallUpdate{CallID: "CID", TransactionID: tx}
		for i, d := range devices {
			update.Participants = append(update.Participants, groupCallParticipant{JID: d.ToNonAD(), State: "connected",
				Devices: []groupCallDevice{{JID: d, PID: uint32(i + 2), HasPID: true}}})
		}
		if err := r.ApplyGroupUpdate(update); err != nil {
			t.Fatal(err)
		}
	}
	other := mediaTestJID("333", 7)
	roster(1, member, other)
	camera := cameraOn(t, &testCamera{device: other}, self, 77, 0)
	read := func(packet []byte, multiParty bool) bool {
		_, ok := r.UnprotectVideo(packet, multiParty)
		return ok
	}
	if read(camera.picture(97, true)[0], false) || len(r.strangers) != 0 {
		t.Error("a 1:1 call takes an unknown stream")
	}
	broken := camera.picture(97, true)[0]
	broken[len(broken)-1] ^= 1
	for range 3 * strangerTries {
		read(broken, true)
	}
	if r.strangers[77] != strangerTries || read(camera.picture(97, true)[0], true) {
		t.Errorf("tried %d times, want %d and no more", r.strangers[77], strangerTries)
	}
	if err := r.ApplyGroupRawEpoch(1, iota32()); err != nil {
		t.Fatal(err)
	}
	rawCamera := camera
	if err := rawCamera.pipe.RekeySendFromRaw(iota32(), other.String()); err != nil {
		t.Fatal(err)
	}
	if !read(rawCamera.picture(97, true)[0], true) {
		t.Fatal("not read after a new key")
	}
	if pid, stream := r.streamOwner(77); pid != 3 || stream != -1 {
		t.Errorf("the owner is %d, stream %d", pid, stream)
	}
	if !slices.Contains(r.ActiveVideoSSRCs(), 77) {
		t.Error("the stream gets no reports of ours")
	}
	for ssrc := uint32(100); ssrc < 100+2*strangersMax; ssrc++ {
		packet := slices.Clone(broken)
		packet[8], packet[9], packet[10], packet[11] = 0, 0, 0, byte(ssrc)
		read(packet, true)
	}
	if len(r.strangers) > strangersMax {
		t.Errorf("%d strangers are counted", len(r.strangers))
	}
	for ssrc := uint32(1000); ssrc < 1000+2*adoptedMax; ssrc++ {
		r.strangers = map[uint32]int{}
		c := cameraOn(t, &testCamera{device: other}, self, ssrc, 0)
		_ = c.pipe.RekeySendFromRaw(iota32(), other.String())
		if !read(c.picture(97, true)[0], true) {
			t.Fatalf("stream %d is not read", ssrc)
		}
	}
	if len(r.adopted) != adoptedMax {
		t.Errorf("%d streams adopted, want %d", len(r.adopted), adoptedMax)
	}
	roster(2, member)
	if len(r.adopted) != 0 || len(r.strangers) != 0 {
		t.Error("the streams of who left are kept")
	}
}
