package meowcaller

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func testEngineWithGroupCall(media string) (*engine, *Call, *[]waBinary.Node) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls["CID"]
	m.group = true
	m.from = types.NewJID("CID", "call")
	m.localVideo = false
	m.groupUpdate = &groupCallUpdate{CallID: "CID", Media: media}
	m.videoTx = &videoSender{}
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	return eng, call, &sent
}

func TestGroupStartVideoAnnouncesEnabledWithoutUpgradeHandshake(t *testing.T) {
	eng, call, sent := testEngineWithGroupCall("video")
	if err := call.StartVideo(); err != nil {
		t.Fatalf("StartVideo: %v", err)
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d stanzas, want 1", len(*sent))
	}
	video := (*sent)[0].GetChildren()[0]
	if video.AttrGetter().Int("state") != signaling.VideoStateEnabled {
		t.Fatalf("group StartVideo sent state %v, want %d (enabled), not an upgrade request", video.Attrs["state"], signaling.VideoStateEnabled)
	}
	if to := (*sent)[0].AttrGetter().JID("to"); to.Server != "call" {
		t.Fatalf("group video state to %v, want the call JID", to)
	}
	if active, gated := senderVideoState(eng.calls["CID"].videoTx); !active || gated {
		t.Fatalf("group sender active:%v gated:%v, want active and ungated", active, gated)
	}
	if !call.IsSendingVideo() {
		t.Fatal("call not marked as sending video")
	}
}

func TestAudioGroupStartVideoIsRefused(t *testing.T) {
	_, call, sent := testEngineWithGroupCall("audio")
	if err := call.StartVideo(); err == nil {
		t.Fatal("StartVideo in an audio group succeeded")
	}
	if len(*sent) != 0 {
		t.Fatalf("audio group StartVideo sent %d stanzas", len(*sent))
	}
}

// told is what a stanza of ours says: "mute 0", "video 1 orientation 0".
func told(node waBinary.Node) string {
	child := node.GetChildren()[0]
	ag := child.AttrGetter()
	if child.Tag == "mute_v2" {
		return "mute " + ag.String("mute-state")
	}
	s := child.Tag + " " + ag.OptionalString("state")
	if o := ag.OptionalString("device_orientation"); o != "" {
		s += " orientation " + o
	}
	return s
}

// In a video group call everyone who joins, and everyone after a new key, hears once how our
// microphone and camera are by then; in a voice group call only the microphone.
func TestOurStateIsRepeatedForWhoJoins(t *testing.T) {
	gt := newGroupVideoTest(t)
	media := func(kind string) {
		gt.eng.mu.Lock()
		gt.eng.calls["CID"].groupUpdate.Media = kind
		gt.eng.mu.Unlock()
	}
	heard := func(what string, want ...string) {
		t.Helper()
		gt.sent(audienceSettle + 300*time.Millisecond)
		var got []string
		for len(gt.nodes) > 0 {
			got = append(got, told(<-gt.nodes))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: we said %q, want %q", what, got, want)
		}
	}
	third := mediaTestJID("444", 0)
	media("video")
	heard("the first two, before any picture of ours", "mute 0")
	newKey := func(tx uint32) {
		t.Helper()
		key := iota32()
		key[0] = byte(tx)
		if err := gt.eng.installGroupEpoch("CID", tx, key, GroupKeyOurs); err != nil {
			t.Fatal(err)
		}
	}
	if err := gt.call.SendVideo(testIDR); err != nil {
		t.Fatal(err)
	}
	newKey(2)
	heard("a new key, our camera sends", "mute 0", "video 1 orientation 0")

	gt.members(3, gt.member, gt.b.device, third)
	media("video")
	if err := gt.call.StopVideo(); err != nil {
		t.Fatal(err)
	}
	if err := gt.call.SetMuted(true); err != nil {
		t.Fatal(err)
	}
	heard("a third, and both turned off meanwhile", "video 6 orientation 0", "mute 1", "mute 1", "video 6 orientation 0")

	gt.members(4, gt.member, gt.b.device)
	media("video")
	heard("a roster without anybody new")
	newKey(4)
	heard("a new key", "mute 1", "video 6 orientation 0")

	gt.members(5, gt.member, gt.b.device, third)
	media("audio")
	heard("a voice group call", "mute 1")
}

// The orientation we set holds: what announces our camera later names it too, in a group call
// and in a 1:1 call, also the answer to a peer's upgrade accept.
func TestOurOrientationHolds(t *testing.T) {
	for _, group := range []bool{true, false} {
		eng, call, sent := testEngineWithGroupCall("video")
		m := eng.calls["CID"]
		if !group {
			m.group, m.groupUpdate = false, nil
		}
		m.localVideo = true
		if err := call.SetVideoOrientation(2); err != nil {
			t.Fatal(err)
		}
		want := []string{"video 1 orientation 2"}
		if group {
			eng.repeatOurState("CID", call)
			want = append(want, "mute 0", "video 1 orientation 2")
		} else {
			eng.onVideoStanza(videoStateNode(signaling.VideoStateUpgradeAccept), types.EmptyJID)
			want = append(want, "video 1 orientation 2")
		}
		if err := call.SetVideoEnabled(true); err != nil {
			t.Fatal(err)
		}
		if err := call.SetVideoOrientation(0); err != nil {
			t.Fatal(err)
		}
		if err := call.SetVideoEnabled(true); err != nil {
			t.Fatal(err)
		}
		want = append(want, "video 1 orientation 2", "video 1 orientation 0", "video 1 orientation 0")
		var said []string
		for _, n := range *sent {
			said = append(said, told(n))
		}
		if !slices.Equal(said, want) {
			t.Errorf("group %v: we said %q, want %q", group, said, want)
		}
	}
}

// A new orientation waits for its turn, as every other change of our camera does.
func TestOurOrientationTakesTurns(t *testing.T) {
	eng, call, sent := testEngineWithGroupCall("video")
	eng.calls["CID"].localVideo = true
	call.stateSendMu.Lock()
	done := make(chan error, 1)
	go func() { done <- call.SetVideoOrientation(1) }()
	select {
	case <-done:
		t.Error("sent while another state was being sent")
	case <-time.After(50 * time.Millisecond):
	}
	call.stateSendMu.Unlock()
	if !t.Failed() {
		if err := <-done; err != nil || len(*sent) != 1 {
			t.Errorf("error %v, %d stanzas", err, len(*sent))
		}
	}
}

// A repeat that is being sent cannot overtake a change that follows it.
func TestOurChangeAfterARepeatLandsLast(t *testing.T) {
	eng, call, _ := testEngineWithGroupCall("video")
	eng.calls["CID"].localVideo, eng.calls["CID"].cameraAnnounced = true, true
	var said []string // under stateSendMu
	sending, release := make(chan struct{}), make(chan struct{})
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		if len(said) == 0 {
			close(sending)
			<-release
		}
		said = append(said, told(node))
		return nil
	}
	repeated, stopped := make(chan struct{}), make(chan error, 1)
	go func() { eng.repeatOurState("CID", call); close(repeated) }()
	<-sending
	go func() { stopped <- call.StopVideo() }()
	time.Sleep(50 * time.Millisecond)
	close(release)
	<-repeated
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if want := []string{"mute 0", "video 1 orientation 0", "video 6 orientation 0"}; !slices.Equal(said, want) {
		t.Errorf("we said %q, want %q", said, want)
	}
}

// A 1:1 call repeats nothing, and its camera-on stays as it was: without an orientation.
func TestDirectCallRepeatsNothing(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var said []string
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error { said = append(said, told(node)); return nil }
	eng.repeatOurState(call.ID(), call)
	if err := call.SetVideoEnabled(true); err != nil {
		t.Fatal(err)
	}
	if want := []string{"video 1"}; !slices.Equal(said, want) {
		t.Errorf("we said %q, want %q", said, want)
	}
}
