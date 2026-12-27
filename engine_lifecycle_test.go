package meowcaller

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type lifecycleAudioSource struct {
	closeCount int
}

func (s *lifecycleAudioSource) ReadFrame() ([]float32, error) {
	return nil, errors.New("unused")
}

func (s *lifecycleAudioSource) Close() error {
	s.closeCount++
	return nil
}

type lifecycleAudioSink struct {
	closeCount int
}

func (s *lifecycleAudioSink) WriteFrame([]float32) error {
	return nil
}

func (s *lifecycleAudioSink) Close() error {
	s.closeCount++
	return nil
}

func testEngineWithOutgoingCall() (*engine, *Call) {
	c := &Client{}
	c.eng = newEngine(c)
	call := &Call{eng: c.eng, id: "CID", peer: peerJID(), phase: CallPhaseCalling}
	c.eng.calls["CID"] = &engineCall{
		call:        call,
		direction:   CallDirectionOutgoing,
		from:        peerJID(),
		creator:     creatorJID(),
		localVideo:  true,
		remoteVideo: true,
	}
	return c.eng, call
}

func videoStateNode(state int) *waBinary.Node {
	return &waBinary.Node{Tag: "video", Attrs: waBinary.Attrs{
		"call-id": "CID", "state": strconv.Itoa(state),
	}}
}

func senderVideoState(sender *videoSender) (active, gated bool) {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	return sender.active, sender.sendGated
}

func TestCallVideoUpgradeGatesUntilPeerAcceptAndCanStop(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.localVideo = false
	m.videoTx = &videoSender{}
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}

	if err := call.StartVideo(); err != nil {
		t.Fatalf("StartVideo: %v", err)
	}
	if len(sent) != 1 || sent[0].GetChildren()[0].AttrGetter().Int("state") != signaling.VideoStateUpgradeRequestV2 {
		t.Fatalf("StartVideo sent %#v, want one state=11 stanza", sent)
	}
	if orientation, ok := sent[0].GetChildren()[0].Attrs["device_orientation"]; !ok || orientation != "0" {
		t.Fatalf("StartVideo orientation = %v, want explicit 0", orientation)
	}
	if active, gated := senderVideoState(m.videoTx); !active || !gated {
		t.Fatalf("upgrade sender state = active:%v gated:%v, want true,true", active, gated)
	}

	eng.onVideoStanza(videoStateNode(signaling.VideoStateUpgradeAccept), types.EmptyJID)
	if len(sent) != 2 || sent[1].GetChildren()[0].AttrGetter().Int("state") != signaling.VideoStateEnabled {
		t.Fatalf("peer acceptance sent %#v, want state=1 announcement after state=4", sent)
	}
	if orientation, ok := sent[1].GetChildren()[0].Attrs["device_orientation"]; !ok || orientation != "0" {
		t.Fatalf("enabled announcement orientation = %v, want explicit 0", orientation)
	}
	if active, gated := senderVideoState(m.videoTx); !active || gated {
		t.Fatalf("accepted sender state = active:%v gated:%v, want true,false", active, gated)
	}

	if err := call.StopVideo(); err != nil {
		t.Fatalf("StopVideo: %v", err)
	}
	if len(sent) != 3 || sent[2].GetChildren()[0].AttrGetter().Int("state") != signaling.VideoStateStopped {
		t.Fatalf("StopVideo sent %#v, want trailing state=6 stanza", sent)
	}
	if active, _ := senderVideoState(m.videoTx); active {
		t.Fatal("video sender remained active after StopVideo")
	}
	if call.IsSendingVideo() {
		t.Fatal("call remained marked as sending video after StopVideo")
	}
	if !call.IsReceivingVideo() || !call.IsVideo() {
		t.Fatal("stopping local video also stopped the peer video flow")
	}
}

func TestSetVideoEnabledOnlyTogglesLocalFlow(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.videoTx = &videoSender{active: true}
	var states []int
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		states = append(states, node.GetChildren()[0].AttrGetter().Int("state"))
		return nil
	}

	if err := call.SetVideoEnabled(false); err != nil {
		t.Fatalf("SetVideoEnabled(false): %v", err)
	}
	if active, _ := senderVideoState(m.videoTx); active {
		t.Fatal("disabling local video left sender active")
	}
	if call.IsSendingVideo() || !call.IsReceivingVideo() {
		t.Fatalf("disabled state = send:%v receive:%v, want false,true", call.IsSendingVideo(), call.IsReceivingVideo())
	}

	if err := call.SetVideoEnabled(true); err != nil {
		t.Fatalf("SetVideoEnabled(true): %v", err)
	}
	if active, gated := senderVideoState(m.videoTx); !active || gated {
		t.Fatalf("enabled sender state = active:%v gated:%v, want true,false", active, gated)
	}
	if !call.IsSendingVideo() || !call.IsReceivingVideo() {
		t.Fatalf("enabled state = send:%v receive:%v, want true,true", call.IsSendingVideo(), call.IsReceivingVideo())
	}
	if len(states) != 2 || states[0] != signaling.VideoStateDisabled || states[1] != signaling.VideoStateEnabled {
		t.Fatalf("toggle states = %v, want [0 1]", states)
	}
}

func TestCallAcceptVideoPreservesDisabledLocalFlow(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.localVideo = false
	m.peerVideoUpgrade = true
	m.videoTx = &videoSender{}
	var states []int
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		states = append(states, node.GetChildren()[0].AttrGetter().Int("state"))
		return nil
	}

	if err := call.AcceptVideo(); err != nil {
		t.Fatalf("AcceptVideo: %v", err)
	}
	if len(states) != 2 || states[0] != signaling.VideoStateStopped || states[1] != signaling.VideoStateUpgradeAccept {
		t.Fatalf("AcceptVideo states = %v, want [6 4]", states)
	}
	if active, gated := senderVideoState(m.videoTx); active || gated {
		t.Fatalf("accepted sender state = active:%v gated:%v, want false,false", active, gated)
	}
	if call.IsSendingVideo() {
		t.Fatal("accepting peer video enabled the local sender")
	}
}

func TestCallAcceptVideoPreservesEnabledLocalFlow(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.peerVideoUpgrade = true
	m.videoTx = &videoSender{active: true}
	var states []int
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		states = append(states, node.GetChildren()[0].AttrGetter().Int("state"))
		return nil
	}

	if err := call.AcceptVideo(); err != nil {
		t.Fatalf("AcceptVideo: %v", err)
	}
	if len(states) != 1 || states[0] != signaling.VideoStateUpgradeAccept {
		t.Fatalf("AcceptVideo states = %v, want [4]", states)
	}
	if active, gated := senderVideoState(m.videoTx); !active || gated {
		t.Fatalf("accepted sender state = active:%v gated:%v, want true,false", active, gated)
	}
}

func TestInboundVideoStopOnlyDisablesRemoteFlow(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.videoTx = &videoSender{active: true}
	var got VideoState
	call.OnVideoState(func(state VideoState) { got = state })

	eng.onVideoStanza(videoStateNode(signaling.VideoStateStopped), types.EmptyJID)

	if got.Raw != signaling.VideoStateStopped {
		t.Fatalf("video callback state = %d, want 6", got.Raw)
	}
	if active, _ := senderVideoState(m.videoTx); !active {
		t.Fatal("peer stopping video disabled the local sender")
	}
	if !call.IsSendingVideo() || call.IsReceivingVideo() || !call.IsVideo() {
		t.Fatalf("directional state after peer stop = send:%v receive:%v any:%v, want true,false,true",
			call.IsSendingVideo(), call.IsReceivingVideo(), call.IsVideo())
	}
}

func TestInboundVideoStateOrientation(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	eng.calls[call.ID()].videoTx = &videoSender{}
	var got VideoState
	call.OnVideoState(func(state VideoState) { got = state })

	for _, tc := range []struct {
		attr string // "" = no device_orientation attribute
		want int
	}{{"1", 1}, {"", -1}, {"0", 0}, {"x", -1}} {
		node := videoStateNode(signaling.VideoStateDisabled)
		if tc.attr != "" {
			node.Attrs["device_orientation"] = tc.attr
		}
		eng.onVideoStanza(node, types.EmptyJID)
		if got.Orientation != tc.want {
			t.Errorf("device_orientation %q: Orientation = %d, want %d", tc.attr, got.Orientation, tc.want)
		}
	}
}

func TestInboundVideoEnabledDoesNotRestartLocalFlow(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.localVideo = false
	m.remoteVideo = false
	m.videoTx = &videoSender{}

	eng.onVideoStanza(videoStateNode(signaling.VideoStateEnabled), types.EmptyJID)

	if active, _ := senderVideoState(m.videoTx); active {
		t.Fatal("peer enabling video restarted the local sender")
	}
	if call.IsSendingVideo() || !call.IsReceivingVideo() {
		t.Fatalf("directional state after peer enable = send:%v receive:%v, want false,true",
			call.IsSendingVideo(), call.IsReceivingVideo())
	}
}

func TestInboundVideoEnabledAcceptsPendingLocalUpgrade(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.localVideo = true
	m.remoteVideo = false
	m.videoGate = true
	m.videoTx = &videoSender{active: true, sendGated: true}
	var keyframeRequests int
	call.OnVideoKeyframeRequest(func() { keyframeRequests++ })

	eng.onVideoStanza(videoStateNode(signaling.VideoStateEnabled), types.EmptyJID)

	if active, gated := senderVideoState(m.videoTx); !active || gated {
		t.Fatalf("pending sender after peer enabled = active:%v gated:%v, want true,false", active, gated)
	}
	if !call.IsSendingVideo() || !call.IsReceivingVideo() {
		t.Fatalf("video flows after peer enabled = send:%v receive:%v, want true,true",
			call.IsSendingVideo(), call.IsReceivingVideo())
	}
	if keyframeRequests != 1 {
		t.Fatalf("keyframe requests = %d, want 1", keyframeRequests)
	}
}

// In a group call no member's video state touches our camera: a 4 announces nothing and
// turns nothing on, and no state turns a running camera off. The states still reach
// OnVideoState. A 1:1 call whose roster names only the peer stays a 1:1 call.
func TestInboundVideoStatesInAGroupCall(t *testing.T) {
	for _, tc := range []struct {
		name            string
		group, peerOnly bool
		camera          bool // ours is on
		wantOn          bool // after a member's 4
	}{
		{"group, camera on", true, false, true, true},
		{"group, camera off", true, false, false, false},
		{"a roster of the peer alone", true, true, false, true},
		{"1:1", false, false, false, true},
	} {
		for _, state := range []int{signaling.VideoStateDisabled, signaling.VideoStateUpgradeRequest,
			signaling.VideoStateUpgradeAccept, signaling.VideoStateUpgradeReject, signaling.VideoStateStopped,
			signaling.VideoStateUpgradeCancel, signaling.VideoStateUpgradeRequestV2} {
			eng, call := testEngineWithOutgoingCall()
			m := eng.calls[call.ID()]
			m.group, m.peerOnly, m.localVideo = tc.group, tc.peerOnly, tc.camera
			m.videoTx = &videoSender{active: tc.camera}
			sent, keyframes, got := 0, 0, -1
			eng.sendCallNode = func(context.Context, waBinary.Node) error { sent++; return nil }
			call.OnVideoKeyframeRequest(func() { keyframes++ })
			call.OnVideoState(func(s VideoState) { got = s.Raw })

			eng.onVideoStanza(videoStateNode(state), types.EmptyJID)

			want, announced := tc.camera, 0
			if state == signaling.VideoStateUpgradeAccept {
				want = tc.wantOn
				if !tc.group || tc.peerOnly {
					announced = 1
				}
			}
			if active, _ := senderVideoState(m.videoTx); active != want || call.IsSendingVideo() != want ||
				sent != announced || keyframes != announced {
				t.Errorf("%s, state %d: our camera on %v (sending %v), %d stanzas, %d keyframe requests; want %v, %d of each",
					tc.name, state, active, call.IsSendingVideo(), sent, keyframes, want, announced)
			}
			if got != state {
				t.Errorf("%s, state %d: OnVideoState got %d", tc.name, state, got)
			}
		}
	}
}

func TestInboundVideoUpgradeWaitsForExplicitAcceptance(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.localVideo = false
	m.videoTx = &videoSender{}
	var sent int
	eng.sendCallNode = func(context.Context, waBinary.Node) error {
		sent++
		return nil
	}
	var got VideoState
	call.OnVideoState(func(state VideoState) { got = state })

	eng.onVideoStanza(videoStateNode(signaling.VideoStateUpgradeRequestV2), types.EmptyJID)

	if !got.Upgrade || got.Raw != signaling.VideoStateUpgradeRequestV2 {
		t.Fatalf("video callback = %+v, want pending state 11", got)
	}
	if sent != 0 {
		t.Fatalf("inbound upgrade auto-sent %d signaling stanzas", sent)
	}
	if active, _ := senderVideoState(m.videoTx); active {
		t.Fatal("inbound upgrade activated video before explicit acceptance")
	}
	if !m.peerVideoUpgrade {
		t.Fatal("inbound upgrade was not marked pending")
	}
}

func TestVideoAcceptanceRequestsSourceKeyframe(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	eng.calls[call.ID()].videoTx = &videoSender{}
	eng.sendCallNode = func(context.Context, waBinary.Node) error { return nil }
	var requests int
	call.OnVideoKeyframeRequest(func() { requests++ })

	eng.onVideoStanza(videoStateNode(signaling.VideoStateUpgradeAccept), types.EmptyJID)

	if requests != 1 {
		t.Fatalf("keyframe requests = %d, want 1", requests)
	}
}

func TestCallSetsVideoOrientation(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var sent waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = node
		return nil
	}

	if err := call.SetVideoOrientation(2); err != nil {
		t.Fatalf("SetVideoOrientation: %v", err)
	}
	video := sent.GetChildren()[0].AttrGetter()
	if video.Int("state") != signaling.VideoStateEnabled || video.Int("device_orientation") != 2 {
		t.Fatalf("orientation stanza attrs = %#v", sent.GetChildren()[0].Attrs)
	}
	if err := call.SetVideoOrientation(4); err == nil {
		t.Fatal("SetVideoOrientation accepted orientation 4")
	}
}

func TestHangupTearsDownLocallyWhenSignalingFails(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var canceled bool
	eng.calls[call.ID()].cancel = func() { canceled = true }
	eng.sendCallNode = func(context.Context, waBinary.Node) error {
		return errors.New("network unavailable")
	}
	var reason string
	call.OnEnd(func(got string) { reason = got })

	err := call.Hangup()

	if err == nil {
		t.Fatal("Hangup returned nil after signaling failure")
	}
	if !canceled {
		t.Fatal("Hangup did not cancel local media")
	}
	if call.State() != CallPhaseEnded || reason != "hangup" {
		t.Fatalf("local end state = (%d, %q), want (Ended, hangup)", call.State(), reason)
	}
	if eng.lookup(call.ID()) != nil {
		t.Fatal("Hangup retained ended call in engine registry")
	}
}

func TestOutgoingPeerAcceptLifecycle(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	from := types.JID{User: "222222222222222", Server: types.HiddenUserServer}

	eng.onPreAccept(&events.CallPreAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: from},
	})
	if got := call.State(); got != CallPhaseRinging {
		t.Fatalf("after preaccept phase = %d, want Ringing", got)
	}

	eng.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: from},
		Data:          &waBinary.Node{Tag: "accept"},
	})
	if got := call.State(); got != CallPhaseConnecting {
		t.Fatalf("after accept phase = %d, want Connecting", got)
	}
}

func TestOutgoingAcceptRekeysToAnsweringDevice(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.peerLID = peerJID().String()
	answeringDevice := peerJID()
	answeringDevice.Device = 7
	var rekeyed string
	m.rekeyPeer = func(peer string) error {
		rekeyed = peer
		return nil
	}

	eng.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: call.ID(), From: answeringDevice},
		Data:          &waBinary.Node{Tag: "accept"},
	})

	if rekeyed != answeringDevice.String() {
		t.Fatalf("rekeyed peer = %q, want %q", rekeyed, answeringDevice.String())
	}
	eng.mu.Lock()
	gotPeer, gotFrom := m.peerLID, m.from
	eng.mu.Unlock()
	if gotPeer != answeringDevice.String() || gotFrom != answeringDevice {
		t.Fatalf("accepted routing = (%q, %s), want (%q, %s)", gotPeer, gotFrom, answeringDevice.String(), answeringDevice)
	}
}

func TestParseRelayDataResolvesElectedPeerDevice(t *testing.T) {
	primary := peerJID()
	companion := peerJID()
	companion.Device = 7
	relay := &waBinary.Node{
		Tag:   "relay",
		Attrs: waBinary.Attrs{"peer_pid": "2", "self_pid": "1"},
		Content: []waBinary.Node{
			{Tag: "participant", Attrs: waBinary.Attrs{"pid": "0", "jid": primary}},
			{Tag: "participant", Attrs: waBinary.Attrs{"pid": "2", "jid": companion}},
		},
	}

	rd := parseRelayData(relay)

	if rd.peerJID != companion {
		t.Fatalf("relay peer = %s, want %s", rd.peerJID, companion)
	}
}

func TestRelayRekeysToElectedPeerDevice(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.peerLID = peerJID().String()
	companion := peerJID()
	companion.Device = 7
	var rekeyed string
	m.rekeyPeer = func(peer string) error {
		rekeyed = peer
		return nil
	}
	relay := &waBinary.Node{
		Tag:   "relay",
		Attrs: waBinary.Attrs{"peer_pid": "2"},
		Content: []waBinary.Node{
			{Tag: "participant", Attrs: waBinary.Attrs{"pid": "2", "jid": companion}},
		},
	}

	eng.onRelay(call.ID(), relay)

	if rekeyed != companion.String() {
		t.Fatalf("rekeyed peer = %q, want %q", rekeyed, companion.String())
	}
	eng.mu.Lock()
	gotPeer := m.peerLID
	eng.mu.Unlock()
	if gotPeer != companion.String() {
		t.Fatalf("stored peer = %q, want %q", gotPeer, companion.String())
	}
}

func TestUnqualifiedAcceptPreservesRelayElectedPeerDevice(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.peerLID = peerJID().String()
	companion := peerJID()
	companion.Device = 7
	var rekeyed []string
	m.rekeyPeer = func(peer string) error {
		rekeyed = append(rekeyed, peer)
		return nil
	}
	relay := &waBinary.Node{
		Tag:   "relay",
		Attrs: waBinary.Attrs{"peer_pid": "2"},
		Content: []waBinary.Node{
			{Tag: "participant", Attrs: waBinary.Attrs{"pid": "2", "jid": companion}},
		},
	}
	eng.onRelay(call.ID(), relay)

	eng.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: call.ID(), From: peerJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	})

	if len(rekeyed) != 1 || rekeyed[0] != companion.String() {
		t.Fatalf("rekeyed peers = %v, want only %q", rekeyed, companion.String())
	}
	eng.mu.Lock()
	gotPeer := m.peerLID
	eng.mu.Unlock()
	if gotPeer != companion.String() {
		t.Fatalf("stored peer after accept = %q, want %q", gotPeer, companion.String())
	}
}

func TestOutgoingPeerAcceptCallbackFiresOnceAfterMediaStarted(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	call.setPhase(CallPhaseConnecting)
	var accepted int
	call.OnPeerAccept(func() { accepted++ })
	event := &events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: peerJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	}

	eng.onAccept(event)
	eng.onAccept(event)

	if accepted != 1 {
		t.Fatalf("peer accept callbacks = %d, want 1", accepted)
	}
}

func TestOutgoingPeerAcceptCallbackReplaysAfterRegistration(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	eng.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: peerJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	})
	var accepted int

	call.OnPeerAccept(func() { accepted++ })

	if accepted != 1 {
		t.Fatalf("late peer accept callbacks = %d, want 1", accepted)
	}
}

func TestOutgoingPeerAcceptIgnoredAfterCallEnded(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	call.setPhase(CallPhaseEnded)
	var accepted int
	call.OnPeerAccept(func() { accepted++ })

	eng.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: peerJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	})

	if accepted != 0 {
		t.Fatalf("peer accept callbacks after end = %d, want 0", accepted)
	}
}

func TestOutgoingPeerAcceptDoesNotRegressActiveCall(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	call.setPhase(CallPhaseActive)

	eng.onPreAccept(&events.CallPreAccept{BasicCallMeta: types.BasicCallMeta{CallID: "CID"}})
	eng.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID"},
		Data:          &waBinary.Node{Tag: "accept"},
	})
	if got := call.State(); got != CallPhaseActive {
		t.Fatalf("phase = %d, want Active", got)
	}
}

func TestPeerRejectEndsCall(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var reason string
	call.OnEnd(func(r string) { reason = r })

	eng.onReject(&events.CallReject{BasicCallMeta: types.BasicCallMeta{CallID: "CID"}})
	if got := call.State(); got != CallPhaseEnded {
		t.Fatalf("phase = %d, want Ended", got)
	}
	if reason != "rejected" {
		t.Fatalf("reason = %q, want rejected", reason)
	}
}

func TestFinishCallClosesAttachedAudioDevices(t *testing.T) {
	source := &lifecycleAudioSource{}
	sink := &lifecycleAudioSink{}
	call := &Call{id: "CALL", phase: CallPhaseActive}
	call.Play(source)
	call.Receive(sink)
	eng := &engine{calls: map[string]*engineCall{
		"CALL": {call: call},
	}}

	eng.finishCall("CALL", "done")

	if source.closeCount != 1 {
		t.Fatalf("audio source close count = %d, want 1", source.closeCount)
	}
	if sink.closeCount != 1 {
		t.Fatalf("audio sink close count = %d, want 1", sink.closeCount)
	}
}

func TestGroupParticipantRejectKeepsCall(t *testing.T) {
	eng, call, _ := testGroupEngine("GROUP")
	eng.calls["GROUP"].direction = CallDirectionOutgoing
	call.setPhase(CallPhaseRinging)
	ended := false
	call.OnEnd(func(string) { ended = true })

	eng.onReject(&events.CallReject{BasicCallMeta: types.BasicCallMeta{
		CallID: "GROUP", From: types.NewADJID("200", 0, 3),
	}})
	if got := call.State(); got != CallPhaseRinging || ended {
		t.Fatalf("phase = %d, ended = %v; want the group call still ringing", got, ended)
	}
	eng.mu.Lock()
	_, exists := eng.calls["GROUP"]
	eng.mu.Unlock()
	if !exists {
		t.Fatal("one member's reject removed the group call")
	}
}

// A group_update sets group on a 1:1 call too. The peer's decline still ends the call
// while no roster named a second member besides us; from the first that does it is a
// member's, also once a later roster is down to the peer. A call we placed as a group
// call goes on whatever its roster.
func TestRosterOfThePeerAloneKeepsReject(t *testing.T) {
	self := types.NewJID("100", types.HiddenUserServer)
	peer := types.NewJID("200", types.HiddenUserServer)
	third := types.NewJID("300", types.HiddenUserServer)
	for _, tc := range []struct {
		name    string
		placed  bool // as a group call
		rosters [][]types.JID
		wantEnd bool
	}{
		{"1:1, no roster", false, nil, true},
		{"1:1, an empty roster", false, [][]types.JID{{}}, true},
		{"1:1, the peer alone", false, [][]types.JID{{peer}}, true},
		{"1:1, us and the peer, twice", false, [][]types.JID{{self, peer}, {self, peer}}, true},
		{"1:1, a second member", false, [][]types.JID{{self, peer}, {self, peer, third}}, false},
		{"1:1, a second member who left", false, [][]types.JID{{self, peer, third}, {self, peer}}, false},
		{"group call, one member left", true, [][]types.JID{{self, peer}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, call := testEngineWithOutgoingCall()
			eng.c.ownGroupJIDs = func() []types.JID { return []types.JID{self} }
			eng.calls["CID"].group = tc.placed
			call.setPhase(CallPhaseRinging)
			reason := ""
			call.OnEnd(func(r string) { reason = r })
			for i, roster := range tc.rosters {
				update := groupCallUpdate{CallID: "CID", TransactionID: uint32(i + 1)}
				for _, jid := range roster {
					update.Participants = append(update.Participants, groupCallParticipant{JID: jid, State: "invited"})
				}
				if !eng.applyGroupUpdate(update) {
					t.Fatalf("roster %d not applied", i)
				}
			}

			eng.onReject(&events.CallReject{BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: peer}})
			want := ""
			if tc.wantEnd {
				want = "rejected"
			}
			if reason != want || (eng.lookup("CID") == nil) != tc.wantEnd {
				t.Fatalf("end reason %q, entry kept %v; want reason %q", reason, eng.lookup("CID") != nil, want)
			}
		})
	}
}

// A decline ends a group call only while it rings here, and only when it is our own
// account's on another device: a member's leaves it ringing.
func TestGroupRejectEndsOnlyAnUnansweredIncomingCall(t *testing.T) {
	own := types.NewADJID("300", 0, 7)
	phone, member := types.NewADJID("300", 0, 0), types.NewADJID("200", 0, 3)
	for _, tc := range []struct {
		name     string
		from     types.JID
		answered bool
		wantEnd  bool
	}{
		{"a member's, it rings", member, false, false},
		{"our phone's, it rings", phone, false, true},
		{"this device's, it rings", own, false, false},
		{"the call's, it rings", types.NewJID("GROUP", "call"), false, false},
		{"a member's, answered", member, true, false},
		{"our phone's, answered", phone, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, call, _ := testGroupEngine("GROUP")
			eng.calls["GROUP"].direction = CallDirectionIncoming
			eng.calls["GROUP"].answered = tc.answered
			eng.c.ownGroupJIDs = func() []types.JID { return []types.JID{types.NewADJID("15550000001", 0, 7), own} }
			ended := false
			call.OnEnd(func(string) { ended = true })

			eng.onReject(&events.CallReject{BasicCallMeta: types.BasicCallMeta{
				CallID: "GROUP", From: tc.from,
			}})
			eng.mu.Lock()
			_, exists := eng.calls["GROUP"]
			eng.mu.Unlock()
			if ended != tc.wantEnd || exists == tc.wantEnd {
				t.Fatalf("ended = %v, entry kept = %v; want ended = %v", ended, exists, tc.wantEnd)
			}
		})
	}
}

func TestEndLocallySendsNothing(t *testing.T) {
	// The engine has no whatsmeow client: a direct SendNode (preaccept, accept,
	// relaylatency) would panic, and sendCallNode records everything else.
	c := &Client{}
	c.eng = newEngine(c)
	eng := c.eng
	call := &Call{eng: eng, id: "CID", peer: peerJID(), phase: CallPhaseRinging}
	cancelled := false
	eng.calls["CID"] = &engineCall{call: call, direction: CallDirectionIncoming, from: peerJID(),
		creator: creatorJID(), cancel: func() { cancelled = true }}
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	var reasons []string
	call.OnEnd(func(r string) { reasons = append(reasons, r) })

	if !call.EndLocally("answered on another device") {
		t.Fatal("EndLocally of a ringing call reported false")
	}
	if call.EndLocally("again") { // no-op
		t.Fatal("EndLocally of an ended call reported true")
	}
	if got := call.State(); got != CallPhaseEnded {
		t.Fatalf("phase = %d, want Ended", got)
	}
	if len(reasons) != 1 || reasons[0] != "answered on another device" {
		t.Fatalf("OnEnd reasons = %q", reasons)
	}
	if !cancelled || eng.lookup("CID") != nil {
		t.Fatalf("media cancelled %v, entry %v: want the call's state gone", cancelled, eng.lookup("CID"))
	}
	if err := call.Answer(); err == nil {
		t.Fatal("Answer of a call ended locally succeeded")
	}
	if len(sent) != 0 {
		t.Fatalf("sent %d stanzas, want none: %v", len(sent), sent)
	}
}

// Once this device sent its <accept> the call is answered here: EndLocally leaves it.
func TestEndLocallyAfterAccept(t *testing.T) {
	c := &Client{}
	c.eng = newEngine(c)
	eng := c.eng
	call := &Call{eng: eng, id: "CID", peer: peerJID(), phase: CallPhaseConnecting}
	eng.calls["CID"] = &engineCall{call: call, direction: CallDirectionIncoming, from: peerJID(),
		creator: creatorJID(), accepted: true}
	ended := false
	call.OnEnd(func(string) { ended = true })
	if call.EndLocally("answered on another device") || ended || eng.lookup("CID") == nil {
		t.Fatalf("EndLocally ended an accepted call (OnEnd %v, entry %v)", ended, eng.lookup("CID"))
	}
}

// An accept that could not be sent leaves the call unanswered: Answer can be tried again.
func TestAnswerAgainAfterAFailedAccept(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	eng.calls["CID"].direction = CallDirectionIncoming
	call.phase = CallPhaseRinging
	fail, accepts := errors.New("offline"), 0
	eng.sendCallNode = func(context.Context, waBinary.Node) error { accepts++; return fail }
	if err := call.Answer(); !errors.Is(err, fail) || call.State() != CallPhaseRinging {
		t.Fatalf("Answer = %v, phase %v", err, call.State())
	}
	fail = nil
	if err := call.Answer(); err != nil || call.State() != CallPhaseConnecting {
		t.Fatalf("second Answer = %v, phase %v", err, call.State())
	}
	if err := call.Answer(); err != nil || accepts != 2 {
		t.Fatalf("third Answer = %v, %d accepts sent, want 2", err, accepts)
	}
}

func TestSetMutedAnnouncesMuteState(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	if err := call.SetMuted(true); err != nil {
		t.Fatalf("SetMuted: %v", err)
	}
	if !call.IsMuted() {
		t.Fatal("call not marked muted")
	}
	if len(sent) != 1 {
		t.Fatalf("sent %d stanzas, want 1", len(sent))
	}
	action := sent[0].GetChildren()[0]
	if action.Tag != "mute_v2" || action.AttrGetter().String("mute-state") != "1" {
		t.Fatalf("sent %v, want mute_v2 mute-state=1", action)
	}
	if to := sent[0].AttrGetter().JID("to"); to != peerJID() {
		t.Fatalf("mute_v2 to %v, want %v", to, peerJID())
	}
}

func TestOutgoingCallAnnouncesInitialMuteStateOnce(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	eng.markMediaFlowing(call.ID(), call)
	if len(sent) != 0 {
		t.Fatalf("announced mute state before the peer preaccepted: %d stanzas", len(sent))
	}
	eng.calls[call.ID()].peerPreaccepted = true
	eng.announceInitialMuteState(call.ID(), call)
	eng.markMediaFlowing(call.ID(), call)
	if len(sent) != 1 {
		t.Fatalf("sent %d stanzas, want exactly one initial mute_v2", len(sent))
	}
	if state := sent[0].GetChildren()[0].AttrGetter().String("mute-state"); state != "0" {
		t.Fatalf("initial mute-state %q, want 0", state)
	}
}

func TestIncomingCallDoesNotAnnounceInitialMuteState(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	eng.calls[call.ID()].direction = CallDirectionIncoming
	eng.calls[call.ID()].peerPreaccepted = true
	eng.calls[call.ID()].mediaFlowing = true
	eng.sendCallNode = func(context.Context, waBinary.Node) error {
		t.Fatal("incoming call announced an initial mute state")
		return nil
	}
	eng.announceInitialMuteState(call.ID(), call)
}

// TestSetMutedDuringInitialAnnouncementLandsLast mutes while the initial
// mute_v2 is still being sent. The peer must see the muted state last, so the
// unmuted initial announcement cannot overtake it.
func TestSetMutedDuringInitialAnnouncementLandsLast(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.peerPreaccepted, m.mediaFlowing = true, true
	var mu sync.Mutex
	var calls int
	var states []string
	sending := make(chan struct{})
	release := make(chan struct{})
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		mu.Lock()
		calls++
		firstCall := calls == 1
		mu.Unlock()
		if firstCall {
			close(sending)
			<-release
		}
		mu.Lock()
		states = append(states, node.GetChildren()[0].AttrGetter().String("mute-state"))
		mu.Unlock()
		return nil
	}
	announced := make(chan struct{})
	go func() {
		eng.announceInitialMuteState(call.ID(), call)
		close(announced)
	}()
	<-sending
	muted := make(chan error, 1)
	go func() { muted <- call.SetMuted(true) }()
	time.Sleep(50 * time.Millisecond)
	close(release)
	<-announced
	if err := <-muted; err != nil {
		t.Fatalf("SetMuted: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(states) != 2 || states[1] != "1" {
		t.Fatalf("mute states on the wire = %v, want the muted state last", states)
	}
}

func testEngineWithIncomingCall() (*engine, *Call) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.direction = CallDirectionIncoming
	m.localVideo, m.remoteVideo = false, false
	call.phase = CallPhaseRinging
	return eng, call
}

// TestAnswerSendsAcceptAtOnce answers a 1:1 call whose caller never sent a
// mute_v2. The accept must go out from Answer itself.
func TestAnswerSendsAcceptAtOnce(t *testing.T) {
	eng, call := testEngineWithIncomingCall()
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if len(sent) != 1 {
		t.Fatalf("sent %d stanzas, want one accept", len(sent))
	}
	accept := sent[0].GetChildren()[0]
	if accept.Tag != "accept" {
		t.Fatalf("sent <%s>, want <accept>", accept.Tag)
	}
	if to := sent[0].AttrGetter().JID("to"); to != peerJID() {
		t.Fatalf("accept to %v, want %v", to, peerJID())
	}
	if creator := accept.AttrGetter().JID("call-creator"); creator != creatorJID() {
		t.Fatalf("accept call-creator %v, want %v", creator, creatorJID())
	}
	if call.State() != CallPhaseConnecting {
		t.Fatalf("phase = %d, want connecting", call.State())
	}
}

// TestInboundMuteV2OnlyReportsMuteState checks that a caller's mute_v2 after
// Answer reaches OnMuteState and sends nothing, in particular no second accept.
func TestInboundMuteV2OnlyReportsMuteState(t *testing.T) {
	eng, call := testEngineWithIncomingCall()
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	var states []bool
	call.OnMuteState(func(muted bool) { states = append(states, muted) })
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	for _, state := range []string{"0", "1"} {
		eng.onCallRaw(&waBinary.Node{
			Tag:   "call",
			Attrs: waBinary.Attrs{"from": peerJID(), "id": "N" + state},
			Content: []waBinary.Node{{Tag: "mute_v2", Attrs: waBinary.Attrs{
				"call-id": call.ID(), "call-creator": creatorJID(), "mute-state": state,
			}}},
		})
	}
	if len(sent) != 1 {
		t.Fatalf("sent %d stanzas, want only the accept from Answer", len(sent))
	}
	if len(states) != 2 || states[0] || !states[1] {
		t.Fatalf("mute states = %v, want [false true]", states)
	}
}

func TestMediaLossEndsTheCallAndTerminatesThePeer(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	eng.c.mediaPacketConn = func(*net.UDPAddr) (net.PacketConn, error) {
		return nil, errors.New("relay unreachable")
	}
	sent := make(chan waBinary.Node, 4)
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent <- node
		return nil
	}
	ended := make(chan string, 1)
	call.OnEnd(func(reason string) { ended <- reason })
	m := eng.calls["CID"]
	m.callKey = iota32()
	m.selfLID = "111111111111111:0@lid"
	m.peerLID = "222222222222222:0@lid"
	m.relay = &relayData{
		relayKeyASCII: []byte("key"),
		relayTokens:   [][]byte{[]byte("token")},
		endpoints: []relayEndpoint{{
			relayName: "test", authTokenID: 1,
			addresses: []relayAddress{{ipv4: "127.0.0.1", port: 3478}},
		}},
	}

	eng.maybeStartMedia("CID")

	select {
	case node := <-sent:
		if len(node.GetChildren()) == 0 || node.GetChildren()[0].Tag != "terminate" {
			t.Fatalf("sent %q after media loss, want a terminate", node.Tag)
		}
		if node.Attrs["to"] != peerJID() {
			t.Fatalf("terminate addressed to %v, want the peer", node.Attrs["to"])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no terminate after the media loop failed")
	}
	select {
	case reason := <-ended:
		if reason != "media_lost" {
			t.Fatalf("end reason = %q, want media_lost", reason)
		}
	case <-time.After(time.Second):
		t.Fatal("call did not end after media loss")
	}
}

func TestLocalHangupDoesNotSendAMediaLossTerminate(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	var terminates int
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		if len(node.GetChildren()) > 0 && node.GetChildren()[0].Tag == "terminate" {
			terminates++
		}
		return nil
	}
	owner := eng.calls["CID"]
	if err := eng.hangup(call); err != nil {
		t.Fatalf("hangup: %v", err)
	}
	eng.terminateAfterMediaLoss("CID", owner)
	if terminates != 1 {
		t.Fatalf("sent %d terminates, want only the hangup's", terminates)
	}
}
