package meowcaller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/stun"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
)

// quickUplink shortens the waits before an uplink for one test, which must not have started its
// call yet.
func quickUplink(t *testing.T, settle, wait time.Duration) {
	oldSettle, oldWait := groupUplinkSettle, groupUplinkWait
	groupUplinkSettle, groupUplinkWait = settle, wait
	t.Cleanup(func() { groupUplinkSettle, groupUplinkWait = oldSettle, oldWait })
}

func TestGroupUplinkTiming(t *testing.T) {
	start := time.Unix(1000, 0)
	type step struct {
		ms     int
		do     string // heard, lost, moved, failed; "": the roster
		pids   []uint32
		reach  int // how many need a new connection now
		waitMs int
	}
	settle, wait := int(groupUplinkSettle.Milliseconds()), int(groupUplinkWait.Milliseconds())
	for name, steps := range map[string][]step{
		"there before us": {{0, "", []uint32{2, 3}, 0, 0}, {wait, "", []uint32{2, 3}, 0, 0}},
		"one other":       {{0, "", nil, 0, 0}, {10, "", []uint32{2}, 0, 0}, {wait * 2, "", []uint32{2}, 0, 0}},
		"heard": {{0, "", []uint32{2}, 0, 0}, {10, "", []uint32{2, 3}, 0, wait}, {110, "heard", []uint32{3}, 0, 0},
			{110, "", []uint32{2, 3}, 0, settle}, {110 + settle, "", []uint32{2, 3}, 1, 0}, {120 + settle, "", []uint32{2, 3}, 0, 0}},
		"heard before the roster": {{0, "", []uint32{2}, 0, 0}, {10, "heard", []uint32{3}, 0, 0}, {20, "", []uint32{2, 3}, 0, settle - 10}},
		"never heard":             {{0, "", []uint32{2}, 0, 0}, {10, "", []uint32{2, 3}, 0, wait}, {10 + wait, "", []uint32{2, 3}, 1, 0}},
		"heard only after the uplink": {{0, "", []uint32{2}, 0, 0}, {10, "", []uint32{2, 3}, 0, wait}, {10 + wait, "", []uint32{2, 3}, 1, 0},
			{20 + wait, "heard", []uint32{3}, 0, 0}, {20 + wait, "", []uint32{2, 3}, 0, settle}, {20 + wait + settle, "", []uint32{2, 3}, 1, 0},
			{30 + wait + settle, "", []uint32{2, 3}, 0, 0}},
		"two at a time": {{0, "", []uint32{2}, 0, 0}, {10, "", []uint32{2, 3, 4}, 0, wait}, {20, "heard", []uint32{3}, 0, 0}, {30, "heard", []uint32{4}, 0, 0},
			{30 + settle, "", []uint32{2, 3, 4}, 2, 0}},
		"one after the other": {{0, "", []uint32{2}, 0, 0}, {10, "", []uint32{2, 3}, 0, wait}, {10, "heard", []uint32{3}, 0, 0},
			{10 + settle, "", []uint32{2, 3, 4}, 1, 0}, {20 + settle, "heard", []uint32{4}, 0, 0}, {20 + 2*settle, "", []uint32{2, 3, 4}, 1, 0}},
		"back to one, then another": {{0, "", []uint32{2}, 0, 0}, {10, "", []uint32{2, 3}, 0, wait}, {20, "", []uint32{2}, 0, 0},
			{30, "", []uint32{2, 3}, 0, wait}, {30 + wait, "", []uint32{2, 3}, 1, 0}},
		"the first to join leaves": {{0, "", nil, 0, 0}, {10, "", []uint32{2}, 0, 0}, {20, "", []uint32{2, 3}, 0, wait}, {20, "heard", []uint32{3}, 0, 0},
			{20 + settle, "", []uint32{2, 3}, 1, 0}, {30 + settle, "", []uint32{3}, 0, 0}, {40 + settle, "", []uint32{3, 2}, 0, wait}},
		"the first to join leaves before the uplink": {{0, "", []uint32{}, 0, 0}, {10, "", []uint32{2}, 0, 0}, {20, "", []uint32{2, 3}, 0, wait},
			{20, "heard", []uint32{3}, 0, 0}, {30, "", []uint32{3}, 0, settle - 10}, {20 + settle, "", []uint32{3}, 1, 0}},
		"moved": {{0, "", []uint32{2, 3}, 0, 0}, {10, "moved", nil, 0, 0}, {10, "", []uint32{2, 3}, 0, wait}, {10 + wait, "", []uint32{2, 3}, 2, 0}},
	} {
		u := newGroupUplink(func() {}, nil, nil, nil, zerolog.Nop())
		for i, st := range steps {
			now := start.Add(time.Duration(st.ms) * time.Millisecond)
			switch st.do {
			case "heard":
				u.heard(now, st.pids[0])
			case "moved":
				u.moved(now, false)
			default:
				reach, wait := u.update(now, st.pids)
				if len(reach) != st.reach || st.reach == 0 && wait != time.Duration(st.waitMs)*time.Millisecond {
					t.Errorf("%s: step %d: %d to reach, wait %v; want %d and %d ms", name, i, len(reach), wait, st.reach, st.waitMs)
				}
				for _, m := range reach {
					m.overUplink(now)
				}
			}
		}
	}
}

// Who is first heard while the uplink made without them is dialled gets another one.
func TestGroupUplinkHeardWhileDialling(t *testing.T) {
	now := time.Unix(1000, 0)
	m := &uplinkMember{joined: now, heard: now.Add(time.Millisecond)}
	if m.overUplink(now); m.reach != reachNone {
		t.Error("an uplink decided on before they were heard counts")
	}
	if m.overUplink(m.heard); m.reach != reachUplink {
		t.Error("one decided on when they were heard does not")
	}
}

// uplinkCall is a running group call with one other member, A, and no key frame wanted.
type uplinkCall struct {
	*moveTest
	first     *fakeRelayChannel
	a, b, c   types.JID
	keyframes chan struct{}
	tx        uint32
	seq       uint16 // receivesOver's
}

func newUplinkCall(t *testing.T) *uplinkCall {
	quickUplink(t, 100*time.Millisecond, 400*time.Millisecond)
	uc := &uplinkCall{moveTest: newMoveTest(t), keyframes: make(chan struct{}, 64), tx: 1}
	uc.a, uc.b, uc.c = uc.member, mediaTestJID("333", 7), mediaTestJID("444", 0)
	uc.call.OnVideoKeyframeRequest(func() { uc.keyframes <- struct{}{} })
	uc.first = uc.start()
	uc.members(relayA, uc.a)
	uc.first.allocateFor(t, "token of "+relayA, 2)
	return uc
}

func (uc *uplinkCall) members(host string, devices ...types.JID) {
	uc.Helper()
	uc.tx++
	update := groupCallUpdate{CallID: "CID", CallCreator: uc.self.ToNonAD(), TransactionID: uc.tx, Relay: testRelay(uc.tx, host)}
	for i, device := range append([]types.JID{uc.self}, devices...) {
		update.Participants = append(update.Participants, groupCallParticipant{JID: device.ToNonAD(), State: "connected",
			Devices: []groupCallDevice{{JID: device, PID: uint32(i + 1), HasPID: true}}})
	}
	if !uc.eng.applyGroupUpdate(update) {
		uc.Fatal("the roster was not applied")
	}
}

// leavesFirst has B left alone, with the PID they have beside A.
func (uc *uplinkCall) leavesFirst() {
	uc.Helper()
	uc.tx++
	update := groupCallUpdate{CallID: "CID", CallCreator: uc.self.ToNonAD(), TransactionID: uc.tx, Relay: testRelay(uc.tx, relayA)}
	for device, pid := range map[types.JID]uint32{uc.self: 1, uc.b: 3} {
		update.Participants = append(update.Participants, groupCallParticipant{JID: device.ToNonAD(), State: "connected",
			Devices: []groupCallDevice{{JID: device, PID: pid, HasPID: true}}})
	}
	if !uc.eng.applyGroupUpdate(update) {
		uc.Fatal("the roster was not applied")
	}
}

// noDial expects no connection for a while.
func (uc *uplinkCall) noDial(what string, wait time.Duration) {
	uc.Helper()
	select {
	case <-uc.dials[relayA]:
		uc.Fatalf("%s: a new connection", what)
	case <-time.After(wait):
	}
}

// opens answers the next dial and checks what the relay gets before our media.
func (uc *uplinkCall) opens(host string, pids ...uint32) *fakeRelayChannel {
	uc.Helper()
	ch := uc.up(host)
	first := ch.next(uc.T)
	if kind, _ := stun.StunMessageType(first); kind != stun.MsgAllocateRequest {
		uc.Fatalf("a new connection starts with %x", first[:2])
	}
	if _, got := allocateContent(first); !slices.Equal(got, pids) {
		uc.Fatalf("its first allocate is for %v, want %v", got, pids)
	}
	if kind, ok := stun.StunMessageType(ch.next(uc.T)); !ok || kind == stun.MsgAllocateRequest {
		uc.Fatal("no ping follows the first allocate")
	}
	return ch
}

// carries counts for a while the media and the allocates that go to ch.
func (uc *uplinkCall) carries(ch *fakeRelayChannel, wait time.Duration) (media, allocates int) {
	for end := time.After(wait); ; {
		select {
		case p := <-ch.sent:
			if kind, ok := stun.StunMessageType(p); ok && kind == stun.MsgAllocateRequest {
				allocates++
			} else if relay.ClassifyRelayPacket(p) == relay.RelayPacketRtp {
				media++
			}
		case <-end:
			return media, allocates
		}
	}
}

func (uc *uplinkCall) onlyFirstReceives(uplink *fakeRelayChannel, what string) {
	uc.Helper()
	uc.carries(uc.first, 50*time.Millisecond) // what was under way
	uc.carries(uplink, 0)
	done := make(chan int, 1)
	go func() { m, _ := uc.carries(uplink, 1300*time.Millisecond); done <- m }()
	media, allocates := uc.carries(uc.first, 1300*time.Millisecond)
	if media != 0 || allocates == 0 {
		uc.Errorf("%s: the first connection gets %d packets of media and %d allocates", what, media, allocates)
	}
	if m := <-done; m == 0 {
		uc.Errorf("%s: no media goes over the new connection", what)
	}
}

// The second member to join gets our media over a new connection, once heard; everybody is
// still heard over the first one. The third replaces the second connection only. When that dies,
// the first carries our media until there is another. The end closes both.
func TestGroupUplink(t *testing.T) {
	uc := newUplinkCall(t)
	heard := make(chan string, 256)
	uc.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f.ParticipantID })
	voice := func(from types.JID) []byte {
		packet, _ := protectRawParticipantAudio(t, iota32(), from, []byte{1, 2, 3})
		return packet
	}
	uc.noDial("one other member", 600*time.Millisecond)

	uc.members(relayA, uc.a, uc.b)
	uc.first.allocateFor(t, "token of "+relayA, 2, 3)
	uc.first.toUs <- voice(uc.b)
	for len(uc.keyframes) > 0 {
		<-uc.keyframes
	}
	second := uc.opens(relayA, 2, 3)
	uc.onlyFirstReceives(second, "a second member")
	if len(uc.keyframes) == 0 {
		t.Error("our camera is not asked for a key frame")
	}
	for len(heard) > 0 {
		<-heard
	}
	uc.first.toUs <- voice(uc.a)
	select {
	case <-heard:
	case <-time.After(2 * time.Second):
		t.Fatal("nobody is heard over the first connection any more")
	}
	// A question on one connection is answered there.
	request := stun.EncodeStunRequest(stun.MsgBindingRequest, [12]byte{9}, nil, []byte("key"), false)
	uc.carries(uc.first, 0)
	second.toUs <- request
	for found := false; !found; {
		kind, ok := stun.StunMessageType(second.next(t))
		found = ok && kind == stun.MsgBindingSuccess
	}
	for len(uc.first.sent) > 0 {
		if kind, ok := stun.StunMessageType(<-uc.first.sent); ok && kind == stun.MsgBindingSuccess {
			t.Error("the answer went to the other connection")
		}
	}

	uc.members(relayA, uc.a, uc.b, uc.c)
	third := uc.opens(relayA, 2, 3, 4) // never heard: after the longer wait
	uc.isClosed(second, "the second connection")
	uc.onlyFirstReceives(third, "a third member")

	_ = third.Close()
	fourth := uc.dialed(relayA)
	uc.carries(uc.first, 0)
	if media, _ := uc.carries(uc.first, 300*time.Millisecond); media == 0 {
		t.Error("no media over the first connection while there is no other")
	}
	fourth.answer <- relayAnswer{err: errors.New("no route")}
	fifth := uc.opens(relayA, 2, 3, 4)
	uc.onlyFirstReceives(fifth, "after a loss")

	uc.members(relayA, uc.a, uc.b)
	sixth := uc.opens(relayA, 2, 3) // the one before would go on asking for who left
	uc.isClosed(fifth, "the connection for three")

	uc.members(relayA, uc.a)
	uc.isClosed(sixth, "the uplink with one other left")
	uc.carries(uc.first, 0)
	if media, _ := uc.carries(uc.first, 300*time.Millisecond); media == 0 {
		t.Error("one other left: no media over the first connection")
	}
	uc.noDial("back to one", 600*time.Millisecond)

	// Who joins now finds one connection, as the first time.
	uc.carries(uc.first, 0)
	uc.members(relayA, uc.a, uc.b)
	uc.first.allocateFor(t, "token of "+relayA, 2, 3)
	seventh := uc.opens(relayA, 2, 3)
	uc.onlyFirstReceives(seventh, "after coming back")
	uc.eng.finishCall("CID", "over")
	uc.isClosed(uc.first, "the first connection")
	uc.isClosed(seventh, "the last connection")
}

// [Seen live] The first to join leaves, and the second is left, who gets our media over the
// uplink only: it stays open. When that dies, they get another.
func TestGroupUplinkStaysForTheSecond(t *testing.T) {
	uc := newUplinkCall(t)
	uc.members(relayA, uc.a, uc.b)
	packet, _ := protectRawParticipantAudio(t, iota32(), uc.b, []byte{1, 2, 3})
	uc.first.toUs <- packet
	uplink := uc.opens(relayA, 2, 3)

	uc.leavesFirst()
	uc.noDial("the second is left", 600*time.Millisecond)
	uc.onlyFirstReceives(uplink, "the second is left")
	for name, ch := range map[string]*fakeRelayChannel{"first": uc.first, "new": uplink} {
		select {
		case <-ch.closed:
			t.Errorf("the %s connection was closed", name)
		default:
		}
	}

	_ = uplink.Close()
	uc.onlyFirstReceives(uc.opens(relayA, 3), "after a loss")
}

// A move takes both connections to the new relay, and gets everybody a new uplink there; one
// being dialled at the old relay is not used any more.
func TestGroupUplinkFollowsTheRelay(t *testing.T) {
	uc := newUplinkCall(t)
	uc.members(relayA, uc.a, uc.b)
	second := uc.opens(relayA, 2, 3)
	uc.members(relayA, uc.a, uc.b, uc.c)
	late := uc.dialed(relayA)
	uc.members(relayB, uc.a, uc.b, uc.c)
	b := uc.up(relayB)
	b.allocateFor(t, "token of "+relayB, 2, 3, 4)
	uc.isClosed(uc.first, "the first connection")
	uc.isClosed(second, "the second connection")
	stale := newFakeRelayChannel()
	late.answer <- relayAnswer{ch: stale}
	uc.isClosed(stale, "the late connection")
	uc.first = b
	uplink := uc.opens(relayB, 2, 3, 4)
	uc.onlyFirstReceives(uplink, "after the move")
}

// The loss of the connection that receives ends the media: no other gets us what the others send.
func TestGroupUplinkDoesNotReplaceTheFirst(t *testing.T) {
	uc := newUplinkCall(t)
	uc.members(relayA, uc.a, uc.b)
	uplink := uc.opens(relayA, 2, 3)
	_ = uc.first.Close()
	uc.endsWith("media_lost")
	uc.isClosed(uplink, "the uplink")
}

// receivesOver has members talk over ch for as long as an uplink takes to count as receiving.
func (uc *uplinkCall) receivesOver(ch *fakeRelayChannel, members ...types.JID) {
	uc.Helper()
	for range 24 {
		uc.seq++
		for _, from := range members {
			packet, _ := protectRawParticipantAudioAt(uc.T, iota32(), from, 1+uc.seq, []byte{1, 2, 3})
			ch.toUs <- packet
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// [Seen live] The others' media goes on over the uplink, and nothing comes over the first
// connection. That one is closed then when we change something, never the one that receives. Who
// is muted since does not count as still heard over the first, also when who was heard leaves.
func TestGroupUplinkReceives(t *testing.T) {
	for name, change := range map[string]func(uc *uplinkCall, uplink *fakeRelayChannel){
		"one left": func(uc *uplinkCall, uplink *fakeRelayChannel) {
			uc.members(relayA, uc.a)
			uc.isClosed(uc.first, "the idle connection")
			uplink.allocateFor(uc.T, "token of "+relayA, 2)
			uc.noDial("one left", 600*time.Millisecond)
			if media, _ := uc.carries(uplink, 300*time.Millisecond); media == 0 {
				uc.Error("no media over the connection that is left")
			}
		},
		"a third": func(uc *uplinkCall, uplink *fakeRelayChannel) {
			uc.members(relayA, uc.a, uc.b, uc.c)
			uc.isClosed(uc.first, "the idle connection")
			uplink.allocateFor(uc.T, "token of "+relayA, 2, 3, 4)
			next := uc.opens(relayA, 2, 3, 4)
			uc.first = uplink
			uc.onlyFirstReceives(next, "a third member")
		},
		"it dies": func(uc *uplinkCall, uplink *fakeRelayChannel) {
			_ = uplink.Close() // as by the relay
			uc.endsWith("media_lost")
			uc.isClosed(uc.first, "the idle connection")
		},
		"the first dies": func(uc *uplinkCall, uplink *fakeRelayChannel) {
			_ = uc.first.Close()
			time.Sleep(300 * time.Millisecond)
			if media, _ := uc.carries(uplink, 300*time.Millisecond); media == 0 {
				uc.Error("no media over the connection that is left")
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			uc := newUplinkCall(t)
			uc.members(relayA, uc.a, uc.b)
			for _, from := range []types.JID{uc.a, uc.b} {
				packet, _ := protectRawParticipantAudio(t, iota32(), from, []byte{1, 2, 3})
				uc.first.toUs <- packet
			}
			uplink := uc.opens(relayA, 2, 3)
			uc.receivesOver(uplink, uc.b)
			change(uc, uplink)
			if name == "it dies" {
				return
			}
			select {
			case <-uplink.closed:
				t.Error("the connection that receives was closed")
			default:
			}
		})
	}
}

// A 1:1 call that got rosters keeps its one connection.
func TestDirectCallHasNoUplink(t *testing.T) {
	uc := newUplinkCall(t)
	uc.eng.mu.Lock()
	m := uc.eng.calls["CID"]
	m.peerOnly = true
	peer := &m.groupUpdate.Participants[1]
	peer.Devices = append(peer.Devices, groupCallDevice{JID: mediaTestJID("222", 9), PID: 3, HasPID: true})
	uc.eng.mu.Unlock()
	uc.noDial("a 1:1 call", 900*time.Millisecond)
}

func TestOpenUplinkOnAClosedLink(t *testing.T) {
	link := newRelayLink(newFakeRelayChannel(), &relayEndpoint{})
	link.close(context.Canceled)
	ch := newFakeRelayChannel()
	if err := link.setUplink(ch, link.Endpoint(), nil, nil); err == nil {
		t.Error("a closed link takes an uplink")
	}
	<-ch.closed
	if _, err := link.Recv(nil); !errors.Is(err, context.Canceled) {
		t.Errorf("Recv says %v", err)
	}
}

// Neither a packet nobody authenticates nor the first one of a newcomer, over the uplink after a
// pause, has the first connection closed, which the others are heard over.
func TestGroupUplinkStray(t *testing.T) {
	for name, tc := range map[string]struct {
		packet     func(uc *uplinkCall) []byte
		keepUplink bool
	}{
		"not authenticated": {func(uc *uplinkCall) []byte {
			return append([]byte{0x80, 120}, make([]byte, 38)...)
		}, false},
		"of a member": {func(uc *uplinkCall) []byte {
			uc.seq++
			packet, _ := protectRawParticipantAudioAt(uc.T, iota32(), uc.a, 1+uc.seq, []byte{1, 2, 3})
			return packet
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			uc := newUplinkCall(t)
			uc.members(relayA, uc.a, uc.b)
			packet, _ := protectRawParticipantAudio(t, iota32(), uc.b, []byte{1, 2, 3})
			uc.first.toUs <- packet
			uplink := uc.opens(relayA, 2, 3)
			uc.receivesOver(uc.first, uc.a, uc.b)
			time.Sleep(600 * time.Millisecond) // all muted
			uplink.toUs <- tc.packet(uc)
			time.Sleep(300 * time.Millisecond)
			uc.members(relayA, uc.a)
			if !tc.keepUplink {
				uc.isClosed(uplink, "the uplink")
			}
			time.Sleep(300 * time.Millisecond)
			for what, ch := range map[string]*fakeRelayChannel{"first": uc.first, "uplink": uplink} {
				select {
				case <-ch.closed:
					if what == "first" || tc.keepUplink {
						t.Errorf("the %s connection was closed", what)
					}
				default:
				}
			}
			if !tc.keepUplink {
				return
			}
			uc.receivesOver(uc.first, uc.a) // now it is clear, and closed at the next tick
			uc.isClosed(uplink, "the uplink")
		})
	}
}
