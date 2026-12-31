package meowcaller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/purpshell/meowcaller/stun"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// These tests run the real media loop (maybeStartMedia, runMedia) of a group call we
// started; only connectRelay is replaced, by relays that record what they get.

type fakeRelayChannel struct {
	sent   chan []byte
	toUs   chan []byte
	closed chan struct{}
	once   sync.Once

	onClose func() // runs in the first Close, before it closes
}

func newFakeRelayChannel() *fakeRelayChannel {
	return &fakeRelayChannel{sent: make(chan []byte, 4096), toUs: make(chan []byte, 64), closed: make(chan struct{})}
}

func (c *fakeRelayChannel) Send(packet []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, errors.New("closed")
	default:
		c.sent <- bytes.Clone(packet)
		return len(packet), nil
	}
}

func (c *fakeRelayChannel) Recv(buf []byte) (int, error) {
	select {
	case packet := <-c.toUs:
		return copy(buf, packet), nil
	case <-c.closed:
		return 0, errors.New("closed")
	}
}

func (c *fakeRelayChannel) Backlog() (uint64, time.Duration) { return 0, 0 }

func (c *fakeRelayChannel) Close() error {
	c.once.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
		close(c.closed)
	})
	return nil
}

// beside is another channel that records into c's packets.
func (c *fakeRelayChannel) beside() *fakeRelayChannel {
	other := newFakeRelayChannel()
	other.sent = c.sent
	return other
}

// next is the next packet we sent to the relay.
func (c *fakeRelayChannel) next(t *testing.T) []byte {
	t.Helper()
	select {
	case p := <-c.sent:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("nothing more was sent to the relay")
		return nil
	}
}

// allocateFor waits for an allocate with this token that subscribes to these PIDs.
func (c *fakeRelayChannel) allocateFor(t *testing.T, token string, pids ...uint32) {
	t.Helper()
	var got string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		p := c.next(t)
		if mt, ok := stun.StunMessageType(p); !ok || mt != stun.MsgAllocateRequest {
			continue
		}
		gotToken, gotPIDs := allocateContent(p)
		if got = fmt.Sprintf("%s %v", gotToken, gotPIDs); got == fmt.Sprintf("%s %v", token, pids) {
			return
		}
	}
	t.Fatalf("last allocate = %s, want %s %v", got, token, pids)
}

// allocateContent is an allocate's relay token and the PIDs it subscribes to.
func allocateContent(packet []byte) (token string, pids []uint32) {
	for _, a := range stun.ParseStunAttributes(packet) {
		switch a.AttrType {
		case 0x4000: // relay token
			token = string(a.Value)
		case 0x4021: // receiver subscriptions: {2: {1: pid}}, PIDs below 128 here
			for v := a.Value; len(v) >= 4; v = v[4:] {
				pids = append(pids, uint32(v[3]))
			}
		}
	}
	return token, pids
}

type dialed struct {
	ctx    context.Context
	answer chan relayAnswer
}
type relayAnswer struct {
	ch  *fakeRelayChannel
	err error
}

// moveTest is a running group call and the relays it dials, by host.
type moveTest struct {
	*testing.T
	eng    *engine
	call   *Call
	self   types.JID
	member types.JID
	dials  map[string]chan dialed
	nodes  chan waBinary.Node
	ended  chan string
}

const relayA, relayB, relayC, relayD = "192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4"

func newMoveTest(t *testing.T) *moveTest {
	c := &Client{}
	eng := newEngine(c)
	c.eng = eng
	mt := &moveTest{
		T: t, eng: eng, self: mediaTestJID("111", 14), member: mediaTestJID("222", 0),
		dials: map[string]chan dialed{relayA: make(chan dialed, 4), relayB: make(chan dialed, 4), relayC: make(chan dialed, 4), relayD: make(chan dialed, 4)},
		nodes: make(chan waBinary.Node, 64), ended: make(chan string, 2),
	}
	c.ownGroupJIDs = func() []types.JID { return []types.JID{mt.self.ToNonAD()} }
	eng.connectRelay = func(ctx context.Context, addr *net.UDPAddr) (relayChannel, error) {
		d := dialed{ctx, make(chan relayAnswer, 1)}
		mt.dials[addr.IP.String()] <- d
		select {
		case a := <-d.answer: // also after ctx: a dial can come through late
			if a.err != nil {
				return nil, a.err
			}
			return a.ch, nil
		case <-time.After(10 * time.Second):
			return nil, errors.New("the test did not answer the dial")
		}
	}
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error { mt.nodes <- node; return nil }
	mt.call = &Call{eng: eng, id: "CID", peer: mt.self.ToNonAD(), phase: CallPhaseCalling}
	mt.call.OnEnd(func(reason string) { mt.ended <- reason })
	eng.calls["CID"] = &engineCall{
		call: mt.call, group: true, direction: CallDirectionOutgoing,
		from: types.NewJID("CID", "call"), creator: mt.self.ToNonAD(),
		selfLID: mt.self.String(), peerLID: mt.member.String(),
	}
	t.Cleanup(func() {
		eng.finishCall("CID", "test over")
		mt.mediaGone()
	})
	return mt
}

// mediaGone waits until nothing of a media loop runs any more.
func (mt *moveTest) mediaGone() {
	mt.Helper()
	var stacks string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		buf := make([]byte, 1<<20)
		if stacks = string(buf[:runtime.Stack(buf, true)]); !strings.Contains(stacks, "runMedia") {
			return
		}
	}
	mt.Fatalf("the media loop still runs:\n%s", stacks)
}

// roster commits a roster at tx: us, the member once joined, and the relay on host.
func (mt *moveTest) roster(tx uint32, joined bool, host string) {
	mt.Helper()
	update := groupCallUpdate{
		CallID: "CID", CallCreator: mt.self.ToNonAD(), TransactionID: tx,
		Participants: []groupCallParticipant{
			{JID: mt.self.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: mt.self, PID: 1, HasPID: true}}},
			{JID: mt.member.ToNonAD(), State: "receipt", Devices: []groupCallDevice{{JID: mt.member}}},
		},
	}
	if joined {
		update.Participants[1].State = "connected"
		update.Participants[1].Devices[0] = groupCallDevice{JID: mt.member, PID: 2, HasPID: true}
	}
	if host != "" {
		update.Relay = testRelay(tx, host)
	}
	if !mt.eng.applyGroupUpdate(update) {
		mt.Fatalf("roster %d was not applied", tx)
	}
}

// testRelay is an allocation of one relay, its token named after its host.
func testRelay(tx uint32, host string) *groupCallRelay {
	return &groupCallRelay{
		TransactionID: tx, Key: []byte("key of " + host), Tokens: [][]byte{nil, []byte("token of " + host)},
		Endpoints: []groupCallRelayEndpoint{{RelayName: "relay " + host, TokenID: 1, AuthTokenID: 1, IPv4: host, Port: 3478}},
	}
}

func (mt *moveTest) dialed(host string) dialed {
	mt.Helper()
	select {
	case d := <-mt.dials[host]:
		return d
	case <-time.After(5 * time.Second):
		mt.Fatalf("%s was not dialled", host)
		return dialed{}
	}
}

// up answers the dial to host with a relay that works.
func (mt *moveTest) up(host string) *fakeRelayChannel {
	mt.Helper()
	ch := newFakeRelayChannel()
	mt.dialed(host).answer <- relayAnswer{ch: ch}
	return ch
}

func (mt *moveTest) isClosed(ch *fakeRelayChannel, what string) {
	mt.Helper()
	select {
	case <-ch.closed:
	case <-time.After(5 * time.Second):
		mt.Fatalf("%s was not closed", what)
	}
}

func (mt *moveTest) endsWith(reason string) {
	mt.Helper()
	select {
	case got := <-mt.ended:
		if got != reason {
			mt.Fatalf("the call ended with %q, want %q", got, reason)
		}
	case <-time.After(5 * time.Second):
		mt.Fatal("the call did not end")
	}
}

// terminates expects exactly one terminate, to the call.
func (mt *moveTest) terminates() {
	mt.Helper()
	select {
	case node := <-mt.nodes:
		if kids := node.GetChildren(); len(kids) != 1 || kids[0].Tag != "terminate" || node.Attrs["to"] != types.NewJID("CID", "call") {
			mt.Fatalf("sent %v, want a terminate to the call", node)
		}
	case <-time.After(5 * time.Second):
		mt.Fatal("no terminate was sent")
	}
	mt.mediaGone()
	if len(mt.nodes) != 0 || len(mt.ended) != 0 {
		mt.Fatal("the call ended twice")
	}
}

// start brings up the media over relay A while we are alone in the call.
func (mt *moveTest) start() *fakeRelayChannel {
	mt.Helper()
	mt.roster(1, false, relayA)
	if err := mt.eng.installGroupEpoch("CID", 1, iota32(), GroupKeyOurs); err != nil {
		mt.Fatal(err)
	}
	a := mt.up(relayA)
	for relay.ClassifyRelayPacket(a.next(mt.T)) != relay.RelayPacketRtp {
	}
	return a
}

// memberSide is the other member's receiving side of our streams.
func (mt *moveTest) memberSide() *participantReceiveRegistry {
	mt.Helper()
	r, err := newParticipantReceiveRegistry("CID", iota32(), mt.member.String(), mt.self.String(), nil)
	if err != nil {
		mt.Fatal(err)
	}
	if err = r.installGroupRawEpochLocked(iota32()); err != nil {
		mt.Fatal(err)
	}
	return r
}

// The first member joins and the relay moves: the media follows without a gap in our
// sequence numbers and with the same keys and SRTCP index, the new relay knows us (its own
// token and key, the member's PID, a ping) before it gets any media, our camera restarts
// from an IDR, and the member is heard. The old relay may die at any time of it.
func TestGroupCallFollowsItsRelay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		oldDies bool
	}{{"old relay stays", false}, {"old relay dies during the dial", true}} {
		t.Run(tc.name, func(t *testing.T) {
			mt := newMoveTest(t)
			heard, keyframes := make(chan ParticipantAudioFrame, 64), make(chan struct{}, 8)
			mt.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f })
			mt.call.OnVideoKeyframeRequest(func() { keyframes <- struct{}{} })
			mt.eng.calls["CID"].localVideo = true
			a := mt.start()
			member := mt.memberSide()
			b := newFakeRelayChannel()
			known := make(chan int, 1) // what b had got when it took over
			a.onClose = func() { known <- len(b.sent) }

			mt.roster(2, true, relayB)
			d := mt.dialed(relayB)
			if tc.oldDies {
				a.Close()
				time.Sleep(200 * time.Millisecond) // the senders and the reader run into it
			} else { // it still serves: SRTCP goes out to it while the new one is dialled
				for relay.ClassifyRelayPacket(a.next(t)) != relay.RelayPacketRtcp {
				}
			}
			d.answer <- relayAnswer{ch: b}
			mt.isClosed(a, "the old relay")
			if n := <-known; !tc.oldDies && n < 2 {
				t.Fatalf("the new relay took over after %d packets, want the allocate and the ping before", n)
			}

			first := b.next(t)
			endpoint, _ := stun.EncodeXorRelayEndpoint(relayB, 3478)
			if token, pids := allocateContent(first); token != "token of "+relayB || !slices.Equal(pids, []uint32{2}) ||
				!bytes.Contains(first, endpoint[:]) || !signedWith(first, "key of "+relayB) {
				t.Fatalf("the new relay's first packet is no allocate of its own: token %q, PIDs %v, %x", token, pids, first)
			}
			if ping := b.next(t); len(ping) != 20 || ping[0] != 0x08 || ping[1] != 0x01 {
				t.Fatalf("the allocate is followed by %x, want the consent ping", ping)
			}
			select {
			case <-keyframes:
			case <-time.After(5 * time.Second):
				t.Fatal("our camera was not asked for a keyframe")
			}

			// What the member receives over both relays is one stream.
			var last rtp.RtpHeader
			var index uint32
			var overB, reports int
			receive := func(p []byte) {
				switch relay.ClassifyRelayPacket(p) {
				case relay.RelayPacketRtp:
					h, _ := rtp.ParseRtpHeader(p)
					if _, ok := member.DecodeAudio(p); !ok {
						t.Fatalf("the member cannot decrypt packet %d", h.SequenceNumber)
					}
					if gap := h.SequenceNumber - last.SequenceNumber; last.Ssrc != 0 && (h.Ssrc != last.Ssrc || gap == 0 || gap > 1000 || gap != 1 && !tc.oldDies) {
						t.Fatalf("packet %d of %x follows %d of %x", h.SequenceNumber, h.Ssrc, last.SequenceNumber, last.Ssrc)
					}
					last = h
					overB++
				case relay.RelayPacketRtcp:
					ssrc, _ := rtp.ParseRtcpSenderSsrc(p)
					_, got, ok := member.UnprotectSRTCP(ssrc, p)
					if !ok || got <= index {
						t.Fatalf("SRTCP index %d (%v) after %d", got, ok, index)
					}
					index = got
					reports++
				}
			}
			for len(a.sent) > 0 {
				receive(<-a.sent)
			}
			for overB, reports = 0, 0; overB < 10 || reports < 1; {
				receive(b.next(t))
			}

			voice := newParticipantVoice(t, iota32(), mt.self, mt.member, 440)
			keys, err := srtp.DeriveE2eKeysFromRaw(iota32(), rtp.FormatE2ESrtpParticipantID(mt.member.String()))
			if err != nil {
				t.Fatal(err)
			}
			voice.pipe.installSendKeys(keys)
			b.toUs <- voice.packet(t)
			select {
			case f := <-heard:
				if f.Device != mt.member || f.PID != 2 {
					t.Fatalf("heard %v with PID %d", f.Device, f.PID)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the member is not heard over the new relay")
			}
			if len(mt.dials[relayA])+len(mt.dials[relayB]) != 0 {
				t.Fatal("dialled again")
			}
		})
	}
}

// signedWith reports whether packet's MESSAGE-INTEGRITY is made with key.
func signedWith(packet []byte, key string) bool {
	tx, _ := stun.StunTransactionID(packet)
	mt, _ := stun.StunMessageType(packet)
	body := packet[20 : len(packet)-24] // the attribute is the last one: 4 + 20 bytes
	return bytes.Equal(packet, stun.EncodeStunRequest(mt, [12]byte(tx), body, []byte(key), false))
}

// The roster is read anew after each dial: a relay named meanwhile replaces a target that
// came up, one that did not, and one that was the first of the call. Naming the relay we
// are on again takes the move back.
func TestGroupCallRelayMovesAgain(t *testing.T) {
	t.Run("after a dial", func(t *testing.T) {
		mt := newMoveTest(t)
		a := mt.start()
		at := time.Now()
		mt.roster(2, true, relayB)
		d := mt.dialed(relayB)
		if late := time.Since(at); late > 600*time.Millisecond { // the tick is about 0.9 s away
			t.Errorf("dialled %s after the roster, not at once", late)
		}
		mt.roster(3, true, relayC)
		b := newFakeRelayChannel()
		d.answer <- relayAnswer{ch: b}
		c := mt.up(relayC)
		mt.isClosed(a, "relay A")
		mt.isClosed(b, "relay B")
		c.allocateFor(t, "token of "+relayC, 2)
	})
	t.Run("after a failed dial, the old relay gone", func(t *testing.T) {
		mt := newMoveTest(t)
		a := mt.start()
		mt.roster(2, true, relayB)
		d := mt.dialed(relayB)
		a.Close()
		mt.roster(3, true, relayC)
		d.answer <- relayAnswer{err: errors.New("unreachable")}
		mt.up(relayC).allocateFor(t, "token of "+relayC, 2)
	})
	t.Run("back", func(t *testing.T) {
		mt := newMoveTest(t)
		a := mt.start()
		mt.roster(2, true, relayB)
		d := mt.dialed(relayB)
		mt.roster(3, true, relayA)
		d.answer <- relayAnswer{err: errors.New("unreachable")}
		a.allocateFor(t, "token of "+relayA, 2)
		a.Close() // no move is under way any more: this ends the media
		mt.mediaGone()
	})
	t.Run("at the same relay transaction", func(t *testing.T) {
		mt := newMoveTest(t)
		mt.start()
		mt.eng.mu.Lock()
		mt.eng.calls["CID"].groupUpdate.Relay = testRelay(1, relayB)
		mt.eng.mu.Unlock()
		mt.roster(2, true, "")
		mt.up(relayB).allocateFor(t, "token of "+relayB, 2)
	})
	t.Run("during the first dial", func(t *testing.T) {
		mt := newMoveTest(t)
		mt.roster(1, false, relayA)
		if err := mt.eng.installGroupEpoch("CID", 1, iota32(), GroupKeyOurs); err != nil {
			t.Fatal(err)
		}
		d := mt.dialed(relayA)
		mt.roster(2, true, relayB)
		a := newFakeRelayChannel()
		at := time.Now()
		d.answer <- relayAnswer{ch: a}
		b := mt.dialed(relayB)
		if late := time.Since(at); late > 600*time.Millisecond { // the first tick is 1 s away
			t.Errorf("dialled %s after the first relay came up, not at once", late)
		}
		ch := newFakeRelayChannel()
		b.answer <- relayAnswer{ch: ch}
		ch.allocateFor(t, "token of "+relayB, 2)
		mt.isClosed(a, "relay A")
	})
}

// Who is in the call can change without a new relay allocation: the relay is told at once,
// and the keepalive goes on with the new subscription.
func TestGroupCallTellsItsRelayWhoJoined(t *testing.T) {
	mt := newMoveTest(t)
	a := mt.start()
	at := time.Now()
	mt.roster(2, true, "")
	a.allocateFor(t, "token of "+relayA, 2)
	if late := time.Since(at); late > 600*time.Millisecond { // the tick is about 0.9 s away
		t.Errorf("subscribed %s after the roster, not at once", late)
	}
	for n := 0; n < 2; {
		p := a.next(t)
		if kind, ok := stun.StunMessageType(p); ok && kind == stun.MsgAllocateRequest {
			if _, pids := allocateContent(p); !slices.Equal(pids, []uint32{2}) {
				t.Fatalf("a keepalive subscribes to %v", pids)
			}
			n++
		}
	}
	mt.roster(3, false, "")
	a.allocateFor(t, "token of "+relayA)
}

// A relay that cannot be reached ends the call once, for us and for the others.
func TestGroupCallEndsWhenItsNewRelayIsUnreachable(t *testing.T) {
	mt := newMoveTest(t)
	a := mt.start()
	mt.roster(2, true, relayB)
	mt.dialed(relayB).answer <- relayAnswer{err: errors.New("unreachable")}
	mt.endsWith("media_lost")
	mt.isClosed(a, "relay A")
	mt.terminates()
}

// A hangup during the dial cancels it and ends everything at once, on relays that send
// nothing; a dial that comes through all the same is closed.
func TestGroupCallHangupDuringARelayMove(t *testing.T) {
	mt := newMoveTest(t)
	a := mt.start()
	mt.roster(2, true, relayB)
	d := mt.dialed(relayB)
	if err := mt.call.Hangup(); err != nil {
		t.Fatal(err)
	}
	mt.endsWith("hangup")
	mt.isClosed(a, "relay A")
	select {
	case <-d.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not cancelled")
	}
	late := newFakeRelayChannel()
	d.answer <- relayAnswer{ch: late}
	mt.isClosed(late, "the late channel")
	mt.terminates()
}

// Media stays where it is: in a 1:1 call whose roster names only the peer, for a relay
// without credentials, and for one that is still listed, under whatever else.
func TestGroupCallKeepsItsRelay(t *testing.T) {
	for name, change := range map[string]func(mt *moveTest){
		"1:1": func(mt *moveTest) {
			mt.eng.mu.Lock()
			mt.eng.calls["CID"].peerOnly = true
			mt.eng.mu.Unlock()
			mt.roster(2, true, relayB)
		},
		"no token": func(mt *moveTest) {
			mt.eng.mu.Lock()
			relay := testRelay(2, relayB)
			relay.Tokens = nil
			mt.eng.calls["CID"].groupUpdate.Relay = relay
			mt.eng.mu.Unlock()
			mt.roster(2, true, "")
		},
		"no key": func(mt *moveTest) {
			mt.eng.mu.Lock()
			relay := testRelay(2, relayB)
			relay.Key = nil
			mt.eng.calls["CID"].groupUpdate.Relay = relay
			mt.eng.mu.Unlock()
			mt.roster(2, true, "")
		},
		"still listed": func(mt *moveTest) {
			mt.eng.mu.Lock()
			relay := testRelay(2, relayB)
			relay.Endpoints = append(relay.Endpoints, testRelay(2, relayA).Endpoints...)
			mt.eng.calls["CID"].groupUpdate.Relay = relay
			mt.eng.mu.Unlock()
			mt.roster(2, true, "")
		},
	} {
		t.Run(name, func(t *testing.T) {
			mt := newMoveTest(t)
			a := mt.start()
			change(mt)
			for n := 0; n < 3; { // through the refresh after the roster
				if mt, _ := stun.StunMessageType(a.next(t)); mt == stun.MsgAllocateRequest {
					n++
				}
			}
			if len(mt.dials[relayB]) != 0 {
				t.Fatal("the media left its relay")
			}
		})
	}
}

// A 1:1 call's media has one relay: allocate, ping, then RTP; the same allocate and a ping
// every second; relay data that comes later moves nothing; a hangup ends it.
func TestDirectCallKeepsItsRelay(t *testing.T) {
	mt := newMoveTest(t)
	mt.eng.mu.Lock()
	m := mt.eng.calls["CID"]
	m.group, m.callKey, m.from = false, iota32(), types.NewJID("CID", "call")
	rd, err := groupRelayData(groupCallUpdate{Relay: testRelay(1, relayA)})
	if err != nil {
		t.Fatal(err)
	}
	m.relay = rd
	mt.eng.mu.Unlock()
	mt.eng.maybeStartMedia("CID")
	a := mt.up(relayA)
	allocate, ping, media := a.next(t), a.next(t), a.next(t)
	if token, _ := allocateContent(allocate); token != "token of "+relayA || ping[0] != 0x08 || ping[1] != 0x01 ||
		relay.ClassifyRelayPacket(media) != relay.RelayPacketRtp {
		t.Fatalf("the call starts with %x, %x, %x", allocate, ping, media)
	}
	mt.eng.mu.Lock()
	m.relay, _ = groupRelayData(groupCallUpdate{Relay: testRelay(2, relayB)})
	mt.eng.mu.Unlock()
	for n := 0; n < 2; {
		if p := a.next(t); relay.ClassifyRelayPacket(p) == relay.RelayPacketStun {
			if !bytes.Equal(p, allocate) {
				t.Fatalf("keepalive %d sends %x", n, p)
			}
			for p = a.next(t); relay.ClassifyRelayPacket(p) != relay.RelayPacketStun; p = a.next(t) {
			}
			if len(p) != 20 || p[0] != 0x08 {
				t.Fatalf("keepalive %d has no ping: %x", n, p)
			}
			n++
		}
	}
	if len(mt.dials[relayB]) != 0 {
		t.Fatal("a 1:1 call dialled a second relay")
	}
	if err := mt.call.Hangup(); err != nil {
		t.Fatal(err)
	}
	mt.isClosed(a, "the relay")
	mt.endsWith("hangup")
	mt.terminates()
}

// ringingCall makes the test's call an incoming 1:1 call that nobody has answered, with its
// key.
func (mt *moveTest) ringingCall() *engineCall {
	mt.eng.mu.Lock()
	defer mt.eng.mu.Unlock()
	m := mt.eng.calls["CID"]
	m.group, m.direction, m.callKey, m.from = false, CallDirectionIncoming, iota32(), types.NewJID("CID", "call")
	mt.call.setPhase(CallPhaseRinging)
	return m
}

// relayStanza is a caller's stanza that names the relay on host.
func (mt *moveTest) relayStanza(host string) {
	mt.Helper()
	ip := net.ParseIP(host).To4()
	mt.eng.onRelay("CID", &waBinary.Node{Tag: "transport", Content: []waBinary.Node{{Tag: "relay", Content: []waBinary.Node{
		{Tag: "key", Content: []byte("key")},
		{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte("token of " + host)},
		{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": host, "token_id": "0", "auth_token_id": "0"}, Content: []byte(append(ip, 0x0d, 0x96))},
	}}}})
}

// ringsOn waits until the media is over and expects that the call rings on without a word
// to the caller.
func (mt *moveTest) ringsOn(m *engineCall) {
	mt.Helper()
	started := true
	for deadline := time.Now().Add(5 * time.Second); started && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		mt.eng.mu.Lock()
		started = m.started
		mt.eng.mu.Unlock()
	}
	mt.mediaGone()
	if started || mt.eng.lookup("CID") != m || len(mt.nodes) != 0 || len(mt.ended) != 0 {
		mt.Fatalf("after the loss of the media: started %t, %d stanzas sent, ended %d times", started, len(mt.nodes), len(mt.ended))
	}
}

// nextAudio is the next audio packet we sent to ch.
func (mt *moveTest) nextAudio(ch *fakeRelayChannel) (rtp.RtpHeader, []byte) {
	mt.Helper()
	for {
		if p := ch.next(mt.T); relay.ClassifyRelayPacket(p) == relay.RelayPacketRtp {
			h, _ := rtp.ParseRtpHeader(p)
			return h, p
		}
	}
}

// An incoming 1:1 call whose relay fails while it rings goes on ringing, also on the
// account's phone: no terminate, and the next relay stanza and Answer start the media anew.
// Once it is answered a lost relay ends it.
func TestRingingCallOutlivesItsRelay(t *testing.T) {
	mt := newMoveTest(t)
	m := mt.ringingCall()
	mt.relayStanza(relayA)
	mt.dialed(relayA).answer <- relayAnswer{err: errors.New("unreachable")}
	mt.ringsOn(m)

	mt.relayStanza(relayB)
	b := mt.up(relayB)
	mt.nextAudio(b)
	last, _ := mt.nextAudio(b)
	_ = b.Close()
	mt.ringsOn(m)
	for len(b.sent) > 0 {
		if p := <-b.sent; relay.ClassifyRelayPacket(p) == relay.RelayPacketRtp {
			last, _ = rtp.ParseRtpHeader(p)
		}
	}

	if err := mt.call.Answer(); err != nil {
		t.Fatal(err)
	}
	if node := <-mt.nodes; node.GetChildren()[0].Tag != "accept" {
		t.Fatalf("Answer sent %v", node)
	}
	b = mt.up(relayB)
	// The same key and SSRC: a sequence number must not come twice.
	first, _ := mt.nextAudio(b)
	if n := first.SequenceNumber - last.SequenceNumber; first.Ssrc != last.Ssrc || n < 1 || n > 2 {
		t.Fatalf("the audio starts again with packet %d after %d", first.SequenceNumber, last.SequenceNumber)
	}
	_ = b.Close()
	mt.endsWith("media_lost")
	mt.terminates()
}

// The relay may elect another device of the caller while no media runs: the media that
// Answer starts hears that one.
func TestRingingCallHearsThePeerElectedMeanwhile(t *testing.T) {
	mt := newMoveTest(t)
	m := mt.ringingCall()
	mt.relayStanza(relayA)
	a := mt.up(relayA)
	mt.nextAudio(a)
	_ = a.Close()
	mt.ringsOn(m)
	other := mediaTestJID("222", 9)
	mt.eng.mu.Lock()
	m.peerLID = other.String()
	mt.eng.mu.Unlock()
	heard := make(chan ParticipantAudioFrame, 8)
	mt.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f })
	if err := mt.call.Answer(); err != nil {
		t.Fatal(err)
	}
	a = mt.up(relayA)
	voice := newParticipantVoice(t, iota32(), mt.self, other, 440)
	for range 3 {
		a.toUs <- voice.packet(t)
	}
	select {
	case f := <-heard:
		if f.Device != other {
			t.Fatalf("heard %v, want %v", f.Device, other)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the elected device is not heard")
	}
}

// swappingChannel fails its Send because the link moved on during it.
type swappingChannel struct {
	*fakeRelayChannel
	swap func()
}

func (c swappingChannel) Send([]byte) (int, error) { c.swap(); return 0, errors.New("closed") }

// A sender ends at an error, so one that a move caused must not reach it.
func TestRelayLinkSendGoesOnWithTheNewChannel(t *testing.T) {
	link, next := newRelayLink(nil, nil), newFakeRelayChannel()
	link.ch = swappingChannel{newFakeRelayChannel(), func() { _ = link.replace(next, nil) }}
	if n, err := link.Send([]byte("x")); n != 1 || err != nil || len(next.sent) != 1 {
		t.Fatalf("Send = %d, %v, the new channel has %d packets", n, err, len(next.sent))
	}
	link.close(nil)
	if _, err := link.Send([]byte("x")); err == nil {
		t.Fatal("a closed link still sends")
	}
}

func TestGroupRelayListed(t *testing.T) {
	r := &groupCallRelay{Endpoints: []groupCallRelayEndpoint{
		{RelayName: "x", IPv4: relayA, Port: 3480},
		{RelayName: "x", IsFNA: true, IPv4: relayA, Port: 3478},
		{RelayName: "x", IPv4: relayA, Port: 3478},
	}}
	for _, tc := range []struct {
		name  string
		fna   bool
		host  string
		port  uint16
		entry int
		at    bool
	}{
		{"x", false, relayA, 3478, 2, true}, // the address decides, then name and FNA
		{"x", true, relayA, 3478, 1, true},
		{"x", true, relayA, 3480, 0, true},
		{"y", false, relayA, 3480, 0, true},
		{"x", false, relayB, 3478, 0, false},
		{"y", false, relayB, 3478, -1, false},
	} {
		entry, at := r.listed(&relayEndpoint{relayName: tc.name, isFNA: tc.fna, addresses: []relayAddress{{ipv4: tc.host, port: tc.port}}})
		var want *groupCallRelayEndpoint
		if tc.entry >= 0 {
			want = &r.Endpoints[tc.entry]
		}
		if entry != want || at != tc.at {
			t.Errorf("%+v: got %+v, %v", tc, entry, at)
		}
	}
}
