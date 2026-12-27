package meowcaller

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func testGroupEngine(callID string) (*engine, *Call, types.JID) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/676ebee3eca513b5348fab36cae5c560cc791238/datasheets/voip-group-invite-accept.md#L26-L45
	creator := types.NewJID("100", types.HiddenUserServer)
	client := &Client{log: zerolog.Nop()}
	eng := newEngine(client)
	client.eng = eng
	call := &Call{
		eng: eng, id: callID, peer: creator, phase: CallPhaseRinging,
		groupState: &GroupCallState{},
	}
	eng.calls[callID] = &engineCall{
		call: call, group: true, creator: creator,
		from: types.NewJID(callID, "call"), direction: CallDirectionIncoming,
	}
	return eng, call, creator
}

func TestGroupAnswerSendsImmediateCallScopedAccept(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/676ebee3eca513b5348fab36cae5c560cc791238/datasheets/voip-group-invite-accept.md#L26-L45
	eng, call, creator := testGroupEngine("GROUP")
	var sent waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = node
		return nil
	}

	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if call.State() != CallPhaseConnecting {
		t.Fatalf("phase = %d, want connecting", call.State())
	}
	if sent.AttrGetter().JID("to") != types.NewJID("GROUP", "call") {
		t.Fatalf("accept target = %s, want GROUP@call", sent.AttrGetter().JID("to"))
	}
	children := sent.GetChildren()
	if len(children) != 1 || children[0].Tag != "accept" {
		t.Fatalf("accept envelope = %#v", sent)
	}
	attrs := children[0].AttrGetter()
	if attrs.String("call-id") != "GROUP" || attrs.JID("call-creator") != creator {
		t.Fatalf("accept identity = %#v", children[0].Attrs)
	}
}

func TestInitialGroupAckPublishesAuthoritativeRoster(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/7cb6045001dafd2514f53e85cd8c3e419c13adbe/datasheets/voip-initial-group-call.md#L27-L33
	eng, call, creator := testGroupEngine("GROUP")
	eng.calls["GROUP"].direction = CallDirectionOutgoing
	participant := types.NewJID("200", types.HiddenUserServer)
	device := types.NewADJID("200", 0, 3)
	ack := &waBinary.Node{
		Tag: "ack",
		Attrs: waBinary.Attrs{
			"class": "call", "type": "offer", "id": "REQUEST",
		},
		Content: []waBinary.Node{{
			Tag: "group_info",
			Attrs: waBinary.Attrs{
				"call-id": "GROUP", "call-creator": creator,
				"transaction-id": "7", "connected-limit": "32",
				"media": "audio", "joinable": "1",
			},
			Content: []waBinary.Node{{
				Tag: "user",
				Attrs: waBinary.Attrs{
					"jid": participant, "state": "connected",
				},
				Content: []waBinary.Node{{
					Tag: "device",
					Attrs: waBinary.Attrs{
						"jid": device, "pid": "4",
					},
				}},
			}},
		}},
	}

	eng.onCallAck(ack)

	state, ok := call.GroupState()
	if !ok || state.TransactionID != 7 || len(state.Participants) != 1 {
		t.Fatalf("group state = %#v, present=%v", state, ok)
	}
	got := state.Participants[0]
	if got.JID != participant || got.State != "connected" ||
		len(got.Devices) != 1 || got.Devices[0].PID != 4 || !got.Devices[0].HasPID {
		t.Fatalf("participant state = %#v", got)
	}
}

func TestGroupStateMarksSelfAsGroupCallTargetsDoes(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L108-L115
	eng, call, creator := testGroupEngine("GROUP")
	eng.calls["GROUP"].direction = CallDirectionOutgoing
	selfPN := types.NewADJID("15550000001", 0, 4)
	selfLID := types.NewADJID("100000000000001", 0, 4)
	eng.c.ownGroupJIDs = func() []types.JID { return []types.JID{selfPN, selfLID} }
	member := types.NewJID("200", types.HiddenUserServer)
	user := func(jid types.JID, pn string, deviceUser string) waBinary.Node {
		attrs := waBinary.Attrs{"jid": jid, "state": "connected"}
		if pn != "" {
			attrs["user_pn"] = types.NewJID(pn, types.DefaultUserServer)
		}
		return waBinary.Node{Tag: "user", Attrs: attrs, Content: []waBinary.Node{{
			Tag: "device", Attrs: waBinary.Attrs{"jid": types.NewADJID(deviceUser, 0, 3), "pid": "4"},
		}}}
	}
	ack := &waBinary.Node{
		Tag:   "ack",
		Attrs: waBinary.Attrs{"class": "call", "type": "offer", "id": "REQUEST"},
		Content: []waBinary.Node{{
			Tag: "group_info",
			Attrs: waBinary.Attrs{
				"call-id": "GROUP", "call-creator": creator,
				"transaction-id": "7", "connected-limit": "32",
				"media": "audio", "joinable": "1",
			},
			Content: []waBinary.Node{
				user(selfLID.ToNonAD(), "", selfLID.User),
				user(member, "15550000002", member.User),
				user(types.NewJID("300", types.HiddenUserServer), selfPN.User, "300"),
			},
		}},
	}

	eng.onCallAck(ack)

	state, ok := call.GroupState()
	if !ok || len(state.Participants) != 3 {
		t.Fatalf("group state = %#v, present=%v", state, ok)
	}
	for i, want := range []bool{true, false, true} {
		if got := state.Participants[i].Self; got != want {
			t.Errorf("participant %d Self = %v, want %v", i, got, want)
		}
	}
	targets := remoteGroupCallTargets([]types.GroupParticipant{
		{JID: selfLID.ToNonAD(), LID: selfLID.ToNonAD()},
		{JID: member, LID: member},
		{JID: types.NewJID("300", types.HiddenUserServer), PhoneNumber: selfPN.ToNonAD()},
	}, eng.c.groupSelfJIDs())
	if len(targets) != 1 || targets[0] != member {
		t.Fatalf("targets = %v; the roster rule and Self disagree", targets)
	}
}

func TestUnknownCallControlsUpdateHandScreenAndWaitingRoom(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L31-L56
	eng, call, creator := testGroupEngine("GROUP")
	participant := types.NewJID("200", types.HiddenUserServer)
	call.setGroupState(GroupCallState{
		TransactionID: 1,
		Participants:  []GroupCallParticipant{{JID: participant}},
	})

	handNode := signaling.BuildRaiseHand(
		"GROUP", types.NewJID("GROUP", "call"), creator, "HAND", true,
	)
	handNode.Attrs["from"] = types.NewJID("GROUP", "call")
	handNode.Attrs["participant"] = participant
	handNode.Attrs["t"] = "1"
	eng.onUnknownCallEvent(&handNode)

	state, _ := call.GroupState()
	if !state.Participants[0].HandRaised {
		t.Fatal("remote hand state was not reflected in the group roster")
	}

	screenID := uint32(9)
	screenNode := signaling.BuildScreenShare(
		"GROUP", types.NewJID("GROUP", "call"), creator, "SCREEN",
		signaling.ScreenShareStarted, &screenID,
	)
	screenNode.Attrs["from"] = types.NewJID("GROUP", "call")
	screenNode.Attrs["participant"] = participant
	screenNode.Attrs["t"] = "2"
	eng.onUnknownCallEvent(&screenNode)
	shares := call.ScreenShares()
	if len(shares) != 1 || shares[0].Participant != participant ||
		!shares[0].Active || shares[0].ScreenShareID != screenID {
		t.Fatalf("screen shares = %#v", shares)
	}

	waitingUser := types.NewJID("300", types.HiddenUserServer)
	waitingNode := &waBinary.Node{
		Tag: "call",
		Attrs: waBinary.Attrs{
			"from": types.NewJID("GROUP", "call"), "id": "WAIT", "t": "3",
		},
		Content: []waBinary.Node{{
			Tag: "waiting_room_update",
			Attrs: waBinary.Attrs{
				"call-id": "GROUP", "call-creator": creator,
			},
			Content: []waBinary.Node{{
				Tag: "waiting_room",
				Attrs: waBinary.Attrs{
					"call-id": "GROUP", "call-creator": creator,
					"link-token": "TOKEN", "media": "audio",
					"enabled": "1", "is_admin": "1", "transaction-id": "8",
				},
				Content: []waBinary.Node{{
					Tag: "user",
					Attrs: waBinary.Attrs{
						"jid": waitingUser, "state": "waiting_room_joined",
					},
				}},
			}},
		}},
	}
	eng.onUnknownCallEvent(waitingNode)
	waiting, ok := call.WaitingRoomState()
	if !ok || !waiting.Enabled || !waiting.IsAdmin || waiting.TransactionID != 8 ||
		len(waiting.Users) != 1 || waiting.Users[0].JID != waitingUser {
		t.Fatalf("waiting room = %#v, present=%v", waiting, ok)
	}
}

func TestRawGroupControlSendsTypedAckWithoutUpstreamDoubleHandling(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L31-L56
	eng, call, creator := testGroupEngine("GROUP")
	participant := types.NewJID("200", types.HiddenUserServer)
	var sent waBinary.Node
	var order []string
	call.OnHandRaise(func(HandRaiseState) {
		order = append(order, "callback")
	})
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		order = append(order, "ack")
		sent = node
		return nil
	}
	node := signaling.BuildRaiseHand(
		"GROUP", types.NewJID("GROUP", "call"), creator, "HAND", true,
	)
	node.Attrs["from"] = types.NewJID("GROUP", "call")
	node.Attrs["participant"] = participant
	node.Attrs["t"] = "1"

	if !eng.onCallRaw(&node) {
		t.Fatal("known raw group control was passed to upstream for a second handling")
	}
	attrs := sent.AttrGetter()
	if sent.Tag != "ack" || attrs.String("class") != "call" ||
		attrs.String("type") != "user_action" || attrs.String("id") != "HAND" ||
		attrs.JID("participant") != participant {
		t.Fatalf("typed ack = %#v", sent)
	}
	if len(order) != 2 || order[0] != "ack" || order[1] != "callback" {
		t.Fatalf("group control order = %v, want [ack callback]", order)
	}
}

func TestLateGroupUpdateDoesNotRecreateEndedCall(t *testing.T) {
	eng, _, creator := testGroupEngine("GROUP")
	eng.finishCall("GROUP", "test")
	applied := eng.applyGroupUpdate(groupCallUpdate{
		CallID:        "GROUP",
		CallCreator:   creator,
		TransactionID: 1,
	})
	if applied {
		t.Fatal("late group update was applied")
	}
	eng.mu.Lock()
	_, exists := eng.calls["GROUP"]
	eng.mu.Unlock()
	if exists {
		t.Fatal("late group update recreated a ghost call")
	}
}

func TestDirectCallInviteRosterUsesNegotiatedActiveDevices(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/1ebd064663ac336ff3d1fc65d9baa974148fe73e/datasheets/voip-group-participant-invite.md#L36-L72
	eng, call, creator := testGroupEngine("DIRECT")
	self := types.NewADJID("100", 0, 14)
	peer := types.NewADJID("200", 0, 3)
	call.setPhase(CallPhaseActive)
	m := eng.calls["DIRECT"]
	m.group = false
	m.groupUpdate = nil
	m.selfLID = self.String()
	m.peerLID = peer.String()
	m.creator = creator
	m.localVideo = true
	m.inviteSelfDevice = groupCallDevice{
		JID: self, CapabilityVersion: 1, Capability: []byte{1, 2, 3},
	}
	m.invitePeerDevice = groupCallDevice{
		JID: peer, CapabilityVersion: 1, Capability: []byte{4, 5, 6},
	}

	gotCreator, participants, video, err := eng.groupInviteRoster("DIRECT")
	if err != nil {
		t.Fatalf("groupInviteRoster: %v", err)
	}
	if gotCreator != creator || !video || len(participants) != 2 {
		t.Fatalf("roster header = (%s, %v, %d)", gotCreator, video, len(participants))
	}
	if participants[0].JID != self.ToNonAD() ||
		participants[0].Devices[0].JID != self ||
		participants[1].JID != peer.ToNonAD() ||
		participants[1].Devices[0].JID != peer {
		t.Fatalf("direct invite roster = %#v", participants)
	}
	m.invitePeerDevice.Capability[0] = 0xff
	if participants[1].Devices[0].Capability[0] != 4 {
		t.Fatal("public signaling roster aliases retained capability bytes")
	}
}

func TestInviteDeviceCapabilityCopiesNegotiatedValue(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/1ebd064663ac336ff3d1fc65d9baa974148fe73e/datasheets/voip-group-participant-invite.md#L36-L72
	device := types.NewADJID("200", 0, 3)
	raw := []byte{1, 5, 0xf7, 9}
	node := &waBinary.Node{
		Tag: "preaccept",
		Content: []waBinary.Node{{
			Tag: "capability", Attrs: waBinary.Attrs{"ver": "1"}, Content: raw,
		}},
	}
	got, ok := inviteDeviceCapability(device, node)
	if !ok || got.JID != device || got.CapabilityVersion != 1 {
		t.Fatalf("negotiated capability = %#v, present=%v", got, ok)
	}
	raw[0] = 0xff
	if got.Capability[0] != 1 {
		t.Fatal("negotiated capability aliases stanza bytes")
	}
}

// testGroupInvite is testGroupEngine's incoming group call with our own LID, a debug
// logger into the returned buffer and a sendCallNode that records every node.
func testGroupInvite() (*engine, *Call, types.JID, *bytes.Buffer, *[]waBinary.Node) {
	eng, call, creator := testGroupEngine("GROUP")
	var buf bytes.Buffer
	eng.c.log = zerolog.New(zerolog.SyncWriter(&buf)).Level(zerolog.DebugLevel)
	self := types.NewJID("1", types.HiddenUserServer)
	eng.c.wa = &whatsmeow.Client{Store: &store.Device{LID: self}}
	eng.calls["GROUP"].selfLID = self.String()
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	return eng, call, creator, &buf, &sent
}

// rekeyGroupUpdate is a <call><group_update> whose roster, just us, asks for a new key epoch.
func rekeyGroupUpdate(creator types.JID, transactionID string) *waBinary.Node {
	return &waBinary.Node{
		Tag: "call",
		Attrs: waBinary.Attrs{
			"from": types.NewJID("GROUP", "call"), "id": "UPDATE" + transactionID, "t": "1",
		},
		Content: []waBinary.Node{{
			Tag:   "group_update",
			Attrs: waBinary.Attrs{"call-id": "GROUP", "call-creator": creator},
			Content: []waBinary.Node{{
				Tag: "group_info",
				Attrs: waBinary.Attrs{
					"call-id": "GROUP", "call-creator": creator,
					"transaction-id": transactionID, "connected-limit": "32",
					"media": "audio", "rekey": "1",
				},
				Content: []waBinary.Node{{
					Tag:     "user",
					Attrs:   waBinary.Attrs{"jid": types.NewJID("1", types.HiddenUserServer), "state": "connected"},
					Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"jid": types.NewJID("1", types.HiddenUserServer)}}},
				}},
			}},
		}},
	}
}

func TestUnansweredGroupInviteStartsNoMedia(t *testing.T) {
	eng, call, _, buf, _ := testGroupInvite()
	m := eng.calls["GROUP"]
	m.hasGroupEpoch = true
	m.groupRawEpoch = make([]byte, 32)
	// A relay without a usable endpoint: past the answer gate, groupRelayData is the
	// next prerequisite, so the test sees the gate open without dialling a relay.
	m.groupUpdate = &groupCallUpdate{CallID: "GROUP", Relay: &groupCallRelay{}}

	eng.maybeStartMedia("GROUP")
	if m.started || !strings.Contains(buf.String(), "group media waits for Answer") {
		t.Fatalf("unanswered invite: started=%v, log:\n%s", m.started, buf)
	}
	buf.Reset()
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if strings.Contains(buf.String(), "waits for Answer") ||
		!strings.Contains(buf.String(), "group media is waiting for an authoritative relay") {
		t.Fatalf("answered invite did not pass the answer gate, log:\n%s", buf)
	}
}

func TestOutgoingGroupCallMediaSkipsAnswerGate(t *testing.T) {
	eng, _, _, buf, _ := testGroupInvite()
	m := eng.calls["GROUP"]
	m.direction = CallDirectionOutgoing
	m.hasGroupEpoch = true
	m.groupRawEpoch = make([]byte, 32)
	m.groupUpdate = &groupCallUpdate{CallID: "GROUP", Relay: &groupCallRelay{}}

	eng.maybeStartMedia("GROUP")
	if strings.Contains(buf.String(), "waits for Answer") ||
		!strings.Contains(buf.String(), "group media is waiting for an authoritative relay") {
		t.Fatalf("outgoing group call met the answer gate, log:\n%s", buf)
	}
}

func TestUnansweredGroupInviteSendsNoRekey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng, call, creator, buf, sent := testGroupInvite()

		eng.onUnknownCallEvent(rekeyGroupUpdate(creator, "2"))
		if state, _ := call.GroupState(); state.TransactionID != 2 {
			t.Fatalf("roster transaction = %d, want 2 (the update still applies)", state.TransactionID)
		}
		if len(*sent) != 0 || strings.Contains(buf.String(), "group rekey fanout failed") ||
			!strings.Contains(buf.String(), "group rekey request not answered") {
			t.Fatalf("unanswered invite: %d nodes sent, log:\n%s", len(*sent), buf)
		}

		if err := call.Answer(); err != nil {
			t.Fatalf("Answer: %v", err)
		}
		synctest.Wait() // the fan-out for the roster's request
		buf.Reset()
		// The roster has no other connected device, so the fanout that now runs stops
		// with its own error before it encrypts anything.
		eng.onUnknownCallEvent(rekeyGroupUpdate(creator, "3"))
		if !strings.Contains(buf.String(), "group rekey has no remote connected devices") {
			t.Fatalf("answered invite did not fan out the requested epoch, log:\n%s", buf)
		}
	})
}

func TestGroupRekeyRequestedBeforeAnswerFansOutAtAnswer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group bool
	}{
		{"group invite", true},
		// The caller adds someone while the 1:1 call still rings at us.
		{"1:1 call that turns group while ringing", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				eng, call, creator, buf, sent := testGroupInvite()
				eng.calls["GROUP"].group = tc.group
				eng.onUnknownCallEvent(rekeyGroupUpdate(creator, "2"))
				eng.onUnknownCallEvent(rekeyGroupUpdate(creator, "3"))
				m := eng.calls["GROUP"]
				if len(*sent) != 0 || !m.asksForGroupKey(3) ||
					strings.Contains(buf.String(), "group rekey has no remote connected devices") {
					t.Fatalf("unanswered call: %d nodes sent, still asked %v, log:\n%s", len(*sent), m.asksForGroupKey(3), buf)
				}

				buf.Reset()
				if err := call.Answer(); err != nil {
					t.Fatalf("Answer: %v", err)
				}
				synctest.Wait()
				// The roster has no other connected device, so the fanout stops with its own error
				// before it encrypts anything.
				if strings.Count(buf.String(), "group rekey has no remote connected devices") != 1 {
					t.Fatalf("Answer did not fan out the request once, log:\n%s", buf)
				}
			})
		})
	}
}

func TestOutgoingGroupCallFansOutRekey(t *testing.T) {
	eng, _, creator, buf, _ := testGroupInvite()
	eng.calls["GROUP"].direction = CallDirectionOutgoing

	eng.onUnknownCallEvent(rekeyGroupUpdate(creator, "2"))
	if strings.Contains(buf.String(), "group rekey request not answered") ||
		!strings.Contains(buf.String(), "group rekey has no remote connected devices") {
		t.Fatalf("outgoing group call skipped the fanout, log:\n%s", buf)
	}
}

func TestAnsweredDirectCallThatTurnsGroupFansOutRekey(t *testing.T) {
	// A 1:1 call becomes a group call in place when the peer adds someone
	// (applyGroupUpdate sets group); Answer's 1:1 branch already answered it.
	eng, call, creator, buf, _ := testGroupInvite()
	eng.calls["GROUP"].group = false
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}

	eng.onUnknownCallEvent(rekeyGroupUpdate(creator, "2"))
	if !eng.calls["GROUP"].group || strings.Contains(buf.String(), "group rekey request not answered") ||
		!strings.Contains(buf.String(), "group rekey has no remote connected devices") {
		t.Fatalf("escalated 1:1 call skipped the fanout, log:\n%s", buf)
	}
}

// twoMemberRoster is a roster of us and one other member, both connected, at
// transactionID. A roster with PIDs gives us 1 and the other member 2.
func twoMemberRoster(creator types.JID, transactionID uint32, withPIDs bool) groupCallUpdate {
	self, peer := mediaTestJID("1", 2), mediaTestJID("400", 5)
	return groupCallUpdate{
		CallID: "GROUP", CallCreator: creator, TransactionID: transactionID,
		Participants: []groupCallParticipant{
			{JID: self.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: self, PID: 1, HasPID: withPIDs}}},
			{JID: peer.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: peer, PID: 2, HasPID: withPIDs}}},
		},
	}
}

// testGroupReceivers gives the engine's call a media registry, as a running call has one.
func testGroupReceivers(t *testing.T, eng *engine) *participantReceiveRegistry {
	t.Helper()
	registry, err := newParticipantReceiveRegistry("GROUP", iota32(), "1:2@lid", "100@lid", nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	eng.calls["GROUP"].groupReceivers = registry
	return registry
}

// An update that repeats the committed transaction brings the PIDs and the relay the first
// one lacked, to the engine, the media registry and the call's state; an older one only a
// newer relay.
func TestGroupUpdateAtOrBelowTheCommittedTransaction(t *testing.T) {
	eng, call, creator := testGroupEngine("GROUP")
	registry := testGroupReceivers(t, eng)
	states := 0
	call.OnGroupState(func(GroupCallState) { states++ })
	states = 0 // the replay
	if !eng.applyGroupUpdate(twoMemberRoster(creator, 4, false)) {
		t.Fatal("first roster was not applied")
	}

	complete := twoMemberRoster(creator, 4, true)
	complete.Relay = &groupCallRelay{TransactionID: 1, Key: []byte("first")}
	if !eng.applyGroupUpdate(complete) {
		t.Fatal("the same transaction with PIDs and a relay was dropped")
	}
	committed := eng.calls["GROUP"].groupUpdate
	if committed.Relay == nil || !committed.Participants[1].Devices[0].HasPID {
		t.Fatalf("committed roster misses the relay or the PID: %+v", committed)
	}
	if registry.byPID[2] == nil {
		t.Error("the media registry did not get the completed member")
	}
	if state, _ := call.GroupState(); !state.Participants[1].Devices[0].HasPID || states != 2 {
		t.Errorf("group state after %d callbacks: %+v, want the PID after 2", states, state)
	}
	if eng.applyGroupUpdate(complete) || states != 2 {
		t.Error("a repeat without anything new was applied")
	}

	older := twoMemberRoster(creator, 3, true)
	older.Participants = older.Participants[:1]
	older.Relay = &groupCallRelay{TransactionID: 2, Key: []byte("second")}
	if !eng.applyGroupUpdate(older) {
		t.Fatal("an older update's newer relay was dropped")
	}
	committed = eng.calls["GROUP"].groupUpdate
	if string(committed.Relay.Key) != "second" || committed.TransactionID != 4 || len(committed.Participants) != 2 {
		t.Fatalf("older update: %+v, want its relay and the roster kept", committed)
	}
	older.Relay = &groupCallRelay{TransactionID: 1, Key: []byte("first")}
	if eng.applyGroupUpdate(older) {
		t.Error("an older update's older relay was applied")
	}
	eng.calls["GROUP"].groupUpdate.Participants[1].Devices[0].HasPID = false
	if eng.applyGroupUpdate(twoMemberRoster(creator, 3, true)) {
		t.Error("an older update's PID was applied")
	}
}

// A newer update may be partial: what it leaves out (a connected device's PID, the relay)
// stays, so the member stays audible and media can start. What it states wins, and a
// member it no longer lists is gone.
func TestPartialGroupUpdateKeepsPIDsAndRelay(t *testing.T) {
	eng, call, creator := testGroupEngine("GROUP")
	registry := testGroupReceivers(t, eng)
	first := twoMemberRoster(creator, 4, true)
	first.Relay = &groupCallRelay{TransactionID: 2, Key: []byte("first")}
	eng.applyGroupUpdate(first)
	peer := registry.byPID[2]

	partial := twoMemberRoster(creator, 5, false)
	partial.Participants = append(partial.Participants, groupCallParticipant{
		JID: types.NewJID("500", types.HiddenUserServer), State: "connected",
		Devices: []groupCallDevice{{JID: types.NewADJID("500", 0, 1), PID: 3, HasPID: true}},
	})
	if !eng.applyGroupUpdate(partial) {
		t.Fatal("newer partial roster was not applied")
	}
	committed := eng.calls["GROUP"].groupUpdate
	if committed.TransactionID != 5 || len(committed.Participants) != 3 || committed.Relay == nil {
		t.Fatalf("committed %+v, want the newer roster with the held relay", committed)
	}
	if peer == nil || registry.byPID[2] != peer || registry.byPID[3] == nil {
		t.Errorf("media registry PIDs %v, want the held member and the new one", registry.byPID)
	}
	if state, _ := call.GroupState(); !state.Participants[1].Devices[0].HasPID {
		t.Errorf("group state lost the PID: %+v", state)
	}

	// A relay of an older allocation does not come back; one of the same or a newer does.
	for _, tc := range []struct {
		transactionID, relayTransactionID uint32
		key, want                         string
	}{{6, 1, "older", "first"}, {7, 2, "same", "same"}, {8, 3, "newer", "newer"}} {
		next := twoMemberRoster(creator, tc.transactionID, false)
		next.Relay = &groupCallRelay{TransactionID: tc.relayTransactionID, Key: []byte(tc.key)}
		eng.applyGroupUpdate(next)
		if got := string(eng.calls["GROUP"].groupUpdate.Relay.Key); got != tc.want {
			t.Errorf("relay %q after the %s one, want %q", got, tc.key, tc.want)
		}
	}

	moved := twoMemberRoster(creator, 9, false)
	moved.Participants[1].Devices[0].PID, moved.Participants[1].Devices[0].HasPID = 7, true
	eng.applyGroupUpdate(moved)
	if registry.byPID[7] != peer || registry.byPID[2] != nil {
		t.Errorf("media registry PIDs %v, want the stated PID 7", registry.byPID)
	}
	gone := twoMemberRoster(creator, 10, false)
	gone.Participants = gone.Participants[:1]
	eng.applyGroupUpdate(gone)
	if got := eng.calls["GROUP"].groupUpdate.Participants; len(got) != 1 {
		t.Errorf("a member the newer roster left out stayed: %+v", got)
	}
}

func TestFillGroupPIDsKeepsHeldPIDs(t *testing.T) {
	creator := types.NewJID("100", types.HiddenUserServer)
	to := twoMemberRoster(creator, 4, false)
	to.Participants[0].Devices[0].PID, to.Participants[0].Devices[0].HasPID = 2, true
	if from := twoMemberRoster(creator, 4, true); fillGroupPIDs(&to, from) {
		t.Fatalf("filled a held PID or used one twice: %+v", to.Participants)
	}
	to.Participants[0].Devices[0].PID = 1
	to.Participants[1].State = "invited"
	if from := twoMemberRoster(creator, 4, true); fillGroupPIDs(&to, from) {
		t.Fatalf("a member who is not connected got a PID: %+v", to.Participants)
	}
}

// rekeyMemberUpdate is rekeyGroupUpdate with another connected member, whose device has pid
// unless that is "".
func rekeyMemberUpdate(creator types.JID, transactionID, pid string) *waBinary.Node {
	update := rekeyGroupUpdate(creator, transactionID)
	device := waBinary.Attrs{"jid": types.NewADJID("400", 0, 5)}
	if pid != "" {
		device["pid"] = pid
	}
	info := &update.Content.([]waBinary.Node)[0].Content.([]waBinary.Node)[0]
	info.Content = append(info.Content.([]waBinary.Node), waBinary.Node{
		Tag:     "user",
		Attrs:   waBinary.Attrs{"jid": types.NewJID("400", types.HiddenUserServer), "state": "connected"},
		Content: []waBinary.Node{{Tag: "device", Attrs: device}},
	})
	return update
}

// A rekey request that repeats the committed transaction is answered with the PIDs it
// brought, once: not again while it is being answered or once its epoch is installed.
func TestRepeatedGroupRekeyRequest(t *testing.T) {
	const noDevices, encrypting = "group rekey has no remote connected devices", "encrypt: "
	eng, _, creator, buf, _ := testGroupInvite()
	// Without a Signal session the fan-out ends at the first device it encrypts for.
	eng.c.wa = whatsmeow.NewClient(store.NoopDevice, waLog.Noop)
	m := eng.calls["GROUP"]
	m.direction = CallDirectionOutgoing

	eng.onUnknownCallEvent(rekeyMemberUpdate(creator, "2", ""))
	if strings.Count(buf.String(), noDevices) != 1 {
		t.Fatalf("request without PIDs, log:\n%s", buf)
	}
	eng.onUnknownCallEvent(rekeyMemberUpdate(creator, "2", "2"))
	if strings.Count(buf.String(), encrypting) != 1 {
		t.Fatalf("the repeated request was not answered from the completed roster, log:\n%s", buf)
	}

	for _, tc := range []struct {
		name          string
		transactionID string
		claimed       uint32
		epoch         bool
		answered      bool
	}{
		{"no epoch came of it", "2", 0, false, true},
		{"being answered", "2", 2, false, false},
		{"epoch installed", "2", 0, true, false},
		{"stale", "1", 0, false, false},
	} {
		m.groupRekeyTxID, m.hasGroupEpoch, m.groupEpochTxID = tc.claimed, tc.epoch, 2
		buf.Reset()
		eng.onUnknownCallEvent(rekeyMemberUpdate(creator, tc.transactionID, "2"))
		if got := strings.Contains(buf.String(), encrypting); got != tc.answered {
			t.Errorf("%s: answered %v, want %v, log:\n%s", tc.name, got, tc.answered, buf)
		}
	}
}

// Answer answers a request made while the call rang with the PIDs its repeat brought, and
// claims it, so that another repeat does not key the call a second time.
func TestGroupRekeyAtAnswerIsCompletedAndClaimed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng, call, creator, buf, _ := testGroupInvite()
		m := eng.calls["GROUP"]
		encrypted := 0
		eng.encryptCallKey = func(context.Context, types.JID, []byte) ([]byte, string, bool, error) {
			encrypted++
			time.Sleep(time.Second)
			return nil, "", false, errors.New("no session")
		}
		eng.onUnknownCallEvent(rekeyMemberUpdate(creator, "2", ""))
		eng.onUnknownCallEvent(rekeyMemberUpdate(creator, "2", "2"))
		if err := call.Answer(); err != nil {
			t.Fatalf("Answer: %v", err)
		}
		synctest.Wait()
		eng.onUnknownCallEvent(rekeyMemberUpdate(creator, "2", "2"))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if encrypted != 1 || m.groupRekeyTxID != 0 {
			t.Fatalf("encrypted %d times, want once; claim %d, log:\n%s", encrypted, m.groupRekeyTxID, buf)
		}
	})
}

func TestVideoGroupAnswerAcceptsWithVideo(t *testing.T) {
	eng, call, _ := testGroupEngine("GROUP")
	eng.calls["GROUP"].localVideo = true
	eng.calls["GROUP"].remoteVideo = true
	var sent waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = node
		return nil
	}
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	accept := sent.GetChildren()[0]
	if _, ok := accept.GetOptionalChildByTag("video"); !ok {
		t.Fatal("a video group invite was accepted audio-only")
	}
}
