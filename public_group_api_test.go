package meowcaller

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestGroupStateSnapshotsOwnNestedSlicesAndRejectStaleTransactions(t *testing.T) {
	participant := types.NewJID("100", types.HiddenUserServer)
	call := &Call{}
	state := GroupCallState{
		TransactionID: 2,
		Participants: []GroupCallParticipant{{
			JID: participant,
			Devices: []GroupCallDevice{{
				JID: types.NewADJID("100", 0, 1),
				PID: 7, HasPID: true,
			}},
		}},
	}
	call.setGroupState(state)

	state.Participants[0].Devices[0].PID = 99
	snapshot, ok := call.GroupState()
	if !ok || snapshot.Participants[0].Devices[0].PID != 7 {
		t.Fatalf("group snapshot aliases caller memory: %#v", snapshot)
	}
	snapshot.Participants[0].Devices[0].PID = 42
	again, _ := call.GroupState()
	if again.Participants[0].Devices[0].PID != 7 {
		t.Fatalf("group snapshot aliases stored state: %#v", again)
	}

	call.setGroupState(GroupCallState{TransactionID: 1})
	again, _ = call.GroupState()
	if again.TransactionID != 2 {
		t.Fatalf("stale transaction replaced state: %#v", again)
	}
}

func TestGroupStateAndWaitingRoomListenersReplayCurrentSnapshots(t *testing.T) {
	call := &Call{}
	call.setGroupState(GroupCallState{TransactionID: 4})
	call.setWaitingRoomState(WaitingRoomState{
		Enabled: true, TransactionID: 8,
		Users: []WaitingRoomUser{{State: "waiting_room_joined"}},
	})

	var groupTransaction uint32
	call.OnGroupState(func(state GroupCallState) {
		groupTransaction = state.TransactionID
	})
	var waiting WaitingRoomState
	call.OnWaitingRoomState(func(state WaitingRoomState) {
		waiting = state
	})

	if groupTransaction != 4 {
		t.Fatalf("group replay transaction = %d, want 4", groupTransaction)
	}
	if waiting.TransactionID != 8 || !waiting.Enabled || len(waiting.Users) != 1 {
		t.Fatalf("waiting-room replay = %#v", waiting)
	}
}

func TestGroupAndWaitingRoomListenersAllowReentrantStateChanges(t *testing.T) {
	call := &Call{}
	groupTransactions := make([]uint32, 0, 2)
	call.OnGroupState(func(state GroupCallState) {
		groupTransactions = append(groupTransactions, state.TransactionID)
		if state.TransactionID == 1 {
			call.setGroupState(GroupCallState{TransactionID: 2})
		}
	})
	call.setGroupState(GroupCallState{TransactionID: 1})
	if len(groupTransactions) != 2 || !bytes.Equal(
		[]byte{byte(groupTransactions[0]), byte(groupTransactions[1])}, []byte{1, 2},
	) {
		t.Fatalf("reentrant group transactions = %v", groupTransactions)
	}

	waitingStates := make([]bool, 0, 2)
	call.OnWaitingRoomState(func(state WaitingRoomState) {
		waitingStates = append(waitingStates, state.InWaitingRoom)
		if state.InWaitingRoom {
			call.setWaitingRoomAdmission()
		}
	})
	call.setWaitingRoomState(WaitingRoomState{
		InWaitingRoom: true,
		TransactionID: 1,
	})
	if len(waitingStates) != 2 || !waitingStates[0] || waitingStates[1] {
		t.Fatalf("reentrant waiting-room states = %v", waitingStates)
	}
}

func TestAuthoritativeTransactionZeroReplacesSeededGroupState(t *testing.T) {
	call := &Call{
		groupState: &GroupCallState{
			Participants: []GroupCallParticipant{{State: "selected"}},
		},
	}
	call.setGroupState(GroupCallState{
		Participants: []GroupCallParticipant{{State: "connected"}},
	})
	state, ok := call.GroupState()
	if !ok || len(state.Participants) != 1 || state.Participants[0].State != "connected" {
		t.Fatalf("transaction-zero authoritative state = %#v", state)
	}
}

func TestHandAndScreenShareStateUpdatesPublicSnapshots(t *testing.T) {
	participant := types.NewJID("200", types.HiddenUserServer)
	call := &Call{
		groupState: &GroupCallState{
			TransactionID: 1,
			Participants:  []GroupCallParticipant{{JID: participant}},
		},
	}
	var hand HandRaiseState
	var screen ScreenShareState
	call.OnHandRaise(func(state HandRaiseState) { hand = state })
	call.OnScreenShare(func(state ScreenShareState) { screen = state })

	call.dispatchHandRaise(HandRaiseState{Participant: participant, Raised: true})
	call.dispatchScreenShare(ScreenShareState{
		Participant: participant, Active: true, Version: 2,
		ScreenShareID: 1, HasScreenShareID: true,
	})

	group, _ := call.GroupState()
	if !group.Participants[0].HandRaised || !hand.Raised {
		t.Fatalf("hand state not reflected in roster: %#v, %#v", group, hand)
	}
	shares := call.ScreenShares()
	if len(shares) != 1 || shares[0].Participant != participant ||
		shares[0].ScreenShareID != 1 || screen.Version != 2 {
		t.Fatalf("screen-share state = %#v, callback = %#v", shares, screen)
	}

	call.dispatchScreenShare(ScreenShareState{Participant: participant})
	if shares = call.ScreenShares(); len(shares) != 0 {
		t.Fatalf("stopped screen share remained active: %#v", shares)
	}
}

func TestParticipantVideoFrameCallbackOwnsAccessUnit(t *testing.T) {
	call := &Call{}
	var got ParticipantVideoFrame
	call.OnParticipantVideoFrame(func(frame ParticipantVideoFrame) {
		got = frame
	})
	accessUnit := []byte{0, 0, 0, 1, 0x65, 1}
	want := ParticipantVideoFrame{
		ParticipantID: "300:4@lid",
		Sender:        types.NewJID("300", types.HiddenUserServer),
		Device:        types.NewADJID("300", 0, 4),
		PID:           9,
		HasPID:        true,
		SSRC:          0x12345678,
		Orientation:   3,
		AccessUnit:    accessUnit,
	}
	if !call.dispatchParticipantVideoFrame(want) {
		t.Fatal("participant video callback was not dispatched")
	}
	accessUnit[4] = 0
	if !bytes.Equal(got.AccessUnit, []byte{0, 0, 0, 1, 0x65, 1}) {
		t.Fatalf("participant frame aliases media buffer: %x", got.AccessUnit)
	}
	if got.ParticipantID != want.ParticipantID || got.Device != want.Device ||
		got.PID != want.PID || got.SSRC != want.SSRC {
		t.Fatalf("participant frame metadata = %#v, want %#v", got, want)
	}
}

func TestCallLinkTokenNormalizationAndPublicURL(t *testing.T) {
	token, err := normalizeCallLinkToken("https://call.whatsapp.com/video/TOKEN")
	if err != nil || token != "TOKEN" {
		t.Fatalf("normalize URL = (%q, %v)", token, err)
	}
	link := publicCallLink(token, callLinkMediaVideo)
	if link.URL != "https://call.whatsapp.com/video/TOKEN" || !link.Video {
		t.Fatalf("public link = %#v", link)
	}
	for _, invalid := range []string{"", "audio/TOKEN", "http://call.whatsapp.com/audio/TOKEN"} {
		if _, err = normalizeCallLinkToken(invalid); err == nil {
			t.Fatalf("accepted invalid call link %q", invalid)
		}
	}
}

func TestRemoteGroupCallTargetsExcludeSelfAndAliases(t *testing.T) {
	self := types.NewJID("1", types.HiddenUserServer)
	first := types.NewJID("2", types.HiddenUserServer)
	firstPN := types.NewJID("22", types.DefaultUserServer)
	second := types.NewJID("3", types.HiddenUserServer)
	phoneOnly := types.NewJID("4", types.DefaultUserServer)
	got := remoteGroupCallTargets(
		[]types.GroupParticipant{
			{JID: self, LID: self},
			{JID: first, LID: first, PhoneNumber: firstPN},
			{JID: firstPN, LID: first, PhoneNumber: firstPN},
			{JID: second, LID: second},
			{PhoneNumber: phoneOnly},
		},
		[]types.JID{self},
	)
	if len(got) != 3 ||
		got[0] != first ||
		got[1] != second ||
		got[2] != phoneOnly {
		t.Fatalf("remote targets = %v", got)
	}
}

func TestRemoteGroupCallTargetsPreferLIDAndDropSelfByAnyIdentity(t *testing.T) {
	selfPN := types.NewADJID("15550000001", 0, 7) // the session's device JID
	selfLID := types.NewJID("100000000000001", types.HiddenUserServer)
	memberPN := types.NewJID("15550000002", types.DefaultUserServer)
	memberLID := types.NewJID("100000000000002", types.HiddenUserServer)
	otherLID := types.NewJID("100000000000003", types.HiddenUserServer)
	pnOnly := types.NewJID("15550000004", types.DefaultUserServer)
	self := []types.JID{selfPN, selfLID}
	for _, tc := range []struct {
		name   string
		roster []types.GroupParticipant
		want   []types.JID
	}{{
		name: "PN-addressed group",
		roster: []types.GroupParticipant{
			{JID: selfPN.ToNonAD(), PhoneNumber: selfPN.ToNonAD(), LID: selfLID},
			{JID: memberPN, PhoneNumber: memberPN, LID: memberLID},
			{JID: otherLID, LID: otherLID},
			{JID: pnOnly, PhoneNumber: pnOnly},
		},
		want: []types.JID{memberLID, otherLID, pnOnly},
	}, {
		name: "LID-addressed group",
		roster: []types.GroupParticipant{
			{JID: selfLID, LID: selfLID, PhoneNumber: selfPN.ToNonAD()},
			{JID: memberLID, LID: memberLID, PhoneNumber: memberPN},
			{JID: otherLID, LID: otherLID},
			{PhoneNumber: pnOnly},
		},
		want: []types.JID{memberLID, otherLID, pnOnly},
	}, {
		// Self by its number alone; the member's first entry has no LID, its second
		// is the same member again.
		name: "self by PN only, member listed twice",
		roster: []types.GroupParticipant{
			{JID: selfPN.ToNonAD()},
			{JID: memberPN, PhoneNumber: memberPN},
			{JID: memberLID, LID: memberLID, PhoneNumber: memberPN},
			{LID: otherLID},
			{PhoneNumber: pnOnly},
		},
		want: []types.JID{memberPN, otherLID, pnOnly},
	}} {
		if got := remoteGroupCallTargets(tc.roster, self); !slices.Equal(got, tc.want) {
			t.Errorf("%s: targets = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestGroupCallTargetsReadsRosterOnce(t *testing.T) {
	selfLID := types.NewJID("100000000000001", types.HiddenUserServer)
	memberLID := types.NewJID("100000000000002", types.HiddenUserServer)
	memberPN := types.NewJID("15550000002", types.DefaultUserServer)
	var asked []types.JID
	c := &Client{
		getGroupInfo: func(_ context.Context, group types.JID) (*types.GroupInfo, error) {
			asked = append(asked, group)
			return &types.GroupInfo{Participants: []types.GroupParticipant{
				{JID: selfLID, LID: selfLID},
				{JID: memberPN, PhoneNumber: memberPN, LID: memberLID},
			}}, nil
		},
		ownGroupJIDs: func() []types.JID { return []types.JID{selfLID} },
	}
	got, err := c.GroupCallTargets(context.Background(), "120363000000000001")
	if err != nil || !slices.Equal(got, []types.JID{memberLID}) {
		t.Fatalf("GroupCallTargets = %v, %v; want [%s]", got, err, memberLID)
	}
	if len(asked) != 1 || asked[0] != types.NewJID("120363000000000001", types.GroupServer) {
		t.Fatalf("roster lookups = %v", asked)
	}
	if _, err = c.GroupCallTargets(context.Background(), "15550000002@s.whatsapp.net"); err == nil {
		t.Fatal("a user JID was taken as a group")
	}
	lookupErr := errors.New("roster IQ failed")
	c.getGroupInfo = func(context.Context, types.JID) (*types.GroupInfo, error) { return nil, lookupErr }
	if _, err = c.GroupCallTargets(context.Background(), "120363000000000001@g.us"); !errors.Is(err, lookupErr) {
		t.Fatalf("lookup error = %v, want it wrapped", err)
	}
}

func TestGroupCallBoundErrors(t *testing.T) {
	self := types.NewJID("100000000000001", types.HiddenUserServer)
	c := &Client{wa: &whatsmeow.Client{Store: &store.Device{LID: self}}}
	c.eng = &engine{c: c, calls: map[string]*engineCall{}}
	targets := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = types.NewJID(strconv.Itoa(100000000000100+i), types.HiddenUserServer).String()
		}
		return out
	}
	if MinGroupCallTargets != 2 || MaxGroupCallTargets != 31 ||
		ErrGroupTooLarge.Error() != "meowcaller: group call supports at most 31 remote targets" {
		t.Fatalf("bound %d..%d, %q", MinGroupCallTargets, MaxGroupCallTargets, ErrGroupTooLarge)
	}
	for n, want := range map[int]error{0: ErrGroupTooSmall, 1: ErrGroupTooSmall, 32: ErrGroupTooLarge} {
		if _, err := c.GroupCallWithOptions(context.Background(), targets(n), GroupCallOptions{}); !errors.Is(err, want) {
			t.Errorf("%d targets: err = %v, want %v", n, err, want)
		}
	}
	// A target listed twice counts once.
	twice := append(targets(1), targets(1)...)
	if _, err := c.GroupCallWithOptions(context.Background(), twice, GroupCallOptions{}); !errors.Is(err, ErrGroupTooSmall) {
		t.Errorf("one target twice: err = %v, want ErrGroupTooSmall", err)
	}
	for _, n := range []int{MinGroupCallTargets, MaxGroupCallTargets} {
		selected, err := c.eng.resolveGroupTargets(context.Background(), targets(n), self)
		if err != nil || len(selected) != n {
			t.Errorf("%d targets: %d selected, err = %v", n, len(selected), err)
		}
	}
	// GroupCallByIDWithOptions checks the same bound on the roster, with upstream's text.
	c.ownGroupJIDs = func() []types.JID { return []types.JID{self} }
	c.getGroupInfo = func(context.Context, types.JID) (*types.GroupInfo, error) {
		var roster []types.GroupParticipant
		for i := range MaxGroupCallTargets + 1 {
			roster = append(roster, types.GroupParticipant{LID: types.NewJID(strconv.Itoa(100000000000100+i), types.HiddenUserServer)})
		}
		return &types.GroupInfo{Participants: roster}, nil
	}
	_, err := c.GroupCallByIDWithOptions(context.Background(), "120363000000000001", GroupCallOptions{})
	if err == nil || err.Error() != "meowcaller: group call by ID has 32 remote members; at most 31 can be called" {
		t.Errorf("32 members by ID: err = %v", err)
	}
}

func TestWaitingRoomPhaseTransitions(t *testing.T) {
	session := NewOutgoingSession(
		"CALL",
		types.NewJID("2", types.HiddenUserServer),
		types.NewJID("1", types.HiddenUserServer),
	)
	if !session.TransitionTo(CallPhaseCalling) ||
		!session.TransitionTo(CallPhaseWaitingRoom) ||
		!session.TransitionTo(CallPhaseConnecting) {
		t.Fatalf("waiting-room transition stopped at %v", session.Phase())
	}
}
