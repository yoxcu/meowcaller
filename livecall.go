package meowcaller

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/signaling"
	"go.mau.fi/whatsmeow/types"
)

// Call is one live direct or group call. A direct call may become an ad-hoc group
// call through AddParticipant. All methods are safe for concurrent use.
type Call struct {
	eng  *engine
	id   string
	peer types.JID
	// groupInvite: a group call that we get into with an accept: its offer reached us, or we
	// join it while it runs. Declining it is told to WhatsApp, and so is leaving it once we
	// accepted it (engine.terminate).
	groupInvite bool

	mu             sync.Mutex
	phase          CallPhase
	player         *Player
	sink           AudioSink
	onReady        func()
	onEnd          func(reason string)
	onState        func(CallPhase)
	onPeerAccept   func()
	peerAccepted   bool
	acceptNotified bool
	onMuteState    func(muted bool)
	localMuted     bool
	muteAnnounced  bool
	// stateSendMu orders what this side says about its microphone and camera, so that
	// neither the initial announcement nor a repeat (repeatOurState) overtakes a later
	// change on the wire. Not under it: the camera-on that answers a peer's upgrade accept
	// (onVideoStanza).
	stateSendMu               sync.Mutex
	videoSink                 VideoSink
	onVideoState              func(VideoState)
	onVideoKeyframeRequest    func()
	onParticipantVideoFrame   func(ParticipantVideoFrame)
	onParticipantAudio        func(ParticipantAudioFrame)
	onReaction                func(CallReaction)
	groupState                *GroupCallState
	onGroupState              func(GroupCallState)
	groupCallbackGeneration   uint64
	groupSteps                []GroupStep
	waitingRoomState          *WaitingRoomState
	onWaitingRoomState        func(WaitingRoomState)
	waitingRoomGeneration     uint64
	waitingCallbackGeneration uint64
	notifyMu                  sync.Mutex
	notifyRunning             bool
	notifyQueue               []func()
	onHandRaise               func(HandRaiseState)
	handRaises                map[types.JID]bool
	onScreenShare             func(ScreenShareState)
	screenShares              map[types.JID]ScreenShareState
	// peerKeyframeWanted is set by RequestPeerKeyframe and cleared by the media loop
	// when it sends the PLI.
	peerKeyframeWanted atomic.Bool
	// participantKeyframes is the same for RequestParticipantKeyframe, by video SSRC.
	participantKeyframesMu sync.Mutex
	participantKeyframes   map[uint32]bool
	mediaPaused            atomic.Bool                             // SetMediaPaused
	videoReport            atomic.Pointer[rtp.RtcpReceptionReport] // VideoReport; nil: none
}

// GroupCallState is a sanitized group-call roster. Transaction zero may contain
// selected outgoing targets before the first authoritative server transaction.
type GroupCallState struct {
	TransactionID  uint32
	RekeyRequested bool
	Participants   []GroupCallParticipant
}

// GroupCallParticipant is one participant in an authoritative group-call roster.
type GroupCallParticipant struct {
	JID        types.JID
	PN         types.JID
	State      string
	HandRaised bool
	// Self marks this client's own account, matched by JID, phone number and LID as
	// GroupCallTargets leaves it out: an entry that is no remote member.
	Self    bool
	Devices []GroupCallDevice
}

// GroupCallDevice is one participant device selected or considered by WhatsApp.
type GroupCallDevice struct {
	JID      types.JID
	Platform string
	PID      uint32
	HasPID   bool
}

// CallReaction is a transient emoji reaction received over the call's RTC app-data stream.
// An empty Emoji with Removed set means the sender cleared their reaction.
type CallReaction struct {
	Emoji         string
	ParticipantID string
	Sender        types.JID
	Device        types.JID
	PID           uint32
	HasPID        bool
	Removed       bool
}

// WaitingRoomState is sanitized call-link admission state. It never exposes the link token.
type WaitingRoomState struct {
	Enabled       bool
	IsAdmin       bool
	InWaitingRoom bool
	TransactionID uint32
	Users         []WaitingRoomUser
}

// WaitingRoomUser is one user in the authoritative pending roster.
type WaitingRoomUser struct {
	JID   types.JID
	PN    types.JID
	State string
}

// HandRaiseState is one participant's persistent raised/lowered state.
type HandRaiseState struct {
	Participant types.JID
	Raised      bool
}

// ScreenShareState is one participant's independent screen-share state.
type ScreenShareState struct {
	Participant      types.JID
	Active           bool
	Version          uint32
	ScreenShareID    uint32
	HasScreenShareID bool
	Synthetic        bool
}

// ID returns the call-id (32 uppercase hex chars).
func (c *Call) ID() string { return c.id }

// Peer returns the remote party's LID.
func (c *Call) Peer() types.JID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer
}

// GroupState returns the latest group-call roster, if this is a group call.
func (c *Call) GroupState() (GroupCallState, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a95ab63017f996313ca7e4cfbbfb96fead1717a7/datasheets/api-group-call-state.md#L28-L72
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.groupState == nil {
		return GroupCallState{}, false
	}
	return cloneGroupCallState(*c.groupState), true
}

// OnGroupState registers a callback for group-call roster state. The latest
// cached state, including a selected-target seed, is replayed immediately.
func (c *Call) OnGroupState(fn func(GroupCallState)) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a95ab63017f996313ca7e4cfbbfb96fead1717a7/datasheets/api-group-call-state.md#L28-L72
	c.mu.Lock()
	c.onGroupState = fn
	c.groupCallbackGeneration++
	callbackGeneration := c.groupCallbackGeneration
	var replay *GroupCallState
	if fn != nil && c.groupState != nil {
		state := cloneGroupCallState(*c.groupState)
		replay = &state
	}
	c.mu.Unlock()
	if replay == nil {
		return
	}
	c.enqueueNotification(func() {
		c.mu.Lock()
		if c.groupCallbackGeneration != callbackGeneration ||
			c.onGroupState == nil {
			c.mu.Unlock()
			return
		}
		currentFn := c.onGroupState
		c.mu.Unlock()
		currentFn(*replay)
	})
}

func (c *Call) setGroupState(state GroupCallState) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a95ab63017f996313ca7e4cfbbfb96fead1717a7/datasheets/api-group-call-state.md#L58-L72
	stored := cloneGroupCallState(state)
	c.mu.Lock()
	if c.groupState != nil &&
		c.groupState.TransactionID != 0 &&
		state.TransactionID < c.groupState.TransactionID {
		c.mu.Unlock()
		return
	}
	for i := range stored.Participants {
		stored.Participants[i].HandRaised = c.handRaises[stored.Participants[i].JID.ToNonAD()]
	}
	c.groupState = &stored
	callbackGeneration := c.groupCallbackGeneration
	hasCallback := c.onGroupState != nil
	c.mu.Unlock()
	if !hasCallback {
		return
	}
	c.enqueueNotification(func() {
		c.mu.Lock()
		if c.groupCallbackGeneration != callbackGeneration ||
			c.onGroupState == nil {
			c.mu.Unlock()
			return
		}
		fn := c.onGroupState
		c.mu.Unlock()
		fn(cloneGroupCallState(stored))
	})
}

func groupCallStateFromUpdate(update groupCallUpdate, self []types.JID) GroupCallState {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a95ab63017f996313ca7e4cfbbfb96fead1717a7/datasheets/api-group-call-state.md#L58-L68
	ours := groupSelfSet(self)
	state := GroupCallState{
		TransactionID:  update.TransactionID,
		RekeyRequested: update.RekeyRequested,
		Participants:   make([]GroupCallParticipant, len(update.Participants)),
	}
	for participantIndex, participant := range update.Participants {
		devices := make([]GroupCallDevice, len(participant.Devices))
		for deviceIndex, device := range participant.Devices {
			devices[deviceIndex] = GroupCallDevice{
				JID:      device.JID,
				Platform: device.Platform,
				PID:      device.PID,
				HasPID:   device.HasPID,
			}
		}
		state.Participants[participantIndex] = GroupCallParticipant{
			JID: participant.JID, PN: participant.PN, State: participant.State,
			Self:    ours.has(participant.JID, participant.PN),
			Devices: devices,
		}
	}
	return state
}

func cloneGroupCallState(state GroupCallState) GroupCallState {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a95ab63017f996313ca7e4cfbbfb96fead1717a7/datasheets/api-group-call-state.md#L58-L72
	clone := state
	clone.Participants = make([]GroupCallParticipant, len(state.Participants))
	for participantIndex, participant := range state.Participants {
		clone.Participants[participantIndex] = participant
		clone.Participants[participantIndex].Devices = append(
			[]GroupCallDevice(nil),
			participant.Devices...,
		)
	}
	return clone
}

func (c *Call) setPeer(peer types.JID) {
	if peer.IsEmpty() {
		return
	}
	c.mu.Lock()
	c.peer = peer
	c.mu.Unlock()
}

// State returns the call's current phase.
func (c *Call) State() CallPhase {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase
}

// IsVideo reports whether either direction of the call currently has video.
func (c *Call) IsVideo() bool {
	return c.eng.callIsVideo(c.id)
}

// IsSendingVideo reports whether this client currently owns an active or pending
// outbound video flow.
func (c *Call) IsSendingVideo() bool {
	return c.eng.callIsSendingVideo(c.id)
}

// IsReceivingVideo reports whether the peer currently owns an active inbound video flow.
func (c *Call) IsReceivingVideo() bool {
	return c.eng.callIsReceivingVideo(c.id)
}

// Answer accepts an inbound call (preaccept + accept) and brings media up. No-op error
// if the call is not in a ringing state.
func (c *Call) Answer() error { return c.eng.answer(c) }

// Reject declines an inbound call, on every device of the account. A group call that others
// started goes on for them.
func (c *Call) Reject() error { return c.eng.reject(c) }

// Hangup ends the call (either direction) and tears down media. A group call that others
// started goes on for them; one that Answer did not accept yet ends without a word to
// WhatsApp.
func (c *Call) Hangup() error { return c.eng.hangup(c) }

// EndLocally ends the call on this device only: it tears down the call's media and state
// and fires OnEnd with reason, as a terminate from the peer would, but sends nothing to
// WhatsApp (Hangup sends a terminate, Reject a reject). It is for an incoming call that
// another device of the same account answered while it rang here: a stanza from this
// device could end the call on the device that took it. Once Answer sent our <accept> the
// call is answered here, and EndLocally does nothing. It reports whether it ended the
// call: false also once the call ended.
func (c *Call) EndLocally(reason string) bool { return c.eng.endLocally(c.id, reason) }

// StartVideo requests an audio-to-video upgrade. Outbound video remains gated until
// the peer acknowledges the transition with state 4 or state 1. A group call knows no
// upgrade: in a video one this is SetVideoEnabled(true), in an audio one an error.
func (c *Call) StartVideo() error {
	c.stateSendMu.Lock()
	defer c.stateSendMu.Unlock()
	return c.eng.transitionVideo(c.id, signaling.VideoStateUpgradeRequestV2)
}

// AcceptVideo accepts a pending peer video upgrade without changing this client's
// independent outbound video state.
func (c *Call) AcceptVideo() error {
	return c.eng.transitionVideo(c.id, signaling.VideoStateUpgradeAccept)
}

// StopVideo stops this client's outbound video while preserving peer video and audio.
func (c *Call) StopVideo() error {
	c.stateSendMu.Lock()
	defer c.stateSendMu.Unlock()
	return c.eng.transitionVideo(c.id, signaling.VideoStateStopped)
}

// SetVideoEnabled mutes or unmutes this client's outbound camera flow with state 0/1.
// It does not change whether the peer's video is received.
func (c *Call) SetVideoEnabled(enabled bool) error {
	c.stateSendMu.Lock()
	defer c.stateSendMu.Unlock()
	return c.eng.setVideoEnabled(c.id, enabled)
}

// SetVideoOrientation announces the local camera rotation as quarter turns clockwise. It
// holds for the rest of the call: later camera-on announcements name it too.
func (c *Call) SetVideoOrientation(orientation int) error {
	c.stateSendMu.Lock()
	defer c.stateSendMu.Unlock()
	return c.eng.setVideoOrientation(c.id, orientation)
}

// AddParticipant invites one person to this established call.
func (c *Call) AddParticipant(ctx context.Context, target string) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/160912971e6bc2a4aa79ac3aafcf08360075e3fc/datasheets/api-group-participant-invite.md#L23-L100
	return c.eng.inviteParticipant(ctx, c.id, target)
}

// AddParticipants invites each person independently and returns index-aligned results.
func (c *Call) AddParticipants(ctx context.Context, targets ...string) []error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/160912971e6bc2a4aa79ac3aafcf08360075e3fc/datasheets/api-group-participant-invite.md#L23-L100
	results := make([]error, len(targets))
	for i, target := range targets {
		results[i] = c.AddParticipant(ctx, target)
	}
	return results
}

// RingParticipant rings one non-connected participant already present in this call's roster.
func (c *Call) RingParticipant(ctx context.Context, target string) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/160912971e6bc2a4aa79ac3aafcf08360075e3fc/datasheets/api-group-participant-invite.md#L23-L100
	return c.eng.ringParticipant(ctx, c.id, target)
}

// SendReaction sends an emoji over this call's RTC app-data stream. Pass an empty
// string to clear the reaction previously sent by this client.
func (c *Call) SendReaction(emoji string) error {
	return c.eng.sendReaction(c.id, emoji)
}

// SetHandRaised announces this client's persistent hand state.
func (c *Call) SetHandRaised(raised bool) error {
	return c.eng.setHandRaised(c.id, raised)
}

// StartScreenShare announces a version-2 screen share independently from camera video.
func (c *Call) StartScreenShare(screenShareID *uint32) error {
	return c.eng.setScreenShare(c.id, true, screenShareID)
}

// StopScreenShare stops screen sharing without stopping camera video or ending the call.
func (c *Call) StopScreenShare() error {
	return c.eng.setScreenShare(c.id, false, nil)
}

// OnHandRaise registers a participant hand-state listener.
func (c *Call) OnHandRaise(fn func(HandRaiseState)) {
	c.mu.Lock()
	c.onHandRaise = fn
	c.mu.Unlock()
}

// OnScreenShare registers an independent screen-share state listener.
func (c *Call) OnScreenShare(fn func(ScreenShareState)) {
	c.mu.Lock()
	c.onScreenShare = fn
	c.mu.Unlock()
}

// ScreenShares returns the currently active participant screen shares.
func (c *Call) ScreenShares() []ScreenShareState {
	c.mu.Lock()
	defer c.mu.Unlock()
	shares := make([]ScreenShareState, 0, len(c.screenShares))
	for _, share := range c.screenShares {
		shares = append(shares, share)
	}
	return shares
}

// WaitingRoomState returns the latest sanitized call-link admission state.
func (c *Call) WaitingRoomState() (WaitingRoomState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waitingRoomState == nil {
		return WaitingRoomState{}, false
	}
	return cloneWaitingRoomState(*c.waitingRoomState), true
}

// OnWaitingRoomState registers a waiting-room listener and replays current state.
func (c *Call) OnWaitingRoomState(fn func(WaitingRoomState)) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/call-links-waiting-room.md#L62-L94
	c.mu.Lock()
	c.onWaitingRoomState = fn
	c.waitingCallbackGeneration++
	callbackGeneration := c.waitingCallbackGeneration
	var replay *WaitingRoomState
	if fn != nil && c.waitingRoomState != nil {
		state := cloneWaitingRoomState(*c.waitingRoomState)
		replay = &state
	}
	c.mu.Unlock()
	if replay == nil {
		return
	}
	c.enqueueNotification(func() {
		c.mu.Lock()
		if c.waitingCallbackGeneration != callbackGeneration ||
			c.onWaitingRoomState == nil {
			c.mu.Unlock()
			return
		}
		currentFn := c.onWaitingRoomState
		c.mu.Unlock()
		currentFn(*replay)
	})
}

// SetApprovalRequired changes call-link approval requirements for an admin call.
func (c *Call) SetApprovalRequired(ctx context.Context, enabled bool) error {
	return c.eng.setApprovalRequired(ctx, c.id, enabled)
}

// AdmitParticipant admits one waiting-room user.
func (c *Call) AdmitParticipant(ctx context.Context, user string) error {
	return c.eng.controlWaitingParticipant(ctx, c.id, user, true)
}

// DenyParticipant denies one waiting-room user.
func (c *Call) DenyParticipant(ctx context.Context, user string) error {
	return c.eng.controlWaitingParticipant(ctx, c.id, user, false)
}

func (c *Call) setWaitingRoomState(state WaitingRoomState) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/call-links-waiting-room.md#L62-L94
	stored := cloneWaitingRoomState(state)
	c.mu.Lock()
	if c.waitingRoomState != nil &&
		c.waitingRoomState.TransactionID != 0 &&
		state.TransactionID <= c.waitingRoomState.TransactionID {
		c.mu.Unlock()
		return
	}
	c.waitingRoomState = &stored
	c.waitingRoomGeneration++
	callbackGeneration := c.waitingCallbackGeneration
	c.mu.Unlock()
	c.enqueueNotification(func() {
		c.mu.Lock()
		if c.waitingCallbackGeneration != callbackGeneration ||
			c.onWaitingRoomState == nil {
			c.mu.Unlock()
			return
		}
		fn := c.onWaitingRoomState
		c.mu.Unlock()
		fn(cloneWaitingRoomState(stored))
	})
}

func (c *Call) setWaitingRoomAdmission() {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/call-links-waiting-room.md#L62-L94
	c.mu.Lock()
	if c.waitingRoomState == nil || !c.waitingRoomState.InWaitingRoom {
		c.mu.Unlock()
		return
	}
	c.waitingRoomState.InWaitingRoom = false
	c.waitingRoomGeneration++
	callbackGeneration := c.waitingCallbackGeneration
	state := cloneWaitingRoomState(*c.waitingRoomState)
	c.mu.Unlock()
	c.enqueueNotification(func() {
		c.mu.Lock()
		if c.waitingCallbackGeneration != callbackGeneration ||
			c.onWaitingRoomState == nil {
			c.mu.Unlock()
			return
		}
		fn := c.onWaitingRoomState
		c.mu.Unlock()
		fn(state)
	})
}

func (c *Call) enqueueNotification(notification func()) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/call-links-waiting-room.md#L62-L94
	if notification == nil {
		return
	}
	c.notifyMu.Lock()
	c.notifyQueue = append(c.notifyQueue, notification)
	if c.notifyRunning {
		c.notifyMu.Unlock()
		return
	}
	c.notifyRunning = true
	for len(c.notifyQueue) > 0 {
		next := c.notifyQueue[0]
		c.notifyQueue[0] = nil
		c.notifyQueue = c.notifyQueue[1:]
		c.notifyMu.Unlock()
		next()
		c.notifyMu.Lock()
	}
	c.notifyRunning = false
	c.notifyQueue = nil
	c.notifyMu.Unlock()
}

func (c *Call) dispatchHandRaise(state HandRaiseState) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L31-L43
	c.mu.Lock()
	if c.handRaises == nil {
		c.handRaises = make(map[types.JID]bool)
	}
	key := state.Participant.ToNonAD()
	if state.Raised {
		c.handRaises[key] = true
	} else {
		delete(c.handRaises, key)
	}
	if c.groupState != nil {
		for i := range c.groupState.Participants {
			if c.groupState.Participants[i].JID.ToNonAD() == key {
				c.groupState.Participants[i].HandRaised = state.Raised
			}
		}
	}
	fn := c.onHandRaise
	c.mu.Unlock()
	if fn != nil {
		fn(state)
	}
}

func (c *Call) dispatchScreenShare(state ScreenShareState) {
	c.mu.Lock()
	if c.screenShares == nil {
		c.screenShares = make(map[types.JID]ScreenShareState)
	}
	key := state.Participant.ToNonAD()
	if state.Active {
		c.screenShares[key] = state
	} else {
		delete(c.screenShares, key)
	}
	fn := c.onScreenShare
	c.mu.Unlock()
	if fn != nil {
		fn(state)
	}
}

func cloneWaitingRoomState(state WaitingRoomState) WaitingRoomState {
	state.Users = append([]WaitingRoomUser(nil), state.Users...)
	return state
}

// Subscribe attaches p as the call's outbound audio player, replacing any previous one.
// While the player is Playing, its source frames are encoded and sent to the peer;
// otherwise silence is sent (the call must keep sending to hold the relay bridge).
func (c *Call) Subscribe(p *Player) {
	c.mu.Lock()
	c.player = p
	c.mu.Unlock()
}

// Play is a shortcut: it creates a Player, subscribes it, starts src, and returns the
// Player (use it for Pause/Stop/OnFinish).
func (c *Call) Play(src AudioSource) *Player {
	p := NewPlayer()
	c.Subscribe(p)
	p.Play(src)
	return p
}

// Receive attaches a sink for the peer's decoded audio (16 kHz mono frames), replacing
// any previous one. Without a sink the inbound audio is decoded and discarded.
func (c *Call) Receive(sink AudioSink) {
	c.mu.Lock()
	c.sink = sink
	c.mu.Unlock()
}

// ReceiveVideo attaches a sink for the peer's H.264 video, delivered as Annex-B access units
// (one per frame, reassembled on the RTP marker), replacing any previous one. Without a sink
// the inbound video is discarded. The video analog of Receive; AnnexBRecorder records to a
// .h264 file, or use VideoSinkFunc to forward to a callback.
//
// NOT VALIDATED: the inbound-video media path is unproven (no captured video-RTP vector).
func (c *Call) ReceiveVideo(sink VideoSink) {
	c.mu.Lock()
	c.videoSink = sink
	c.mu.Unlock()
}

// videoSinkRef returns the Call's current video sink under its lock.
func (c *Call) videoSinkRef() VideoSink {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.videoSink
}

// VideoReport is what a 1:1 call's latest report, one every 1.5 s, told the peer about its
// video: the receive rate, the loss since the report before and more. ok is false while there
// is none: before the peer's first video packet, while its camera is off, in a group call.
func (c *Call) VideoReport() (report rtp.RtcpReceptionReport, ok bool) {
	if r := c.videoReport.Load(); r != nil {
		return *r, true
	}
	return rtp.RtcpReceptionReport{}, false
}

// OnVideoState registers a callback fired for each inbound <video> state stanza — the peer's
// video on/off, the audio→video upgrade, and device orientation (rotate by Orientation × 90°).
func (c *Call) OnVideoState(fn func(VideoState)) {
	c.mu.Lock()
	c.onVideoState = fn
	c.mu.Unlock()
}

// OnVideoKeyframeRequest registers a callback for authenticated WhatsApp PLI/FIR
// feedback. Encoded video sources should make their next access unit an IDR. It also fires
// when we need one ourselves: someone joined a group call or its key changed, our video was
// held or lost (VideoWaitsForKeyframe).
func (c *Call) OnVideoKeyframeRequest(fn func()) {
	c.mu.Lock()
	c.onVideoKeyframeRequest = fn
	c.mu.Unlock()
}

// OnParticipantVideoFrame registers a callback for authenticated H.264 access
// units with their group participant identity. It is additive to ReceiveVideo.
func (c *Call) OnParticipantVideoFrame(fn func(ParticipantVideoFrame)) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L32-L54
	c.mu.Lock()
	c.onParticipantVideoFrame = fn
	c.mu.Unlock()
}

func (c *Call) dispatchParticipantVideoFrame(frame ParticipantVideoFrame) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L32-L54
	c.mu.Lock()
	fn := c.onParticipantVideoFrame
	c.mu.Unlock()
	if fn == nil {
		return false
	}
	fn(cloneParticipantVideoFrame(frame))
	return true
}

// OnParticipantAudio registers a callback for each authenticated audio packet, decoded,
// with the participant it came from, in a direct call too. It is additive to Receive,
// whose sink gets the participants' mix in a group call. It runs on the relay receive
// loop, before OnReady for a call's first packet: it must not block.
func (c *Call) OnParticipantAudio(fn func(ParticipantAudioFrame)) {
	c.mu.Lock()
	c.onParticipantAudio = fn
	c.mu.Unlock()
}

func (c *Call) dispatchParticipantAudio(audio decodedParticipantAudio) {
	c.mu.Lock()
	fn := c.onParticipantAudio
	c.mu.Unlock()
	if fn == nil {
		return
	}
	fn(ParticipantAudioFrame{
		ParticipantID: audio.ParticipantID, Sender: audio.UserJID, Device: audio.DeviceJID,
		PID: audio.PID, HasPID: audio.HasPID, SSRC: audio.SSRC,
		SequenceNumber: audio.Sequence, RTPTimestamp: audio.Timestamp, PCM: audio.PCM,
	})
}

// OnReaction registers a callback for emoji reactions targeting this call.
func (c *Call) OnReaction(fn func(CallReaction)) {
	c.mu.Lock()
	c.onReaction = fn
	c.mu.Unlock()
}

func (c *Call) onReactionFn() func(CallReaction) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.onReaction
}

// SetMediaPaused stops (true) and starts again (false) all media we send, audio packets
// and video frames, as an outage of our network would for the peer. The rest of the call
// goes on: the relay's keepalive and consent replies, SRTCP, and everything received.
//
// Audio packets are still made and numbered at their pace, then lost before the relay: the
// peer finds the gap in sequence numbers and timestamps that a real outage leaves, our RTP
// clock and SRTP packet index are right at the resume, and the AudioSource is read all the
// time, so nothing old is sent then. Video frames are dropped before they are numbered, as
// while our camera is off, and video resumes at a key frame (OnVideoKeyframeRequest).
//
// It may be called at any time, also before the media starts, and never blocks on the
// network; the same value again does nothing.
func (c *Call) SetMediaPaused(paused bool) {
	if c.mediaPaused.CompareAndSwap(!paused, paused) && !paused {
		c.eng.mediaResumed(c)
	}
}

// losesMedia reports whether our media is lost before the relay now (SetMediaPaused).
func (c *Call) losesMedia() bool { return c != nil && c.mediaPaused.Load() }

// RequestPeerKeyframe asks the peer for an IDR: the next inbound video packet sends a
// PLI to its sender, unless a key frame comes before. It is spaced like the PLIs after RTP
// loss: 300 ms apart per SSRC, and each next one twice as long while no key frame comes. It
// never blocks and fails only once the call has ended. Use it when a consumer of the
// peer's video (a new viewer, a decoder that lost sync) needs a key frame sooner than the
// sender's next periodic one.
func (c *Call) RequestPeerKeyframe() error {
	if c.State() == CallPhaseEnded {
		return errors.New("meowcaller: call is not active")
	}
	c.peerKeyframeWanted.Store(true)
	return nil
}

// RequestParticipantKeyframe is RequestPeerKeyframe for one participant of a group call:
// only a video packet with this SSRC (ParticipantVideoFrame.SSRC) sends the PLI, so the
// request cannot go to whoever's packet comes next.
func (c *Call) RequestParticipantKeyframe(ssrc uint32) error {
	if c.State() == CallPhaseEnded {
		return errors.New("meowcaller: call is not active")
	}
	c.participantKeyframesMu.Lock()
	defer c.participantKeyframesMu.Unlock()
	if c.participantKeyframes == nil {
		c.participantKeyframes = make(map[uint32]bool)
	}
	c.participantKeyframes[ssrc] = true
	return nil
}

// keyframeWanted reports whether the application asked for a key frame that a PLI to ssrc
// answers; keyframeRequested clears that once the PLI goes out.
func (c *Call) keyframeWanted(ssrc uint32) bool {
	c.participantKeyframesMu.Lock()
	defer c.participantKeyframesMu.Unlock()
	return c.peerKeyframeWanted.Load() || c.participantKeyframes[ssrc]
}

func (c *Call) keyframeRequested(ssrc uint32) {
	c.participantKeyframesMu.Lock()
	defer c.participantKeyframesMu.Unlock()
	c.peerKeyframeWanted.Store(false)
	delete(c.participantKeyframes, ssrc)
}

// VideoWaitsForKeyframe reports whether every access unit we send is dropped until an IDR:
// before the first one, and after ours were not sent. A peer that asks for a key frame does
// not stop the others' video: the access units until then still go out.
func (c *Call) VideoWaitsForKeyframe() bool { return c.eng.videoSenderOf(c.id).dropsUntilIDR() }

func (c *Call) requestVideoKeyframe() {
	c.mu.Lock()
	fn := c.onVideoKeyframeRequest
	c.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// onVideoStateFn returns the Call's video-state callback under its lock.
func (c *Call) onVideoStateFn() func(VideoState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.onVideoState
}

// SendVideo sends one already-encoded H.264 access unit (Annex-B) to the peer — fed from an
// external encoder (browser WebCodecs, ffmpeg, hardware). Returns an error if the call has no
// active video media yet. meowcaller does not encode pixels (no pure-Go H.264 encoder); this
// is the video analog of writing a sample to a track.
//
// NOT VALIDATED: the video send media path is unproven.
func (c *Call) SendVideo(accessUnit []byte) error {
	return c.SendVideoWithDuration(accessUnit, 0)
}

// SendVideoWithDuration sends one already-encoded H.264 access unit and advances the
// outgoing RTP timestamp by duration for the next frame. A zero duration uses the sender
// fallback frame step.
func (c *Call) SendVideoWithDuration(accessUnit []byte, duration time.Duration) error {
	return c.eng.sendVideoFrame(c.id, accessUnit, duration)
}

// OnReady registers a callback fired once media is flowing (relay bound, first frames
// exchanged).
func (c *Call) OnReady(fn func()) {
	c.mu.Lock()
	c.onReady = fn
	c.mu.Unlock()
}

// OnEnd registers a callback fired when the call ends, with a short reason string.
func (c *Call) OnEnd(fn func(reason string)) {
	c.mu.Lock()
	c.onEnd = fn
	c.mu.Unlock()
}

// OnStateChange registers a callback fired on each phase transition.
func (c *Call) OnStateChange(fn func(CallPhase)) {
	c.mu.Lock()
	c.onState = fn
	c.mu.Unlock()
}

// OnPeerAccept registers a one-shot callback for the remote peer accepting an outgoing
// call. If acceptance arrived before registration, the callback is invoked immediately.
func (c *Call) OnPeerAccept(fn func()) {
	c.mu.Lock()
	c.onPeerAccept = fn
	shouldNotify := c.peerAccepted && !c.acceptNotified && fn != nil
	if shouldNotify {
		c.acceptNotified = true
	}
	c.mu.Unlock()
	if shouldNotify {
		fn()
	}
}

func (c *Call) markPeerAccepted() {
	c.mu.Lock()
	c.peerAccepted = true
	fn := c.onPeerAccept
	shouldNotify := !c.acceptNotified && fn != nil
	if shouldNotify {
		c.acceptNotified = true
	}
	c.mu.Unlock()
	if shouldNotify {
		fn()
	}
}

// OnMuteState registers a callback fired for each inbound WhatsApp mute_v2 state.
// The callback describes the remote party's microphone state: true means muted.
func (c *Call) OnMuteState(fn func(muted bool)) {
	c.mu.Lock()
	c.onMuteState = fn
	c.mu.Unlock()
}

// SetMuted mutes or unmutes this side's microphone. While muted the call sends
// silence instead of the Player's audio, and the new state is announced to the
// peer with a mute_v2 stanza.
func (c *Call) SetMuted(muted bool) error {
	c.stateSendMu.Lock()
	defer c.stateSendMu.Unlock()
	c.mu.Lock()
	c.localMuted = muted
	c.mu.Unlock()
	return c.eng.sendMuteState(c.id, muted)
}

// IsMuted reports whether this side's microphone is muted with SetMuted.
func (c *Call) IsMuted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.localMuted
}

// claimInitialMuteAnnouncement returns the current local mute state and true the
// first time it is called for this call, false afterwards.
func (c *Call) claimInitialMuteAnnouncement() (bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.muteAnnounced {
		return c.localMuted, false
	}
	c.muteAnnounced = true
	return c.localMuted, true
}

// onMuteStateFn returns the Call's remote mute-state callback under its lock.
func (c *Call) onMuteStateFn() func(bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.onMuteState
}

// setPhase advances the call's phase and fires OnStateChange (used by the engine).
func (c *Call) setPhase(next CallPhase) {
	c.mu.Lock()
	if c.phase == next {
		c.mu.Unlock()
		return
	}
	c.phase = next
	fn := c.onState
	c.mu.Unlock()
	if fn != nil {
		fn(next)
	}
}
