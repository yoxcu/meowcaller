package meowcaller

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func (e *engine) onUnknownCallEvent(node *waBinary.Node) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/48c2391ce9f7dcc2b3f223f72f1b5f0c627ad943/datasheets/voip-group-update-ingest.md#L105-L148
	envelope, err := signaling.ParseCallControlEnvelope(node)
	if err != nil {
		return
	}
	switch envelope.Action.Tag {
	case "group_update":
		parsed, parseErr := signaling.ParseGroupUpdate(&envelope.Action)
		if parseErr != nil {
			e.c.log.Warn().Err(parseErr).Str("call_id", envelope.CallID).Msg("parse group update failed")
			return
		}
		e.takeGroupRoster(groupCallUpdateFromSignaling(*parsed), "group_update")
	case "waiting_room_update":
		room, parseErr := signaling.ParseWaitingRoomUpdate(&envelope.Action)
		if parseErr != nil {
			e.c.log.Warn().Err(parseErr).Str("call_id", envelope.CallID).Msg("parse waiting room update failed")
			return
		}
		e.applyWaitingRoomUpdate(*room)
	case "user_action":
		raised, parseErr := signaling.ParseRaiseHand(&envelope.Action)
		if parseErr != nil {
			e.c.log.Warn().Err(parseErr).Str("call_id", envelope.CallID).Msg("parse hand state failed")
			return
		}
		e.dispatchRemoteHandState(envelope, raised)
	case "screen_share":
		screenShare, parseErr := signaling.ParseScreenShare(&envelope.Action)
		if parseErr != nil {
			e.c.log.Warn().Err(parseErr).Str("call_id", envelope.CallID).Msg("parse screen share failed")
			return
		}
		e.dispatchRemoteScreenShare(envelope, *screenShare)
	case "enc_rekey":
		e.c.log.Debug().
			Str("call_id", envelope.CallID).
			Msg("group rekey received")
		if err = e.ingestGroupEpoch(context.Background(), envelope); err != nil {
			e.c.log.Warn().Err(err).Str("call_id", envelope.CallID).Msg("group rekey ingest failed")
		}
	}
}

func (e *engine) applyWaitingRoomUpdate(room signaling.WaitingRoom) {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L388-L441
	state := WaitingRoomState{
		Enabled: room.Enabled, IsAdmin: room.IsAdmin,
		TransactionID: room.TransactionID,
		Users:         make([]WaitingRoomUser, len(room.Users)),
	}
	for i, user := range room.Users {
		state.Users[i] = WaitingRoomUser{JID: user.JID, PN: user.PN, State: user.State}
	}
	e.mu.Lock()
	m := e.calls[room.CallID]
	if m != nil && m.call != nil {
		current, ok := m.call.WaitingRoomState()
		state.InWaitingRoom = ok && current.InWaitingRoom
	}
	var call *Call
	if m != nil {
		call = m.call
	}
	e.mu.Unlock()
	if call != nil {
		call.setWaitingRoomState(state)
	}
}

func (e *engine) dispatchRemoteHandState(envelope *signaling.CallControlEnvelope, raised bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L31-L43
	if envelope == nil {
		return
	}
	participant := callControlParticipant(envelope)
	e.mu.Lock()
	m := e.calls[envelope.CallID]
	var call *Call
	if m != nil {
		call = m.call
	}
	e.mu.Unlock()
	if call != nil {
		call.dispatchHandRaise(HandRaiseState{Participant: participant, Raised: raised})
	}
}

func (e *engine) dispatchRemoteScreenShare(
	envelope *signaling.CallControlEnvelope,
	screenShare signaling.ScreenShare,
) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L44-L56
	if envelope == nil {
		return
	}
	e.mu.Lock()
	m := e.calls[envelope.CallID]
	var call *Call
	if m != nil {
		call = m.call
	}
	e.mu.Unlock()
	if call != nil {
		call.dispatchScreenShare(ScreenShareState{
			Participant:      callControlParticipant(envelope),
			Active:           screenShare.State == signaling.ScreenShareStarted,
			Version:          screenShare.Version,
			ScreenShareID:    screenShare.ScreenShareID,
			HasScreenShareID: screenShare.HasScreenShareID,
		})
	}
}

func callControlParticipant(envelope *signaling.CallControlEnvelope) types.JID {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L31-L56
	if envelope == nil {
		return types.EmptyJID
	}
	if !envelope.Participant.IsEmpty() {
		return envelope.Participant.ToNonAD()
	}
	return envelope.From.ToNonAD()
}

// takeGroupRoster is what every roster gets, whichever stanza (source) brought it: it is
// applied, and then the new key it may ask for is made.
func (e *engine) takeGroupRoster(update groupCallUpdate, source string) {
	if update.Relay != nil {
		e.noteGroupRelay(update, source)
	}
	e.applyGroupUpdate(update)
	if update.RekeyRequested {
		e.answerGroupRekey(update.CallID, update.TransactionID)
	}
}

// answerGroupRekey answers a rekey request made at transactionID with a fresh epoch of
// ours for the committed roster, which may hold PIDs an earlier update of the same
// transaction brought. Not while this device is no member of the call (keysGroup): an epoch
// from here would replace the one its real participants use. Answer looks at the roster's
// request again.
func (e *engine) answerGroupRekey(callID string, transactionID uint32) {
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || !m.asksForGroupKey(transactionID) {
		e.mu.Unlock()
		e.c.log.Debug().
			Str("call_id", callID).
			Uint32("transaction_id", transactionID).
			Msg("group rekey request is stale or already answered")
		return
	}
	if !m.keysGroup() {
		answered := m.answered
		e.mu.Unlock()
		e.c.log.Info().Str("call_id", callID).Uint32("transaction_id", transactionID).Bool("answered", answered).
			Msg("group rekey request not answered: this device is no member of the call (yet)")
		return
	}
	m.groupRekeyTxID = transactionID // claimed
	roster := cloneGroupCallUpdate(*m.groupUpdate)
	e.mu.Unlock()
	e.fanOutGroupRekey(roster)
}

// asksForGroupKey reports whether a rekey request made at transactionID is still open, so
// that a repeat of it does not key the call twice: only while the committed roster is at
// exactly that transaction, and not once it is claimed or its epoch is installed. The
// caller holds e.mu.
func (m *engineCall) asksForGroupKey(transactionID uint32) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/pull/73 (claimGroupRekey)
	return m.groupUpdate != nil && m.groupUpdate.TransactionID == transactionID &&
		m.groupRekeyTxID < transactionID &&
		!(m.hasGroupEpoch && m.groupEpochTxID >= transactionID)
}

// keysGroup reports whether this device may key the call: one that came in only once Answer
// accepted it and the roster lists this very device as connected (not just our account,
// whose phone may be in the call); a 1:1 call's roster (peerOnly) need not list us. The
// caller holds e.mu.
func (m *engineCall) keysGroup() bool {
	if m.direction != CallDirectionIncoming {
		return true
	}
	if m.unansweredGroupInvite() {
		return false
	}
	return m.peerOnly || slices.ContainsFunc(m.groupUpdate.Participants, func(p groupCallParticipant) bool {
		return p.State == "connected" && slices.ContainsFunc(p.Devices, func(d groupCallDevice) bool {
			return d.JID.String() == m.selfLID
		})
	})
}

// fanOutGroupRekey answers a claimed rekey request. A fan-out that installed no epoch (no
// member had a PID yet) gives the claim back: a repeat with the PIDs can still answer.
func (e *engine) fanOutGroupRekey(roster groupCallUpdate) {
	err := e.distributeRequestedGroupEpoch(context.Background(), roster)
	if err != nil {
		e.c.log.Warn().Err(err).Str("call_id", roster.CallID).Msg("group rekey fanout failed")
	}
	e.mu.Lock()
	if m := e.calls[roster.CallID]; m != nil && m.groupRekeyTxID == roster.TransactionID {
		m.groupRekeyTxID = 0
	}
	e.mu.Unlock()
}

// mergeGroupUpdate is the snapshot a call holds after update, and whether that differs from
// current. The higher transaction decides the roster, current's at a tie. What that
// snapshot leaves out comes from the other one: the PIDs of its connected devices, except
// from an update older than current, and at a tie the request for a key. The relay is
// replacesRelay's.
func mergeGroupUpdate(current *groupCallUpdate, update groupCallUpdate) (merged groupCallUpdate, changed bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/pull/73 (completeGroupSnapshot)
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip_control/group.rs#L142-L218
	if current == nil {
		return cloneGroupCallUpdate(update), true
	}
	merged, other := cloneGroupCallUpdate(*current), cloneGroupCallUpdate(update)
	held, got := merged.Relay, other.Relay
	if update.TransactionID > current.TransactionID {
		merged, other, changed = other, merged, true
	}
	if update.TransactionID >= current.TransactionID && fillGroupPIDs(&merged, other) {
		changed = true
	}
	if update.TransactionID == current.TransactionID && update.RekeyRequested && !merged.RekeyRequested {
		merged.RekeyRequested, changed = true, true
	}
	if merged.Relay = held; got != nil && got.replacesRelay(held, update.TransactionID > current.TransactionID) {
		merged.Relay, changed = got, true
	}
	return merged, changed
}

// replacesRelay reports whether r, which an update brought, takes the place of the relay a
// call holds: the newer allocation wins, at a tie the one of the newer roster. An offer's
// relay is only a stopgap that any other replaces.
func (r *groupCallRelay) replacesRelay(held *groupCallRelay, newerRoster bool) bool {
	switch {
	case held == nil:
		return true
	case r.provisional != held.provisional:
		return held.provisional
	case newerRoster:
		return r.TransactionID >= held.TransactionID
	}
	return r.TransactionID > held.TransactionID
}

// fillGroupPIDs gives to's connected devices without a PID the one from holds for them,
// and reports whether any got one. A PID that to already holds is never used twice.
func fillGroupPIDs(to *groupCallUpdate, from groupCallUpdate) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/pull/73 (fillMissingGroupPIDs)
	known := make(map[types.JID]uint32)
	for _, participant := range from.Participants {
		for _, device := range participant.Devices {
			if device.HasPID {
				known[device.JID] = device.PID
			}
		}
	}
	held := make(map[uint32]bool)
	for _, participant := range to.Participants {
		for _, device := range participant.Devices {
			if device.HasPID {
				held[device.PID] = true
			}
		}
	}
	filled := false
	for _, participant := range to.Participants {
		if participant.State != "connected" {
			continue
		}
		for i := range participant.Devices {
			device := &participant.Devices[i]
			if pid, ok := known[device.JID]; ok && !device.HasPID && !held[pid] {
				device.PID, device.HasPID = pid, true
				held[pid], filled = true, true
			}
		}
	}
	return filled
}

// applyGroupUpdate merges update into the call's roster and reports whether it changed it.
func (e *engine) applyGroupUpdate(update groupCallUpdate) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L83-L100
	if update.CallID == "" {
		return false
	}
	e.mu.Lock()
	m := e.calls[update.CallID]
	if m == nil {
		e.mu.Unlock()
		e.c.log.Debug().
			Str("call_id", update.CallID).
			Uint32("transaction_id", update.TransactionID).
			Msg("dropping group update for unknown or ended call")
		return false
	}
	current := m.groupUpdate
	stored, changed := mergeGroupUpdate(current, update)
	if !changed {
		e.mu.Unlock()
		return false
	}
	receivers := m.groupReceivers
	e.mu.Unlock()
	state := groupCallStateFromUpdate(stored, e.c.groupSelfJIDs())
	members := 0
	for _, p := range state.Participants {
		if !p.Self {
			members++
		}
	}

	if receivers != nil {
		if err := receivers.ApplyGroupUpdate(stored); err != nil {
			e.c.log.Warn().Err(err).Str("call_id", update.CallID).Msg("apply group media roster failed")
			return false
		}
	}

	e.mu.Lock()
	m = e.calls[update.CallID]
	if m == nil {
		e.mu.Unlock()
		if receivers != nil {
			receivers.clear()
		}
		return false
	}
	if m.groupUpdate != current {
		// Another update was installed meanwhile: merge with that one.
		e.mu.Unlock()
		return e.applyGroupUpdate(update)
	}
	// A call placed, joined or offered as a group call has group set before its first
	// roster; a second member besides us makes a 1:1 call one, for good.
	m.peerOnly = (m.peerOnly || !m.group) && members < 2
	m.group = true
	if stored.Relay != nil && (current == nil || current.Relay == nil || current.Relay.TransactionID != stored.Relay.TransactionID || current.Relay.provisional != stored.Relay.provisional) {
		m.relayReports.rosterAt = time.Now()
	}
	m.groupUpdate = &stored
	if !update.CallCreator.IsEmpty() {
		m.creator = update.CallCreator
	}
	m.from = types.NewJID(update.CallID, "call")
	call := m.call
	waitingRoomCancel := m.waitingRoomCancel
	m.waitingRoomCancel = nil
	select {
	case m.relayNudge <- struct{}{}:
	default: // one is waiting already, or no media runs (nil)
	}
	e.mu.Unlock()
	e.c.log.Debug().
		Str("call_id", update.CallID).
		Uint32("transaction_id", stored.TransactionID).
		Bool("has_relay", stored.Relay != nil).
		Bool("rekey_requested", update.RekeyRequested).
		Msg("group update installed")

	if waitingRoomCancel != nil {
		waitingRoomCancel()
	}
	if call != nil {
		if call.State() == CallPhaseWaitingRoom {
			call.setPhase(CallPhaseConnecting)
			if state, ok := call.WaitingRoomState(); ok {
				state.InWaitingRoom = false
				call.setWaitingRoomState(state)
			}
		}
		call.setGroupState(state)
	}
	e.maybeStartMedia(update.CallID)
	return true
}

func (e *engine) ingestGroupEpoch(ctx context.Context, envelope *signaling.CallControlEnvelope) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/747c6a1b8a0370358ef18bbaa5e029b960c2f836/datasheets/voip-group-enc-rekey-ingest.md#L39-L123
	if envelope == nil {
		return errors.New("meowcaller: group rekey envelope is nil")
	}
	rekey, err := signaling.ParseGroupCallEncRekey(&envelope.Action)
	if err != nil {
		return err
	}
	enc, ok := envelope.Action.GetOptionalChildByTag("enc")
	if !ok {
		return errors.New("meowcaller: group rekey has no encrypted payload")
	}
	plaintext, _, err := e.c.wa.DangerousInternals().DecryptDM(
		ctx,
		&enc,
		envelope.From,
		rekey.EncryptionType == "pkmsg",
		envelope.Timestamp,
	)
	if err != nil {
		return fmt.Errorf("meowcaller: decrypt group rekey: %w", err)
	}
	defer clear(plaintext)
	var message waE2E.Message
	if err = proto.Unmarshal(plaintext, &message); err != nil {
		return fmt.Errorf("meowcaller: decode group rekey: %w", err)
	}
	rawKey := message.GetCall().GetCallKey()
	if len(rawKey) != 32 {
		return fmt.Errorf("meowcaller: group rekey key is %d bytes, want 32", len(rawKey))
	}
	defer clear(rawKey)
	return e.installGroupEpoch(rekey.CallID, rekey.TransactionID, rawKey, e.c.names.jid(envelope.From))
}

// installGroupEpoch makes rawKey the call's key if it is newer than the one it has; source
// is who made it (a GroupStep's).
func (e *engine) installGroupEpoch(callID string, transactionID uint32, rawKey []byte, source string) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/d9df3eb9d96ea5260ffcd4036b6669499a1c1bc2/datasheets/voip-group-key-epoch-fanout.md#L85-L143
	if callID == "" || transactionID == 0 || len(rawKey) != 32 {
		return errors.New("meowcaller: invalid group key epoch")
	}
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || !m.group {
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: unknown group call %s", callID)
	}
	if m.hasGroupEpoch {
		switch {
		case transactionID < m.groupEpochTxID:
			e.mu.Unlock()
			return nil
		case transactionID == m.groupEpochTxID && bytes.Equal(m.groupRawEpoch, rawKey):
			e.mu.Unlock()
			return nil
		case transactionID == m.groupEpochTxID:
			e.mu.Unlock()
			return fmt.Errorf("meowcaller: conflicting group epoch for transaction %d", transactionID)
		}
	}
	receivers := m.groupReceivers
	e.mu.Unlock()
	if receivers != nil {
		if err := receivers.ApplyGroupRawEpoch(transactionID, rawKey); err != nil {
			return err
		}
	}

	e.mu.Lock()
	m = e.calls[callID]
	if m == nil || !m.group {
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: group call %s ended during rekey", callID)
	}
	if m.hasGroupEpoch {
		switch {
		case transactionID < m.groupEpochTxID:
			e.mu.Unlock()
			return nil
		case transactionID == m.groupEpochTxID && bytes.Equal(m.groupRawEpoch, rawKey):
			e.mu.Unlock()
			return nil
		case transactionID == m.groupEpochTxID:
			e.mu.Unlock()
			return fmt.Errorf("meowcaller: conflicting group epoch for transaction %d", transactionID)
		}
	}
	clear(m.groupRawEpoch)
	m.groupRawEpoch = bytes.Clone(rawKey)
	m.groupEpochTxID = transactionID
	m.hasGroupEpoch = true
	call := m.call
	e.mu.Unlock()
	e.noteGroupStep(call, GroupStep{Kind: GroupStepKey, Source: source, TransactionID: transactionID})
	e.maybeStartMedia(callID)
	return nil
}

// groupRekeyTimeout bounds the encryption of a key for one device: fetching the prekeys of
// one we have no session with can hang for long.
const groupRekeyTimeout = 10 * time.Second

// distributeRequestedGroupEpoch makes a new key and sends it to the members' connected
// devices, to each as soon as it is encrypted for it, so that none waits for another. A
// device it cannot reach goes without, named in the error; the key is in use here from the
// first one it reached, so if there is none, there is no new key.
func (e *engine) distributeRequestedGroupEpoch(ctx context.Context, update groupCallUpdate) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/d9df3eb9d96ea5260ffcd4036b6669499a1c1bc2/datasheets/voip-group-key-epoch-fanout.md#L99-L162
	self := e.c.wa.Store.GetLID()
	recipients := groupRekeyRecipients(update, self)
	if len(recipients) == 0 {
		return errors.New("meowcaller: group rekey has no remote connected devices")
	}
	rawKey := make([]byte, 32)
	defer clear(rawKey)
	if _, err := rand.Read(rawKey); err != nil {
		return err
	}
	call := e.lookup(update.CallID)
	if call == nil {
		return errGroupCallEnded
	}
	errs := make([]error, len(recipients))
	var devices sync.WaitGroup
	for i, recipient := range recipients {
		devices.Go(func() {
			if err := e.sendGroupEpoch(ctx, call, update, recipient, rawKey); err != nil {
				errs[i] = fmt.Errorf("meowcaller: group epoch for %s: %w", e.c.names.jid(recipient), err)
			}
		})
	}
	devices.Wait()
	return errors.Join(errs...)
}

var errGroupCallEnded = errors.New("meowcaller: the group call ended before its new key went out")

// sendGroupEpoch sends recipient the key for call, then puts it to use here (which changes
// nothing after the first device).
func (e *engine) sendGroupEpoch(ctx context.Context, call *engineCall, update groupCallUpdate, recipient types.JID, rawKey []byte) error {
	encryptCtx, cancel := context.WithTimeout(ctx, groupRekeyTimeout)
	defer cancel()
	node, err := e.groupRekeyNode(encryptCtx, update, recipient, rawKey)
	if err != nil {
		return fmt.Errorf("encrypt: %w", err)
	}
	if e.lookup(update.CallID) != call { // it may even ring anew
		return errGroupCallEnded
	}
	if err = e.transmitCallNode(ctx, node); err != nil { // not encryptCtx: it may just have run out
		return fmt.Errorf("send: %w", err)
	}
	return e.installGroupEpoch(update.CallID, update.TransactionID, rawKey, GroupKeyOurs)
}

// groupRekeyNode is the enc_rekey that gives recipient the key.
func (e *engine) groupRekeyNode(ctx context.Context, update groupCallUpdate, recipient types.JID, rawKey []byte) (waBinary.Node, error) {
	ciphertext, encType, needIdentity, err := e.encryptCallKey(ctx, recipient, rawKey)
	if err != nil {
		return waBinary.Node{}, err
	}
	var identity []byte
	if needIdentity {
		if identity, err = signedDeviceIdentity(e.c.wa); err != nil {
			return waBinary.Node{}, err
		}
	}
	return signaling.BuildGroupEncRekey(signaling.GroupEncRekeyParams{
		CallID: update.CallID, To: recipient, CallCreator: update.CallCreator,
		TransactionID: update.TransactionID, RequestID: e.nextCallNodeID(),
		DeviceKey:      signaling.OfferDeviceKey{DeviceJid: recipient, Ciphertext: ciphertext, EncType: encType},
		DeviceIdentity: identity,
	})
}

func groupRekeyRecipients(update groupCallUpdate, self types.JID) []types.JID {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/d9df3eb9d96ea5260ffcd4036b6669499a1c1bc2/datasheets/voip-group-key-epoch-fanout.md#L145-L162
	seen := make(map[types.JID]struct{})
	var recipients []types.JID
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if !device.HasPID || device.JID.IsEmpty() || device.JID == self {
				continue
			}
			if _, exists := seen[device.JID]; exists {
				continue
			}
			seen[device.JID] = struct{}{}
			recipients = append(recipients, device.JID)
		}
	}
	return recipients
}

func cloneGroupCallUpdate(update groupCallUpdate) groupCallUpdate {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L59-L69
	out := update
	out.Participants = make([]groupCallParticipant, len(update.Participants))
	for i, participant := range update.Participants {
		out.Participants[i] = participant
		out.Participants[i].Devices = make([]groupCallDevice, len(participant.Devices))
		for j, device := range participant.Devices {
			out.Participants[i].Devices[j] = device
			out.Participants[i].Devices[j].Capability = bytes.Clone(device.Capability)
		}
	}
	if update.Relay != nil {
		relay := *update.Relay
		relay.Key = bytes.Clone(update.Relay.Key)
		relay.HBHKey = bytes.Clone(update.Relay.HBHKey)
		relay.Tokens = cloneByteSlices(update.Relay.Tokens)
		relay.AuthTokens = cloneByteSlices(update.Relay.AuthTokens)
		relay.Endpoints = append([]groupCallRelayEndpoint(nil), update.Relay.Endpoints...)
		out.Relay = &relay
	}
	return out
}
