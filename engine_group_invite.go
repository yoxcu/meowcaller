package meowcaller

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// A group call that others started, from its offer to our leaving it: it is preaccepted
// and rings, Answer sends one accept to <call-id>@call, and then its rosters bring a relay
// and a key as they do in a group call we start.

// onGroupOffer handles an offer with a roster. A call that is live already (the offer is
// repeated, or a 1:1 call that rings here became a group call) only takes the roster.
func (e *engine) onGroupOffer(ev *events.CallOffer, update groupCallUpdate) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/33854919e64bdd4b053054ac9764d8fc63027b57/datasheets/voip-group-invite-accept.md#L28-L40
	relay, err := signaling.ParseGroupRelay(ev.Data)
	if err != nil {
		e.c.log.Warn().Err(err).Str("call_id", ev.CallID).Msg("the group offer's relay is unreadable: going on without it")
	}
	if relay != nil {
		update.Relay = groupCallUpdateFromSignaling(signaling.GroupCallUpdate{Relay: relay}).Relay
		update.Relay.provisional = true
	}
	if e.lookup(ev.CallID) != nil {
		e.c.log.Info().Str("call_id", ev.CallID).Msg("group offer for a live call: only its roster is taken")
		e.takeGroupRoster(update, "offer")
		return
	}
	if e.onlyInvited(update) {
		e.c.log.Info().Str("call_id", ev.CallID).Msg("group offer that does not ring this account: ignored")
		return
	}

	peer := ev.CallCreator
	if peer.IsEmpty() {
		peer = ev.From
	}
	isVideo := signaling.OfferHasVideo(ev.Data)
	call, _ := e.enterGroupCall(ev.CallID, peer, isVideo, CallPhaseRinging, "")
	e.takeGroupRoster(update, "offer")

	preaccept, err := signaling.BuildActiveGroupPreaccept(ev.CallID, peer, e.nextCallNodeID(), isVideo)
	if err == nil {
		err = e.transmitCallNode(context.Background(), preaccept)
	}
	if err != nil {
		e.c.log.Warn().Err(err).Str("call_id", ev.CallID).Msg("group preaccept failed")
		e.finishCall(ev.CallID, "preaccept_failed") // so that a repeat of the offer rings
		return
	}
	e.c.log.Info().Str("call_id", ev.CallID).Bool("video", isVideo).Msg("active group invite preaccepted")
	if fn := e.c.incomingCallHandler(); fn != nil {
		fn(call)
	}
}

// enterGroupCall registers a group call that we get into with one accept: one whose offer
// reached us, or one that runs already (joinGroupCall). entryID is engineCall's.
func (e *engine) enterGroupCall(callID string, creator types.JID, video bool, phase CallPhase, entryID string) (*Call, *engineCall) {
	call := &Call{eng: e, id: callID, peer: creator, phase: phase, groupInvite: true}
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.entry(callID)
	m.call = call
	m.entryID = entryID
	m.selfLID = e.c.wa.Store.GetLID().String()
	m.peerLID = creator.String()
	m.creator = creator
	m.from = types.NewJID(callID, "call")
	m.direction = CallDirectionIncoming
	m.group = true
	m.localVideo = video
	m.remoteVideo = video
	return call, m
}

// onlyInvited reports whether update lists our account as invited: the call runs and we may
// join it, but nobody rings us. Such an offer comes when a client connects during the call
// and again after the ring is over; whoever rings us makes our state "outgoing" [seen live].
// It must leave no call behind, or the offer that does ring would only bring its roster.
func (e *engine) onlyInvited(update groupCallUpdate) bool {
	ours := groupSelfSet(e.c.groupSelfJIDs())
	return slices.ContainsFunc(update.Participants, func(p groupCallParticipant) bool {
		return p.State == "invited" && ours.has(p.JID, p.PN)
	})
}

// endGroupInviteRing ends an incoming group call that still rings here, because an
// ended-shaped offer said that it is over.
func (e *engine) endGroupInviteRing(callID, reason string) {
	e.mu.Lock()
	m := e.calls[callID]
	rings := m != nil && m.unansweredGroupInvite()
	e.mu.Unlock()
	if rings {
		e.endLocally(callID, reason)
	}
}

// groupMediaLimit is how long an answered group invite waits for its key and its relay.
const groupMediaLimit = 20 * time.Second

// answerGroup accepts a group call that rings here or that joinGroupCall goes into: at once,
// unlike a 1:1 call's accept.
// An error means that the accept did not go out, and the call is over.
func (e *engine) answerGroup(c *Call, m *engineCall) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/676ebee3eca513b5348fab36cae5c560cc791238/datasheets/voip-group-invite-accept.md#L26-L45
	e.mu.Lock()
	creator, video, id := m.creator, m.localVideo || m.remoteVideo, m.entryID
	m.accepted = true
	e.mu.Unlock()
	if id == "" {
		id = e.nextCallNodeID()
	}
	accept, err := signaling.BuildActiveGroupAccept(c.id, creator, id, video)
	if err == nil {
		err = e.transmitCallNode(context.Background(), accept)
	}
	if err != nil {
		e.finishCall(c.id, "accept_failed")
		return fmt.Errorf("meowcaller: send group accept: %w", err)
	}
	e.mu.Lock()
	if e.calls[c.id] != m {
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: call %s ended while it was accepted", c.id)
	}
	m.answered = true
	roster := m.groupUpdate
	e.mu.Unlock()
	c.setPhase(CallPhaseConnecting)
	if roster != nil && roster.RekeyRequested {
		// Asked before we were a member. Not on the caller's time: encrypting for a device
		// can wait for the server.
		go e.answerGroupRekey(c.id, roster.TransactionID)
	}
	if c.groupInvite {
		time.AfterFunc(groupMediaLimit, func() { e.endWithoutMedia(c, m) })
	}
	e.maybeStartMedia(c.id)
	return nil
}

// endWithoutMedia leaves m, which was answered groupMediaLimit ago, if its media could not
// even start. m, not its ID: the same call may have ended and rung again.
func (e *engine) endWithoutMedia(c *Call, m *engineCall) {
	e.mu.Lock()
	waits := e.calls[c.id] == m && !m.started
	hasKey, hasRelay := m.hasGroupEpoch, m.groupUpdate != nil && m.groupUpdate.Relay != nil
	e.mu.Unlock()
	if !waits {
		return
	}
	e.c.log.Warn().Str("call_id", c.id).Bool("has_key", hasKey).Bool("has_relay", hasRelay).
		Msg("the answered group call has no media yet: leaving it")
	if err := e.terminate(c, "no_media"); err != nil {
		e.c.log.Warn().Err(err).Str("call_id", c.id).Msg("telling the group that we left failed")
	}
}

// tellsGroupExit logs the end of c, a groupInvite, and reports whether it is told to
// WhatsApp: only if ended (this end is the one that ended it) and stanza (its kind is told).
func (e *engine) tellsGroupExit(c *Call, ended, stanza bool) bool {
	if ended {
		e.c.log.Info().Str("call_id", c.id).Bool("stanza", stanza).Msg("left a group call that goes on for the others")
	}
	return ended && stanza
}

// The kinds of a GroupStep.
const (
	GroupStepRelay = "relay" // a stanza brought a relay
	GroupStepKey   = "key"   // a new key is in use
	GroupStepMedia = "media" // key and relay are there: the media loop starts
)

// GroupKeyOurs is the Source of a key this device made.
const GroupKeyOurs = "ours"

// GroupStep is one of the things a group call needs before anyone is heard, for
// diagnostics: never a key, a token or an address.
type GroupStep struct {
	At   time.Time
	Kind string
	// Source is the stanza of a relay (offer, ack, join or group_update), and for a key the
	// device that made it, as the logs name it, or GroupKeyOurs.
	Source        string
	TransactionID uint32
	// Repeat: a relay with the credentials and endpoints of the one the call held.
	Repeat bool
}

// maxGroupSteps bounds what a long call keeps; its start is what they are for.
const maxGroupSteps = 64

// GroupSteps are the call's first steps so far, also once it ended.
func (c *Call) GroupSteps() []GroupStep {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]GroupStep(nil), c.groupSteps...)
}

// noteGroupStep logs step and keeps it for GroupSteps.
func (e *engine) noteGroupStep(c *Call, step GroupStep) {
	if c == nil {
		return
	}
	step.At = time.Now()
	ev := e.c.log.Info().Str("call_id", c.id).Str("kind", step.Kind)
	if step.Kind != GroupStepMedia {
		ev = ev.Str("source", step.Source).Uint32("transaction_id", step.TransactionID)
	}
	if step.Kind == GroupStepRelay {
		ev = ev.Bool("repeat", step.Repeat)
	}
	ev.Msg("group call step")
	c.mu.Lock()
	if len(c.groupSteps) < maxGroupSteps {
		c.groupSteps = append(c.groupSteps, step)
	}
	c.mu.Unlock()
}

// noteGroupRelay notes the relay that a roster of source brought.
func (e *engine) noteGroupRelay(update groupCallUpdate, source string) {
	var held *groupCallRelay
	var call *Call
	e.mu.Lock()
	if m := e.calls[update.CallID]; m != nil {
		call = m.call
		if m.groupUpdate != nil {
			held = m.groupUpdate.Relay
		}
	}
	e.mu.Unlock()
	e.noteGroupStep(call, GroupStep{Kind: GroupStepRelay, Source: source, TransactionID: update.Relay.TransactionID,
		Repeat: held != nil && update.Relay.sameAllocation(*held)})
}

// sameAllocation reports whether r and other have the same credentials and endpoints.
func (r groupCallRelay) sameAllocation(other groupCallRelay) bool {
	r.TransactionID, r.provisional = 0, false
	other.TransactionID, other.provisional = 0, false
	return reflect.DeepEqual(r, other)
}
