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

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/stun"
)

type groupRelayAllocateState struct {
	mu            sync.RWMutex
	packet        []byte
	key           []byte
	endpoint      relayAddress // where the group allocation went
	transactionID uint32
	provisional   bool           // of a relay the offer named (groupCallRelay)
	pids          []uint32       // whose streams it asks for
	arrivals      uint64         // the members heard for the first time before it went out
	answer        allocateAnswer // the relay's latest to packet
	hasGroup      bool
	hbhFECSSRCs   [2]uint32
}

// allocateAnswer is what the relay says to an allocate; the zero value is nothing yet.
type allocateAnswer struct {
	messageType uint16 // stun.MsgAllocateSuccess or MsgAllocateError
	code        uint16 // of an error, 0 if it names none
}

func newGroupRelayAllocateStateWithHBHFEC(hbhFECSSRCs [2]uint32) *groupRelayAllocateState {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/89ebce510859a415ef19e9b5d74b0006b60ba634/datasheets/group-video-reactions.md#L47-L53
	return &groupRelayAllocateState{hbhFECSSRCs: hbhFECSSRCs}
}

func (s *groupRelayAllocateState) Current() []byte {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L60
	s.mu.RLock()
	defer s.mu.RUnlock()
	return bytes.Clone(s.packet)
}

func (s *groupRelayAllocateState) ApplyWithSubscriptions(
	endpoint *relayEndpoint,
	relayUpdate *groupCallRelay,
	streamSSRCs [9]uint32,
	appDataSSRC uint32,
	participantPIDs []uint32,
	arrivals uint64,
	transactionID [12]byte,
	send func([]byte) error,
) (bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/99134bb900df3ee83a69d9a38112e623817597ae/datasheets/group-video-reactions.md#L36-L50
	if relayUpdate == nil {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if endpoint == nil || endpoint.relayName == "" || len(endpoint.addresses) == 0 ||
		endpoint.addresses[0].ipv4 == "" || endpoint.addresses[0].port == 0 {
		return false, fmt.Errorf("meowcaller: active relay endpoint is incomplete")
	}
	// A member's PID can come without a new relay allocation; the relay forwards their
	// streams only once we ask for them. It may have been asked before the member was there,
	// and what it does with a repeated transaction is not known: a fresh one follows once the
	// member is heard.
	if s.hasGroup && relayUpdate.TransactionID <= s.transactionID && relayUpdate.provisional == s.provisional &&
		s.endpoint == endpoint.addresses[0] && slices.Equal(s.pids, participantPIDs) && s.arrivals == arrivals {
		return false, nil
	}
	if len(relayUpdate.Key) == 0 {
		return false, fmt.Errorf("meowcaller: group relay has no key")
	}
	if send == nil {
		return false, fmt.Errorf("meowcaller: group relay send is nil")
	}

	matched, _ := relayUpdate.listed(endpoint)
	if matched == nil {
		return false, fmt.Errorf("meowcaller: active relay %s missing from group allocation", endpoint.relayName)
	}
	token, err := relayUpdate.token(matched.TokenID)
	if err != nil {
		return false, err
	}
	endpointXOR, ok := stun.EncodeXorRelayEndpoint(endpoint.addresses[0].ipv4, endpoint.addresses[0].port)
	if !ok {
		return false, fmt.Errorf("meowcaller: active relay IPv4 is malformed")
	}
	packet := stun.BuildWasmStunAllocateRequestWithGroupSubscriptionsAndHBHFEC(
		transactionID,
		token,
		endpointXOR,
		streamSSRCs,
		appDataSSRC,
		s.hbhFECSSRCs,
		participantPIDs,
		relayUpdate.Key,
	)
	if err := send(packet); err != nil {
		return false, err
	}
	s.packet = append(s.packet[:0], packet...)
	s.key = append(s.key[:0], relayUpdate.Key...)
	s.endpoint = endpoint.addresses[0]
	s.transactionID, s.provisional = relayUpdate.TransactionID, relayUpdate.provisional
	s.pids = slices.Clone(participantPIDs)
	s.arrivals = arrivals
	s.answer = allocateAnswer{}
	s.hasGroup = true
	return true, nil
}

// joinAllocateGap is the time between the two allocates of JoinRunning. [Captured of WhatsApp Web.]
const joinAllocateGap = 59 * time.Millisecond

// JoinRunning sends on a new connection the allocates with which WhatsApp Web enters a call that
// two or more others are in: first without the receiver subscriptions, then the complete one,
// which the keepalive repeats. Of the orders tried live it is the one used since; that it matters
// is not proven.
func (s *groupRelayAllocateState) JoinRunning(
	ctx context.Context,
	ch relayChannel,
	endpoint *relayEndpoint,
	relayUpdate *groupCallRelay,
	streamSSRCs [9]uint32,
	appDataSSRC uint32,
	participantPIDs []uint32,
) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/99134bb900df3ee83a69d9a38112e623817597ae/datasheets/group-video-reactions.md#L36-L53
	var early, tx [12]byte
	if _, err := rand.Read(early[:]); err != nil {
		return err
	}
	if _, err := rand.Read(tx[:]); err != nil {
		return err
	}
	sent, err := s.ApplyWithSubscriptions(endpoint, relayUpdate, streamSSRCs, appDataSSRC, participantPIDs, 0, tx, func(packet []byte) error {
		if _, err := ch.Send(stun.WithoutReceiverSubscriptions(packet, early, relayUpdate.Key)); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(joinAllocateGap):
		}
		_, err := ch.Send(packet)
		return err
	})
	if err == nil && !sent {
		err = fmt.Errorf("meowcaller: no allocate for the running group call")
	}
	return err
}

// Started takes over the 1:1 allocate that a connection began with.
func (s *groupRelayAllocateState) Started(packet, key []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.packet, s.key = bytes.Clone(packet), bytes.Clone(key)
}

// Answered takes a packet from the relay. news reports whether it is an answer to the current
// allocate that differs from the one before: the repeats are answered too, always alike. pids
// is how many members that allocate asks for.
func (s *groupRelayAllocateState) Answered(packet []byte) (answer allocateAnswer, pids int, news bool) {
	answer.messageType, _ = stun.StunMessageType(packet)
	if answer.messageType != stun.MsgAllocateSuccess && answer.messageType != stun.MsgAllocateError {
		return answer, 0, false
	}
	answered, ok := stun.StunTransactionID(packet)
	if !ok {
		return answer, 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if asked, _ := stun.StunTransactionID(s.packet); !bytes.Equal(answered, asked) {
		return answer, 0, false
	}
	if answer.messageType == stun.MsgAllocateError {
		answer.code, _ = stun.ParseStunErrorCode(packet)
	}
	news = answer != s.answer
	s.answer = answer
	return answer, len(s.pids), news
}

func buildRelayBindingSuccess(request, integrityKey []byte) ([]byte, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L72-L92
	messageType, ok := stun.StunMessageType(request)
	if !ok || messageType != stun.MsgBindingRequest || len(integrityKey) == 0 {
		return nil, false
	}
	transactionID, ok := stun.StunTransactionID(request)
	if !ok || len(transactionID) != 12 {
		return nil, false
	}
	var transaction [12]byte
	copy(transaction[:], transactionID)
	return stun.EncodeStunRequest(stun.MsgBindingSuccess, transaction, nil, integrityKey, true), true
}

func (s *groupRelayAllocateState) SendBindingSuccess(
	request []byte,
	send func([]byte) error,
) ([]byte, bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/bcfb7f0c076b131422c22f024dfff080448e70f4/datasheets/group-media-relay-refresh.md#L77-L111
	if send == nil {
		return nil, false, fmt.Errorf("meowcaller: relay binding-success send is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	response, ok := buildRelayBindingSuccess(request, s.key)
	if !ok {
		return nil, false, nil
	}
	if err := send(response); err != nil {
		return response, true, err
	}
	return response, true, nil
}

// groupRelayData is the relay of a group call as the media loop takes it. A group call
// never prefers an FNA relay, whoever started it: that is for the uplink of a 1:1 call's
// caller, and the calls we start work without.
func groupRelayData(update groupCallUpdate) (*relayData, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L64-L92
	if update.Relay == nil {
		return nil, fmt.Errorf("meowcaller: group call has no authoritative relay")
	}
	groupRelay := update.Relay
	rd := &relayData{
		relayKeyASCII: bytes.Clone(groupRelay.Key),
		relayTokens:   cloneByteSlices(groupRelay.Tokens),
	}
	for _, endpoint := range groupRelay.Endpoints {
		if endpoint.IPv4 == "" || endpoint.Port == 0 {
			continue
		}
		rd.endpoints = append(rd.endpoints, relayEndpoint{
			relayID: endpoint.RelayID, relayName: endpoint.RelayName,
			tokenID: endpoint.TokenID, authTokenID: endpoint.AuthTokenID,
			isFNA:     endpoint.IsFNA,
			addresses: []relayAddress{{ipv4: endpoint.IPv4, port: endpoint.Port}},
		})
	}
	if getMediaRelayEndpoint(rd, false) == nil {
		return nil, fmt.Errorf("meowcaller: group relay has no usable endpoint")
	}
	return rd, nil
}

func connectedRemoteParticipantPIDs(update groupCallUpdate, selfID string) []uint32 {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/99134bb900df3ee83a69d9a38112e623817597ae/datasheets/group-video-reactions.md#L40-L50
	var pids []uint32
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if !device.HasPID || rtp.FormatE2ESrtpParticipantID(device.JID.String()) == selfID {
				continue
			}
			pids = append(pids, device.PID)
		}
	}
	return pids
}

// listed is the allocation's entry for the relay that endpoint is connected to, nil when
// there is none. at tells whether the entry has endpoint's very address, not just its
// relay's name.
func (r *groupCallRelay) listed(endpoint *relayEndpoint) (entry *groupCallRelayEndpoint, at bool) {
	for i := range r.Endpoints {
		candidate := &r.Endpoints[i]
		address := relayAddress{ipv4: candidate.IPv4, port: candidate.Port}
		named := candidate.RelayName == endpoint.relayName && candidate.IsFNA == endpoint.isFNA
		switch {
		case address == endpoint.addresses[0] && named:
			return candidate, true
		case address == endpoint.addresses[0]:
			entry, at = candidate, true
		case named && entry == nil:
			entry = candidate
		}
	}
	return entry, at
}

func (r *groupCallRelay) token(id uint32) ([]byte, error) {
	if int(id) >= len(r.Tokens) || len(r.Tokens[id]) == 0 {
		return nil, fmt.Errorf("meowcaller: group relay token %d is missing", id)
	}
	return r.Tokens[id], nil
}

// moveTarget is the endpoint a group call's media has to move to: the one a new call would
// pick, once the allocation no longer lists the address current is connected to, or wanted if
// that is listed. nil: stay.
func (r *groupCallRelay) moveTarget(current *relayEndpoint, wanted string) (*relayEndpoint, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/commit/17143176fe4aee1b6af2231ce7c2c1ac35076132 (groupRelayMigrationTarget)
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/5d8f97fe2d73f96d2e042769b432be56b6dc747b/wacore/src/voip/engine.rs#L1883-L1948
	_, at := r.listed(current)
	if at && (wanted == "" || wanted == current.relayName) {
		return nil, nil
	}
	rd, err := groupRelayData(groupCallUpdate{Relay: r})
	if err != nil {
		return nil, err
	}
	rd.elected = wanted
	target := getMediaRelayEndpoint(rd, false)
	if at && target.relayName != wanted { // it is not listed (any more)
		return nil, nil
	}
	// Without its credentials the relay would refuse us: do not leave the current one for it.
	if len(r.Key) == 0 {
		return nil, fmt.Errorf("meowcaller: group relay has no key")
	}
	if _, err = r.token(target.tokenID); err != nil {
		return nil, err
	}
	return target, nil
}

// errGroupRelayLost ends the media, and with it the call: its relay moved and we could not
// follow.
var errGroupRelayLost = errors.New("meowcaller: lost the group call's relay")

// allocateGroupRelay sends the allocate for a roster's relay at endpoint through send, if
// that is news to the relay.
type allocateGroupRelay func(endpoint *relayEndpoint, roster *groupCallUpdate, send func([]byte) (int, error)) (sent bool, err error)

// refreshGroupRelay brings the media in line with the relay that el says, which is one the call's
// roster lists, and reports whether it sent an allocate. A group call we start moves so when the
// first member joins.
//
// The new channel is allocated before it takes over, so no RTP reaches a relay that does
// not know us. Each round reads the roster anew: it can change during the dial. If the relay we
// are on is not listed any more and none that is can be reached, the media ends
// (errGroupRelayLost).
//
// While el holds, the media stays where it is. A relay that is not listed any more gets the
// allocate it had, and may go away: the move counts as begun.
func (e *engine) refreshGroupRelay(
	ctx context.Context,
	callID string,
	link *relayLink,
	el *relayElector,
	allocate allocateGroupRelay,
) (sent, moved bool, err error) {
	// Source of truth: https://github.com/purpshell/meowcaller/commit/17143176fe4aee1b6af2231ce7c2c1ac35076132 (migrateGroupRelay)
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/5d8f97fe2d73f96d2e042769b432be56b6dc747b/src/voip/transport/native.rs#L850-L864
	el.leaving = false
	defer func() {
		if !el.leaving {
			link.endMove()
		}
	}()
	var failed relayAddress
	var failure error
	for {
		at := link.Endpoint()
		wanted, hold := el.next(time.Now(), at.relayName)
		roster, follow := e.groupRelayRoster(callID)
		if roster == nil {
			return sent, moved, nil
		}
		if wanted != "" && roster.Relay.TransactionID != el.transactionID {
			continue // it came just now
		}
		_, listed := roster.Relay.listed(at)
		if follow && hold && !listed {
			link.startMove()
			el.leaving = true
			return sent, moved, nil
		}
		var next *relayEndpoint
		if follow && !hold {
			if next, err = roster.Relay.moveTarget(at, wanted); err != nil {
				return sent, moved, err
			}
		}
		if next == nil {
			again, err := allocate(at, roster, link.SendFirst)
			return sent || again, moved, err
		}
		if failure != nil && next.addresses[0] == failed {
			err = fmt.Errorf("%w: %w", errGroupRelayLost, failure)
			link.close(err)
			return sent, moved, err
		}
		e.c.log.Info().
			Str("call_id", callID).
			Str("from", at.relayName).
			Str("to", next.relayName).
			Bool("listed", listed).
			Bool("tried", el.trying).Msg("the group call's relay moved, reconnecting media")
		link.startMove()
		if err = e.moveGroupRelay(ctx, link, next, roster, allocate); err != nil {
			if ctx.Err() != nil {
				return sent, moved, err
			}
			failed, failure = next.addresses[0], err
			if next.relayName == wanted {
				el.failed(wanted, at.relayName, listed)
			}
			continue
		}
		e.c.log.Info().Str("call_id", callID).Str("relay_name", next.relayName).Msg("media runs over the new relay")
		el.moved(next.relayName)
		sent, moved, failure = true, true, nil
	}
}

// relayAfterFailure is the relay the call's roster names now, for media that could not
// start on failed; nil if that is still the one, or the call is over.
func (e *engine) relayAfterFailure(ctx context.Context, callID string, failed *relayEndpoint) *relayData {
	roster, follow := e.groupRelayRoster(callID)
	if !follow || ctx.Err() != nil {
		return nil
	}
	rd, err := groupRelayData(*roster)
	if err != nil || failed != nil && getMediaRelayEndpoint(rd, false).addresses[0] == failed.addresses[0] {
		return nil
	}
	return rd
}

func (e *engine) moveGroupRelay(
	ctx context.Context,
	link *relayLink,
	target *relayEndpoint,
	roster *groupCallUpdate,
	allocate allocateGroupRelay,
) error {
	ch, err := e.dialRelay(ctx, target)
	if err != nil {
		return err
	}
	if _, err = allocate(target, roster, ch.Send); err == nil {
		err = e.sendConsentPing(ch.Send)
	}
	if err != nil {
		_ = ch.Close()
		return err
	}
	return link.replace(ch, target)
}

// groupRelayRoster is a copy of the call's committed roster if it has a relay, else nil.
// follow is false for a 1:1 call whose rosters named only the peer (multiParty): it stays on
// the relay it was set up with.
func (e *engine) groupRelayRoster(callID string) (roster *groupCallUpdate, follow bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.calls[callID]
	if m == nil || m.groupUpdate == nil || m.groupUpdate.Relay == nil {
		return nil, false
	}
	cloned := cloneGroupCallUpdate(*m.groupUpdate)
	return &cloned, m.multiParty()
}
