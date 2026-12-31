package meowcaller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

var (
	// ErrGroupCallOver is the error of JoinGroupCall and CheckGroupCall when nobody else is in the
	// call any more.
	ErrGroupCallOver = errors.New("meowcaller: the group call is over")
	// ErrGroupCallUnknown is their error when the server gave no usable answer.
	ErrGroupCallUnknown = errors.New("meowcaller: the server did not say whether the group call still runs")
)

// lobbyTimeout is how long joinGroupCall waits for the answer to its query.
const lobbyTimeout = 5 * time.Second

// joinGroupCall is Client.JoinGroupCall. The lobby's roster is not installed: it may hold
// PIDs, and a member with one means to callers of OnGroupState that the call runs with us in
// it. The group_update that follows the accept has everything.
func (e *engine) joinGroupCall(ctx context.Context, callID string, creator types.JID) (*Call, error) {
	if err := e.requireRawCallAdapter(); err != nil {
		return nil, err
	}
	held := func() error {
		if e.lookup(callID) != nil {
			return fmt.Errorf("meowcaller: call %s is known here already", callID)
		}
		return nil
	}
	if err := held(); err != nil {
		return nil, err
	}
	lobby, err := e.queryLobby(ctx, callID, creator)
	if err != nil {
		return nil, err
	}
	if err = held(); err != nil { // it rang here meanwhile
		return nil, err
	}
	call, m := e.enterGroupCall(callID, lobby.CallCreator, lobby.Media == "video", CallPhaseConnecting, e.nextCallNodeID())
	if err = e.answerGroup(call, m); err != nil {
		return nil, err
	}
	return call, nil
}

// queryLobby asks the server how the group call callID stands; an error unless someone
// other than our account is connected.
func (e *engine) queryLobby(ctx context.Context, callID string, creator types.JID) (*signaling.GroupCallUpdate, error) {
	requestID := e.nextCallNodeID()
	node, err := signaling.BuildLobbyQuery(callID, creator, requestID)
	if err != nil {
		return nil, err
	}
	qctx, cancel := context.WithTimeout(ctx, lobbyTimeout)
	defer cancel()
	ack, err := e.requestCall(qctx, node, requestID)
	if err != nil {
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w (no answer within %s)", ErrGroupCallUnknown, lobbyTimeout)
		}
		return nil, fmt.Errorf("meowcaller: ask how the group call stands: %w", err)
	}
	if ack.Tag != "ack" { // whatsmeow answers every request so when the connection is lost
		return nil, errors.New("meowcaller: ask how the group call stands: the connection was lost")
	}
	return e.readLobby(callID, ack)
}

// readLobby is queryLobby's answer. An error ack counts as over, as does one without a
// roster: which of them the server sends for a call that ended is not known.
func (e *engine) readLobby(callID string, ack *waBinary.Node) (*signaling.GroupCallUpdate, error) {
	log := e.c.log.With().Str("call_id", callID).Logger()
	if code := ack.AttrGetter().OptionalString("error"); code != "" {
		log.Info().Str("error_code", code).Msg("group call lobby: refused")
		return nil, ErrGroupCallOver
	}
	lobby, ok, err := signaling.ParseInitialGroupCallAck(ack)
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w (%w)", ErrGroupCallUnknown, err)
	case !ok:
		log.Info().Msg("group call lobby: no roster")
		return nil, ErrGroupCallOver
	case lobby.CallID != callID || lobby.CallCreator.IsEmpty():
		return nil, fmt.Errorf("%w (the answer is about another call)", ErrGroupCallUnknown)
	}
	ours := groupSelfSet(e.c.groupSelfJIDs())
	connected := 0
	for _, p := range lobby.Participants {
		if p.State == "connected" && !ours.has(p.JID, p.PN) {
			connected++
		}
	}
	log.Info().Str("media", lobby.Media).Int("users", len(lobby.Participants)).Int("connected", connected).
		Uint32("transaction_id", lobby.TransactionID).Msg("group call lobby")
	if connected == 0 {
		return nil, ErrGroupCallOver
	}
	return lobby, nil
}
