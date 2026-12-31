package meowcaller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/purpshell/meowcaller/diag"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// Client is the managed entry point to the WhatsApp calling stack. It wraps a
// *whatsmeow.Client and drives direct and group call lifecycles. Construct it
// before connecting whatsmeow so the raw call adapter can be installed safely.
//
// The library never configures logging; pass WithLogger to surface its debug/trace.
type Client struct {
	wa    *whatsmeow.Client
	log   zerolog.Logger
	diag  *diag.Recorder
	names jidNames // WithJIDFormatter: how log lines and errors name JIDs
	eng   *engine

	offerGate       func(IncomingOffer) bool
	mediaPacketConn func(relayAddr *net.UDPAddr) (net.PacketConn, error)

	getGroupInfo func(context.Context, types.JID) (*types.GroupInfo, error)
	ownGroupJIDs func() []types.JID

	mu             sync.Mutex
	onIncomingCall func(*Call)
}

// CallOptions controls media negotiated for an outbound call.
type CallOptions struct {
	// Video advertises a WhatsApp video call. The caller must provide encoded H.264
	// access units with Call.SendVideo after media is active.
	Video bool
}

// minGroupCallTargets and MaxGroupCallTargets bound an outbound group call's distinct
// remote targets (the call's connected-limit of 32 counts this client too). An
// integrator that checks a roster before it rings anyone reads the upper bound here;
// fewer than two targets is a 1:1 call or none.
const (
	minGroupCallTargets = 2
	MaxGroupCallTargets = 31
)

// errGroupTooSmall and errGroupTooLarge are GroupCallWithOptions' errors for a target
// count outside minGroupCallTargets to MaxGroupCallTargets (upstream's texts).
var (
	errGroupTooSmall = errors.New("meowcaller: group call requires at least two distinct remote targets")
	errGroupTooLarge = fmt.Errorf("meowcaller: group call supports at most %d remote targets", MaxGroupCallTargets)
)

// GroupCallOptions controls media and optional chat binding for an outbound group call.
type GroupCallOptions struct {
	// GroupJID binds the call to a WhatsApp group. Leave empty for an ad-hoc call.
	GroupJID string
	// Video advertises an H.264 group video call.
	Video bool
}

// NewClient wraps a connected whatsmeow client and installs the call event handlers.
// Construct it before the whatsmeow client connects so the low-level <ack>/<call>
// interception is in place before the receive loop starts.
func NewClient(wa *whatsmeow.Client, opts ...Option) *Client {
	cfg := resolveConfig(opts)
	c := &Client{
		wa: wa, log: cfg.log, diag: cfg.diag, names: cfg.names,
		offerGate:       cfg.offerGate,
		mediaPacketConn: cfg.mediaPacketConn,
		getGroupInfo:    wa.GetGroupInfo,
		ownGroupJIDs: func() []types.JID {
			return []types.JID{wa.Store.GetJID(), wa.Store.GetLID()}
		},
	}
	c.eng = newEngine(c)
	c.eng.install()
	return c
}

// Call places a 1:1 call to target (a phone number, a phone JID, or an @lid JID),
// returning the live Call once the offer is on the wire. Attach a Player and listeners
// to the returned Call; media starts automatically once the peer answers and the relay
// endpoint arrives.
func (c *Client) Call(ctx context.Context, target string) (*Call, error) {
	return c.CallWithOptions(ctx, target, CallOptions{})
}

// CallWithOptions places a 1:1 call with explicit media options.
func (c *Client) CallWithOptions(ctx context.Context, target string, opts CallOptions) (*Call, error) {
	return c.eng.placeCall(ctx, target, opts)
}

// GroupCall places an audio group call to at least two remote targets.
func (c *Client) GroupCall(ctx context.Context, targets ...string) (*Call, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ceaa2156015e8f24e09328fb7a9c89203295efff/datasheets/api-initial-group-call.md#L61-L107
	return c.GroupCallWithOptions(ctx, targets, GroupCallOptions{})
}

// GroupCallWithOptions places a group call with explicit media and group binding.
func (c *Client) GroupCallWithOptions(
	ctx context.Context,
	targets []string,
	opts GroupCallOptions,
) (*Call, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ceaa2156015e8f24e09328fb7a9c89203295efff/datasheets/api-initial-group-call.md#L61-L107
	return c.eng.placeGroupCall(ctx, targets, opts)
}

// JoinGroupCall goes into the group call callID of creator, which runs already: one this
// client left, or one whose ring it did not answer. It asks the server how the call stands
// and then sends one accept; nobody is rung. The call is a video call if the server says
// so. It returns once the accept is sent; the call's roster, relay and key come after that,
// and OnEnd reports "server:<code>" if the server refuses the accept.
//
// ErrGroupCallOver: nobody is in the call any more. ErrGroupCallUnknown: the server did not
// say, within a few seconds.
func (c *Client) JoinGroupCall(ctx context.Context, callID string, creator types.JID) (*Call, error) {
	return c.eng.joinGroupCall(ctx, callID, creator)
}

// CheckGroupCall asks the server whether the group call callID of creator still runs, without
// going into it: nil if someone other than this account is connected, else ErrGroupCallOver,
// ErrGroupCallUnknown or why it could not ask.
func (c *Client) CheckGroupCall(ctx context.Context, callID string, creator types.JID) error {
	_, err := c.eng.queryLobby(ctx, callID, creator)
	return err
}

// GroupCallByID places an audio call to every remote member of a WhatsApp group.
// The groupID may be a bare numeric ID or a canonical @g.us JID.
func (c *Client) GroupCallByID(ctx context.Context, groupID string) (*Call, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L84-L115
	return c.GroupCallByIDWithOptions(ctx, groupID, GroupCallOptions{})
}

// GroupCallByIDWithOptions resolves a WhatsApp group roster and places one bound
// group call to all remote members with explicit media options.
func (c *Client) GroupCallByIDWithOptions(
	ctx context.Context,
	groupID string,
	opts GroupCallOptions,
) (*Call, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L84-L115
	groupJID, targets, err := c.groupCallTargets(ctx, groupID)
	if err != nil {
		return nil, err
	}
	if len(targets) < minGroupCallTargets {
		return nil, errors.New("meowcaller: group call by ID requires at least two remote members")
	}
	if len(targets) > MaxGroupCallTargets {
		return nil, fmt.Errorf(
			"meowcaller: group call by ID has %d remote members; at most %d can be called",
			len(targets), MaxGroupCallTargets,
		)
	}
	opts.GroupJID = groupJID.String()
	targetIDs := make([]string, len(targets))
	for i, target := range targets {
		targetIDs[i] = target.String()
	}
	return c.GroupCallWithOptions(ctx, targetIDs, opts)
}

// GroupCallTargets returns the members a call to the WhatsApp group groupID rings, as
// GroupCallByIDWithOptions reads them: every member but this client (matched by JID,
// phone number and LID), each named by its LID when the roster has one. It applies no
// size bound. The groupID may be a bare numeric ID or a canonical @g.us JID.
func (c *Client) GroupCallTargets(ctx context.Context, groupID string) ([]types.JID, error) {
	_, targets, err := c.groupCallTargets(ctx, groupID)
	return targets, err
}

func (c *Client) groupCallTargets(ctx context.Context, groupID string) (types.JID, []types.JID, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L84-L115
	groupJID, err := parseGroupCallID(groupID)
	if err != nil {
		return types.EmptyJID, nil, err
	}
	if c.getGroupInfo == nil {
		return types.EmptyJID, nil, errors.New("meowcaller: group roster lookup is unavailable")
	}
	info, err := c.getGroupInfo(ctx, groupJID)
	if err != nil {
		return types.EmptyJID, nil, fmt.Errorf("meowcaller: get group info: %w", err)
	}
	if info == nil {
		return types.EmptyJID, nil, errors.New("meowcaller: group roster lookup returned no group")
	}
	return groupJID, remoteGroupCallTargets(info.Participants, c.groupSelfJIDs()), nil
}

func parseGroupCallID(raw string) (types.JID, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L106-L115
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return types.EmptyJID, errors.New("meowcaller: group ID is required")
	}
	if !strings.ContainsRune(raw, '@') {
		raw += "@" + types.GroupServer
	}
	jid, err := types.ParseJID(raw)
	if err != nil || jid.Server != types.GroupServer || jid.User == "" {
		return types.EmptyJID, errors.New("meowcaller: invalid group JID")
	}
	return jid.ToNonAD(), nil
}

// groupSelf is this client's account as the group rules match it: its JIDs without
// devices. An entry is ours when any of its identities is in it.
type groupSelf map[types.JID]struct{}

func groupSelfSet(self []types.JID) groupSelf {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L108-L115
	set := make(groupSelf, len(self))
	for _, jid := range self {
		if jid = jid.ToNonAD(); !jid.IsEmpty() {
			set[jid] = struct{}{}
		}
	}
	return set
}

func (s groupSelf) has(identities ...types.JID) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L108-L115
	for _, jid := range identities {
		if jid = jid.ToNonAD(); !jid.IsEmpty() {
			if _, ok := s[jid]; ok {
				return true
			}
		}
	}
	return false
}

// ownOtherDevice reports whether jid is a device of our account other than this one.
func (c *Client) ownOtherDevice(jid types.JID) bool {
	for _, own := range c.groupSelfJIDs() {
		if !own.IsEmpty() && jid.User == own.User && jid.Server == own.Server && jid.Device != own.Device {
			return true
		}
	}
	return false
}

func (c *Client) groupSelfJIDs() []types.JID {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L108-L115
	if c.ownGroupJIDs == nil {
		return nil
	}
	return c.ownGroupJIDs()
}

// remoteGroupCallTargets drops self and repeated members (by any of JID, phone number
// and LID) and names each remaining member by its LID, else its JID, else its number:
// the call is keyed to LIDs, and a log of its targets then carries no phone number.
func remoteGroupCallTargets(
	participants []types.GroupParticipant,
	self []types.JID,
) []types.JID {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/c52f804a98140e46516e91a9d2495f174f894a2a/datasheets/api-initial-group-call.md#L108-L115
	seen := groupSelfSet(self)
	targets := make([]types.JID, 0, len(participants))
	for _, participant := range participants {
		identities := []types.JID{
			participant.LID.ToNonAD(),
			participant.JID.ToNonAD(),
			participant.PhoneNumber.ToNonAD(),
		}
		duplicate := seen.has(identities...)
		for _, jid := range identities {
			if !jid.IsEmpty() {
				seen[jid] = struct{}{}
			}
		}
		if duplicate {
			continue
		}
		target := types.EmptyJID
		for _, jid := range identities {
			if !jid.IsEmpty() {
				target = jid
				break
			}
		}
		if target.IsEmpty() {
			continue
		}
		targets = append(targets, target)
	}
	return targets
}

// HookError reports whether the library could install its handlers into the
// wrapped whatsmeow client. When it is not nil, inbound offers still arrive as
// whatsmeow events but outbound calls and relay allocation do not work, so a
// caller should treat calls as unavailable. Check it after a whatsmeow update.
func (c *Client) HookError() error {
	return c.eng.requireRawCallAdapter()
}

// OnIncomingCall registers the listener fired for each inbound call offer. The handler
// receives a Call that has not been answered yet; call Answer or Reject on it. Only the
// most recently registered listener is used.
func (c *Client) OnIncomingCall(fn func(*Call)) {
	c.mu.Lock()
	c.onIncomingCall = fn
	c.mu.Unlock()
}

// incomingCallHandler returns the registered inbound-call listener, or nil.
func (c *Client) incomingCallHandler() func(*Call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.onIncomingCall
}
