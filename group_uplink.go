package meowcaller

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"
)

// Variables for tests.
var (
	// groupUplinkSettle is how long after a member's first packet we connect anew. The
	// connection has to be younger than theirs, and its first allocate later than theirs, both
	// of which that packet proves; the rest is for the key of their roster, which comes some
	// 0.1 s after it, and to take in who joins at the same time. That such a connection is
	// enough by itself is seen live for its first 11 s only.
	groupUplinkSettle = time.Second
	// groupUplinkWait is how long we wait for that packet, and between attempts to connect.
	groupUplinkWait = 5 * time.Second
)

// groupUplink decides when a group call's media needs a new connection to go out on.
//
// With two or more others in a call, the relay does not forward our media to a member who
// connected to it after we did: they see us as reconnecting. It accepts every allocate for
// them, and none changes that. It does forward what we send over a connection younger than
// theirs. What it forwards to us mostly keeps coming over our first connection, once it went on
// over the new one, and it stops for good when the connection it comes over is closed
// (relayReceiver). All of this is seen from outside, in live calls; why the relay does so is not
// known.
type groupUplink struct {
	nudge   func() // has roster called again
	connect func(context.Context) error
	ready   func() bool // a connection may be closed: another can follow it
	drop    func()      // leaves one connection only, the one that receives
	timer   *time.Timer // of the next member's time
	log     zerolog.Logger

	mu         sync.Mutex
	started    bool // the first roster is in: its members were there before us
	members    map[uint32]*uplinkMember
	arrived    map[uint32]time.Time // the first packet of a PID no roster has named yet
	connecting bool
	changes    int // of the connections by lost and moved
	notBefore  time.Time
}

// uplinkMember is what we know about a connected member's device.
type uplinkMember struct {
	joined, heard time.Time // zero: not heard yet
	reach         uplinkReach
}

// overUplink says that a connection we decided on at now carries our media to them, unless they
// were heard only since: it may be older than theirs.
func (m *uplinkMember) overUplink(now time.Time) {
	if !m.heard.After(now) {
		m.reach = reachUplink
	}
}

// uplinkReach is what our media reaches a member over.
type uplinkReach uint8

const (
	reachNone uplinkReach = iota
	reachFirst
	reachUplink
)

func newGroupUplink(nudge func(), connect func(context.Context) error, ready func() bool, drop func(), log zerolog.Logger) *groupUplink {
	u := &groupUplink{
		nudge: nudge, connect: connect, ready: ready, drop: drop, log: log, timer: time.AfterFunc(time.Hour, nudge),
		members: make(map[uint32]*uplinkMember), arrived: make(map[uint32]time.Time),
	}
	u.timer.Stop()
	return u
}

func (u *groupUplink) stop() { u.timer.Stop() }

// heard takes the first packet under a PID.
func (u *groupUplink) heard(now time.Time, pid uint32) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if m := u.members[pid]; m == nil {
		u.arrived[pid] = now // ahead of the roster
	} else if m.heard.IsZero() {
		m.heard = now
		if m.reach == reachUplink { // made without waiting for them any longer, so maybe too early
			m.reach = reachNone
		}
	}
}

// roster takes the PIDs of the connected others, and connects if one of them needs it.
func (u *groupUplink) roster(ctx context.Context, now time.Time, pids []uint32) {
	u.mu.Lock()
	defer u.mu.Unlock()
	reach, wait := u.update(now, pids)
	if u.alone() {
		u.drop() // also one that came up after the others had left
		return
	}
	if len(reach) == 0 {
		if wait > 0 {
			u.timer.Reset(wait)
		}
		return
	}
	if !u.ready() {
		return // called again within a second
	}
	u.connecting = true
	changes, retry := u.changes, groupUplinkWait // read here, as tests change it back
	go func() {
		err := u.connect(ctx)
		u.mu.Lock()
		u.connecting = false
		if err != nil {
			u.notBefore = time.Now().Add(retry)
		} else if changes == u.changes {
			for _, m := range reach {
				m.overUplink(now)
			}
		}
		u.mu.Unlock()
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			u.log.Warn().Err(err).Msg("no new relay connection for our media, who joined last may not get it")
		default:
			u.log.Info().Int("members", len(reach)).Msg("our media goes over a new relay connection")
		}
		u.nudge() // somebody may have joined meanwhile
	}()
}

// alone says that the first connection is enough: nobody is there but one who gets our media
// over it. Who joined after another does not, also once that other has left.
func (u *groupUplink) alone() bool {
	for _, m := range u.members {
		if m.reach != reachFirst {
			return false
		}
	}
	return len(u.members) < 2
}

// update returns the members to connect for now, and else in how long somebody is due, 0:
// nobody.
func (u *groupUplink) update(now time.Time, pids []uint32) (reach []*uplinkMember, wait time.Duration) {
	members := make(map[uint32]*uplinkMember, len(pids))
	for pid := range u.members {
		if !slices.Contains(pids, pid) { // an uplink keeps its allocate, which names them
			u.changes++
			for _, m := range u.members {
				if m.reach == reachUplink && len(pids) > 1 { // one who is left still gets our media over it
					m.reach = reachNone
				}
			}
			break
		}
	}
	for _, pid := range pids {
		m := u.members[pid]
		if m == nil {
			m = &uplinkMember{joined: now, heard: u.arrived[pid]}
			if !u.started || len(pids) == 1 { // the first to join gets our media over any connection
				m.reach = reachFirst
			}
		}
		members[pid] = m
	}
	u.members, u.started = members, true
	clear(u.arrived)
	if u.connecting {
		return nil, 0
	}
	for _, m := range members {
		var due time.Time
		switch {
		case m.reach != reachNone:
			continue
		case m.heard.IsZero():
			due = m.joined.Add(groupUplinkWait)
		default:
			due = m.heard.Add(groupUplinkSettle)
		}
		if due.Before(u.notBefore) {
			due = u.notBefore
		}
		if left := due.Sub(now); left <= 0 {
			reach = append(reach, m)
		} else if wait == 0 || left < wait {
			wait = left
		}
	}
	return reach, wait
}

// lost says that the uplink died: whoever got our media over it does not any more.
func (u *groupUplink) lost() {
	u.mu.Lock()
	u.changes++
	u.notBefore = time.Now().Add(groupUplinkSettle)
	for _, m := range u.members {
		if m.reach == reachUplink {
			m.reach = reachNone
		}
	}
	u.mu.Unlock()
	u.log.Warn().Msg("the relay connection for our media is lost, sending over the first one")
	u.nudge()
}

// moved says that we are at another relay, over one connection. All others move as well, and who
// is there before us is not known: they count as joined now. With after, they were all there
// before us, as when we join.
func (u *groupUplink) moved(now time.Time, after bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.changes++
	for _, m := range u.members {
		*m = uplinkMember{joined: now}
		if after || len(u.members) == 1 {
			m.reach = reachFirst
		}
	}
}

// openUplink connects once more to the relay link is at, for our media. The relay gets the
// current allocate and a ping before any of it. That first allocate names every member: later
// ones on the same connection may not change who gets our media.
func (e *engine) openUplink(ctx context.Context, link *relayLink, allocate *groupRelayAllocateState) error {
	endpoint := link.Endpoint()
	ch, err := e.dialRelay(ctx, endpoint)
	if err != nil {
		return err
	}
	own := allocate.Current()
	return link.setUplink(ch, endpoint, own, func() error {
		if _, err := ch.Send(own); err != nil {
			return err
		}
		return e.sendConsentPing(ch.Send)
	})
}
