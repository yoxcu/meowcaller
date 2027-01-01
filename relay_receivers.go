package meowcaller

import (
	"slices"
	"time"
)

// Of a call with two relay connections, the one that the others' media arrives on must not be
// closed: nothing arrives at that relay any more then. The relay mostly stays with the first,
// but it can go on over the other one, so it is the packets that tell.

// A member's media counts as gone over to a connection after this many packets in a row, over
// this time. Fewer can be strays.
const (
	receiveRun        = 500 * time.Millisecond
	receiveRunPackets = 5
)

// relayReceiver says which of the two connections the others' media arrives on.
type relayReceiver uint8

const (
	receiverFirst  relayReceiver = iota // also while nobody was heard
	receiverUplink                      // of every member that was heard
	receiverUndecided
)

// relayReceivers follows on which connection each member's authenticated packets arrive.
type relayReceivers map[uint32]*memberReceiver // by PID

type memberReceiver struct {
	ch       relayChannel // where their media arrives; nil: not known yet
	last     time.Time    // their last packet there
	next     relayChannel // where it may have gone over to; nil: nowhere
	since    time.Time    // the first and
	nextLast time.Time    // the last of
	packets  int          // the packets in a row there
}

// packet takes a packet of the member pid that arrived over ch, first being the first connection.
func (r relayReceivers) packet(now time.Time, pid uint32, ch, first relayChannel) {
	m := r[pid]
	if m == nil {
		m = &memberReceiver{}
		r[pid] = m
	}
	if m.ch == nil && ch == first {
		m.ch = ch
	}
	if ch == m.ch {
		m.last, m.next, m.packets = now, nil, 0
		return
	}
	if ch != m.next {
		m.next, m.since, m.packets = ch, now, 0
	}
	m.nextLast = now
	if m.packets++; m.packets >= receiveRunPackets && now.Sub(m.since) >= receiveRun {
		*m = memberReceiver{ch: ch, last: now}
	}
}

// retain forgets who is not connected any more.
func (r relayReceivers) retain(pids []uint32) {
	for pid := range r {
		if !slices.Contains(pids, pid) {
			delete(r, pid)
		}
	}
}

// closed forgets what arrived over ch.
func (r relayReceivers) closed(ch relayChannel) {
	for pid, m := range r {
		if m.next == ch {
			m.next, m.packets = nil, 0
		}
		if m.ch == ch {
			m.ch = nil
		}
		if m.ch == nil && m.next == nil {
			delete(r, pid)
		}
	}
}

// receiver is receiverUndecided while members are split over the connections, or one of them may
// be going over.
func (r relayReceivers) receiver(uplink relayChannel) relayReceiver {
	var onFirst, onUplink bool
	for _, m := range r {
		switch {
		case m.next != nil:
			return receiverUndecided
		case m.ch == uplink:
			onUplink = true
		default:
			onFirst = true
		}
	}
	switch {
	case onFirst && onUplink:
		return receiverUndecided
	case onUplink:
		return receiverUplink
	}
	return receiverFirst
}

// lastOn is when the last packet arrived over ch, zero for never.
func (r relayReceivers) lastOn(ch relayChannel) (last time.Time) {
	for _, m := range r {
		if m.ch == ch && m.last.After(last) {
			last = m.last
		}
		if m.next == ch && m.nextLast.After(last) {
			last = m.nextLast
		}
	}
	return last
}
