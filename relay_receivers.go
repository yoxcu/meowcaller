package meowcaller

import "time"

// Of a call with two relay connections, the one that the others' media arrives on must not be
// closed: nothing arrives at that relay any more then. The relay mostly stays with the first,
// but it can go on over the other one, with everybody's media at once, so it is the packets that
// tell, whoever they are from.

// The others' media counts as gone over to a connection once this many packets in a row came
// there, over this time. Fewer can be strays. A member who sends little, seen live with 2 packets
// a second at the least, is heard on the other connection within it if they did not go over.
const (
	receiveRun        = 2 * time.Second
	receiveRunPackets = 5
)

// relayReceiver follows which of two connections the members' authenticated packets arrive on.
// Silence changes nothing, nor does who leaves.
type relayReceiver struct {
	ch      relayChannel // where the last packet came
	since   time.Time    // the first and
	packets int          // the number of the packets in a row there
	settled bool         // it is ch that receives
}

// packet takes a packet of a member that arrived over ch.
func (r *relayReceiver) packet(now time.Time, ch relayChannel) {
	if ch != r.ch {
		*r = relayReceiver{ch: ch, since: now}
	}
	r.packets++
	if r.packets >= receiveRunPackets && now.Sub(r.since) >= receiveRun {
		r.settled = true
	}
}
