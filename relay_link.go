package meowcaller

import (
	"bytes"
	"errors"
	"sync"
	"time"

	"github.com/rs/zerolog"
)

var (
	errRelayLinkClosed   = errors.New("meowcaller: relay link is closed")
	errReceiverUndecided = errors.New("meowcaller: which relay connection receives is not clear")
)

// relayChannel is one open relay media channel: relay.RelayMediaChannel, or a test's.
// Close ends a Recv that waits.
type relayChannel interface {
	Send(packet []byte) (int, error)
	Recv(buf []byte) (int, error)
	Backlog() (bytes uint64, wait time.Duration)
	Close() error
}

// relayLink is a media loop's connection to its relay: one channel, and in a group call at
// times a second one that carries what we send (groupUplink says why). The first receives, but
// the relay can go on with the others' media on the second, which then takes the first one's
// place: the one that receives is never closed, and neither while that is not clear
// (relayReceiver). A group call that moves to another relay replaces both underneath, while the
// senders and the receive loop keep going: what they hold per call (SSRCs, sequence numbers,
// SRTP keys and counters) is not the channels'. While a move is under way the first channel may
// die of itself; then the reader waits for the move's outcome and packets are dropped, as the
// network drops them.
type relayLink struct {
	mu       sync.Mutex
	ch       relayChannel
	uplink   relayChannel // carries our media; nil: ch does
	allocate []byte       // the uplink's, for as long as it lives
	endpoint *relayEndpoint
	moving   chan struct{} // closed once the move under way is over; nil: none
	closed   bool
	cause    error // Recv's error once it is closed

	rx         chan relayPacket
	done       chan struct{} // closed with the link
	from       relayChannel  // of the packet Recv returned last; its caller's
	receiver   relayReceiver // of the two channels; unused while there is one
	postponed  bool          // a close, as the receiver is not clear; logged
	log        zerolog.Logger
	uplinkLost func() // runs, on any goroutine, when the uplink died; nil: nobody asks
}

// relayPacket is a packet and the channel it came from.
type relayPacket struct {
	data []byte
	ch   relayChannel
}

func newRelayLink(ch relayChannel, endpoint *relayEndpoint) *relayLink {
	l := &relayLink{ch: ch, endpoint: endpoint, rx: make(chan relayPacket, 64), done: make(chan struct{})}
	if ch != nil {
		go l.read(ch)
	}
	return l
}

// Endpoint is the relay endpoint the link is connected to.
func (l *relayLink) Endpoint() *relayEndpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.endpoint
}

// carrier is the channel our media goes to.
func (l *relayLink) carrier() relayChannel {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.uplink != nil {
		return l.uplink
	}
	return l.ch
}

// Send sends one packet of our media. One that failed on a channel replaced or lost meanwhile
// goes to the one that carries it now.
func (l *relayLink) Send(packet []byte) (int, error) {
	for {
		ch := l.carrier()
		n, err := ch.Send(packet)
		if err == nil {
			return n, nil
		}
		if l.loseUplink(ch) {
			continue
		}
		if again, dropped := l.afterFailure(ch, l.carrier()); again {
			continue
		} else if dropped {
			return len(packet), nil
		}
		return n, err
	}
}

// KeepAlive repeats allocate and ping on the first channel, and on the uplink the ping and the
// allocate it was opened with. An error is the first channel's.
func (l *relayLink) KeepAlive(allocate, ping []byte) error {
	l.mu.Lock()
	uplink, own := l.uplink, l.allocate
	l.mu.Unlock()
	if uplink != nil {
		for _, packet := range [][]byte{own, ping} {
			if _, err := uplink.Send(packet); err != nil {
				l.loseUplink(uplink)
				break
			}
		}
	}
	for _, packet := range [][]byte{allocate, ping} {
		if len(packet) == 0 {
			continue
		}
		if _, err := l.SendFirst(packet); err != nil {
			return err
		}
	}
	return nil
}

// SendFirst sends packet on the first channel, or the one that replaced it meanwhile.
func (l *relayLink) SendFirst(packet []byte) (int, error) {
	for {
		l.mu.Lock()
		ch := l.ch
		l.mu.Unlock()
		n, err := ch.Send(packet)
		if err == nil {
			return n, nil
		}
		if l.replaceDead(ch) {
			continue
		}
		l.mu.Lock()
		now := l.ch
		l.mu.Unlock()
		if again, dropped := l.afterFailure(ch, now); again {
			continue
		} else if dropped {
			return len(packet), nil
		}
		return n, err
	}
}

// Reply answers the packet that Recv returned last, on the channel it came from. It is for
// Recv's caller.
func (l *relayLink) Reply(packet []byte) (int, error) {
	l.mu.Lock()
	uplink := l.uplink
	l.mu.Unlock()
	if uplink == nil || l.from != uplink {
		return l.SendFirst(packet)
	}
	if n, err := uplink.Send(packet); err == nil {
		return n, nil
	}
	l.loseUplink(uplink)
	return len(packet), nil // its loss is not the link's
}

// fromHere says that the packet Recv returned last came over the relay the link is at now, on
// either channel. It is for Recv's caller.
func (l *relayLink) fromHere() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.isHere(l.from)
}

func (l *relayLink) isHere(ch relayChannel) bool {
	return ch == l.ch || l.uplink != nil && ch == l.uplink
}

// heard says that the packet Recv returned last is one of a member, authenticated. It is for
// Recv's caller.
func (l *relayLink) heard() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.uplink != nil && l.isHere(l.from) {
		l.receiver.packet(time.Now(), l.from)
	}
}

// ready says that one of the two channels, if there are two, could be closed now.
func (l *relayLink) ready() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.decide() != nil
}

// decide is the channel that receives, nil while that is not clear; it logs once that both stay
// open then. l.mu must be held.
func (l *relayLink) decide() relayChannel {
	switch {
	case l.uplink == nil:
		return l.ch
	case l.receiver.settled:
		l.postponed = false
		return l.receiver.ch
	case !l.postponed:
		l.postponed = true
		l.run(l.log.Info()).Msg("which relay connection receives is not clear yet, closing neither and opening no other")
	}
	return nil
}

// run adds what the receiver is judged by. l.mu must be held.
func (l *relayLink) run(ev *zerolog.Event) *zerolog.Event {
	return ev.Bool("over_uplink", l.receiver.ch == l.uplink).Int("packets", l.receiver.packets).
		Int64("for_ms", time.Since(l.receiver.since).Milliseconds())
}

// takeOver makes the uplink the first and only channel, and returns the one to close. l.mu must
// be held.
func (l *relayLink) takeOver(why string) (idle relayChannel) {
	l.run(l.log.Info().Str("why", why)).Msg("the others' media arrives over our new relay connection, closing the first")
	idle = l.ch
	l.ch, l.uplink, l.allocate = l.uplink, nil, nil
	return idle
}

// replaceDead has the uplink take over from ch, the first channel, which died, if the last
// packet of a member came over the uplink.
func (l *relayLink) replaceDead(ch relayChannel) bool {
	l.mu.Lock()
	if l.closed || l.ch != ch || l.uplink == nil || l.receiver.ch != l.uplink {
		l.mu.Unlock()
		return false
	}
	l.takeOver("the first died")
	l.mu.Unlock()
	_ = ch.Close()
	return true
}

// Allocate sends the allocate for a changed roster on the channel that receives. The first is
// closed if that is the uplink: KeepAlive would repeat the allocate there, and one for a changed
// roster on two channels at once was followed, live, by nothing being received any more.
func (l *relayLink) Allocate(packet []byte) (int, error) {
	var idle relayChannel
	l.mu.Lock()
	if !l.closed && l.uplink != nil && l.decide() == l.uplink {
		idle = l.takeOver("new allocate")
	}
	l.mu.Unlock()
	if idle != nil {
		_ = idle.Close()
	}
	return l.SendFirst(packet)
}

// afterFailure says what becomes of a packet that ch did not take, now being the channel for
// it: it goes there, or it is dropped as a move is under way, or, neither, the error counts.
func (l *relayLink) afterFailure(ch, now relayChannel) (again, dropped bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case l.closed:
		return false, false
	case now != ch:
		return true, false
	}
	return false, l.moving != nil
}

// Backlog is that of the channel our media goes to.
func (l *relayLink) Backlog() (bytes uint64, wait time.Duration) { return l.carrier().Backlog() }

// Recv reads one packet, whichever channel it comes from. Its error is final.
func (l *relayLink) Recv(buf []byte) (int, error) {
	select {
	case p := <-l.rx: // what arrived before the link was closed
		l.from = p.ch
		return copy(buf, p.data), nil
	default:
	}
	select {
	case p := <-l.rx:
		l.from = p.ch
		return copy(buf, p.data), nil
	case <-l.done:
		l.mu.Lock()
		defer l.mu.Unlock()
		return 0, l.cause
	}
}

// read passes on what ch receives until it dies or is replaced. The death of the first channel
// is the link's, unless a move replaces it or the uplink receives.
func (l *relayLink) read(ch relayChannel) {
	buf := make([]byte, 1500)
	for {
		n, err := ch.Recv(buf)
		if err != nil {
			l.died(ch, err)
			return
		}
		select {
		case l.rx <- relayPacket{bytes.Clone(buf[:n]), ch}:
		case <-l.done:
			return
		}
	}
}

func (l *relayLink) died(ch relayChannel, err error) {
	if l.loseUplink(ch) || l.replaceDead(ch) {
		return
	}
	l.mu.Lock()
	moving := l.moving
	l.mu.Unlock()
	if moving != nil {
		<-moving
	}
	l.mu.Lock()
	replaced := l.ch != ch
	l.mu.Unlock()
	if !replaced {
		l.close(err)
	}
}

// startMove announces that the link is about to be replaced; endMove ends that state, whatever
// came of it.
func (l *relayLink) startMove() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.moving == nil {
		l.moving = make(chan struct{})
	}
}

func (l *relayLink) endMove() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.moving != nil {
		close(l.moving)
		l.moving = nil
	}
}

// replace makes ch, connected to endpoint, the link's only channel and closes those it
// follows. On a closed link it closes ch instead and fails.
func (l *relayLink) replace(ch relayChannel, endpoint *relayEndpoint) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = ch.Close()
		return errRelayLinkClosed
	}
	old, uplink := l.ch, l.uplink
	l.ch, l.uplink, l.allocate, l.endpoint = ch, nil, nil, endpoint
	l.mu.Unlock()
	go l.read(ch)
	_ = old.Close()
	if uplink != nil {
		_ = uplink.Close()
	}
	return nil
}

// setUplink makes ch, connected to endpoint, carry what we send once begin has sent allocate and
// a ping on it, and closes the uplink it follows, or the first channel if that uplink receives.
// It closes ch instead and fails if begin does, if the link is closed or at another endpoint by
// now, or if the receiver is not clear. That last is asked before begin only: with an allocate,
// the relay may go on over ch at once, and it must not be closed any more.
func (l *relayLink) setUplink(ch relayChannel, endpoint *relayEndpoint, allocate []byte, begin func() error) (err error) {
	defer func() {
		if err != nil {
			_ = ch.Close()
		}
	}()
	l.mu.Lock()
	gone, receiver := l.closed || l.endpoint != endpoint, l.decide()
	l.mu.Unlock()
	switch {
	case gone:
		return errRelayLinkClosed
	case receiver == nil:
		return errReceiverUndecided
	}
	if err = begin(); err != nil {
		return err
	}
	l.mu.Lock()
	if l.closed || l.endpoint != endpoint {
		l.mu.Unlock()
		return errRelayLinkClosed
	}
	old := l.uplink
	if old != nil && old == receiver {
		old = l.takeOver("another connection")
	}
	l.uplink, l.allocate, l.postponed = ch, allocate, false
	l.receiver = relayReceiver{ch: l.ch, since: time.Now(), settled: true}
	l.mu.Unlock()
	go l.read(ch)
	if old != nil {
		_ = old.Close()
	}
	return nil
}

// dropUplink leaves only the channel that receives, also for our media. It reports whether it
// closed the other one: not if there is none, or the receiver is not clear yet.
func (l *relayLink) dropUplink() bool {
	l.mu.Lock()
	if l.uplink == nil || l.closed {
		l.mu.Unlock()
		return false
	}
	idle := l.uplink
	switch l.decide() {
	case nil:
		l.mu.Unlock()
		return false
	case l.uplink:
		idle = l.takeOver("one other is left")
	default:
		l.uplink, l.allocate = nil, nil
	}
	l.mu.Unlock()
	_ = idle.Close()
	return true
}

// loseUplink takes our media back to the first channel if ch is the uplink, which died. It
// reports whether it did: if the uplink receives, nothing comes over the first any more, and the
// loss is that of a first channel.
func (l *relayLink) loseUplink(ch relayChannel) bool {
	l.mu.Lock()
	if l.uplink == nil || l.uplink != ch || l.closed {
		l.mu.Unlock()
		return false
	}
	if l.receiver.settled && l.receiver.ch == ch {
		idle := l.takeOver("it died")
		l.mu.Unlock()
		_ = idle.Close()
		return false
	}
	l.uplink, l.allocate = nil, nil
	lost := l.uplinkLost
	l.mu.Unlock()
	_ = ch.Close()
	if lost != nil {
		lost()
	}
	return true
}

func (l *relayLink) onUplinkLost(lost func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.uplinkLost = lost
}

// close closes the link for good; the first cause, if any, is Recv's error from then on.
func (l *relayLink) close(cause error) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	if cause == nil {
		cause = errRelayLinkClosed
	}
	l.closed, l.cause = true, cause
	ch, uplink := l.ch, l.uplink
	close(l.done)
	l.mu.Unlock()
	_ = ch.Close()
	if uplink != nil {
		_ = uplink.Close()
	}
}
