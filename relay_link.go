package meowcaller

import (
	"errors"
	"sync"
	"time"
)

var errRelayLinkClosed = errors.New("meowcaller: relay link is closed")

// relayChannel is one open relay media channel: relay.RelayMediaChannel, or a test's.
// Close ends a Recv that waits.
type relayChannel interface {
	Send(packet []byte) (int, error)
	Recv(buf []byte) (int, error)
	Backlog() (bytes uint64, wait time.Duration)
	Close() error
}

// relayLink is a media loop's relay channel. A group call that moves to another relay
// replaces the channel underneath, while the senders and the receive loop keep going:
// what they hold per call (SSRCs, sequence numbers, SRTP keys and counters) is not the
// channel's. While a move is under way the old channel may die of itself; then the
// reader waits for the move's outcome and packets are dropped, as the network drops them.
type relayLink struct {
	mu       sync.Mutex
	ch       relayChannel
	endpoint *relayEndpoint
	moving   chan struct{} // closed once the move under way is over; nil: none
	closed   bool
	cause    error // why the link was closed, if not by its owner
}

func newRelayLink(ch relayChannel, endpoint *relayEndpoint) *relayLink {
	return &relayLink{ch: ch, endpoint: endpoint}
}

func (l *relayLink) current() relayChannel {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ch
}

// Endpoint is the relay endpoint the current channel is connected to.
func (l *relayLink) Endpoint() *relayEndpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.endpoint
}

// Send writes one packet to the current channel. One that failed on a channel replaced
// meanwhile goes to the new one.
func (l *relayLink) Send(packet []byte) (int, error) {
	for {
		ch := l.current()
		n, err := ch.Send(packet)
		if err == nil {
			return n, nil
		}
		l.mu.Lock()
		replaced, moving, closed := l.ch != ch, l.moving != nil, l.closed
		l.mu.Unlock()
		switch {
		case closed:
			return n, err
		case replaced:
			continue
		case moving:
			return len(packet), nil
		}
		return n, err
	}
}

// Backlog is that of the current channel.
func (l *relayLink) Backlog() (bytes uint64, wait time.Duration) { return l.current().Backlog() }

// Recv reads one packet from the current channel, and goes on with the new one when the
// channel it waits on is replaced. Its error is final.
func (l *relayLink) Recv(buf []byte) (int, error) {
	for {
		ch := l.current()
		n, err := ch.Recv(buf)
		if err == nil {
			return n, nil
		}
		l.mu.Lock()
		moving := l.moving
		l.mu.Unlock()
		if moving != nil {
			<-moving
		}
		l.mu.Lock()
		replaced, closed, cause := l.ch != ch, l.closed, l.cause
		l.mu.Unlock()
		switch {
		case cause != nil:
			return n, cause
		case closed || !replaced:
			return n, err
		}
	}
}

// startMove announces that the channel is about to be replaced; endMove ends that state,
// whatever came of it.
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

// replace makes ch, connected to endpoint, the current channel and closes the one it
// follows. On a closed link it closes ch instead and fails.
func (l *relayLink) replace(ch relayChannel, endpoint *relayEndpoint) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = ch.Close()
		return errRelayLinkClosed
	}
	old := l.ch
	l.ch, l.endpoint = ch, endpoint
	l.mu.Unlock()
	_ = old.Close()
	return nil
}

// close closes the link for good; the first cause, if any, is Recv's error from then on.
func (l *relayLink) close(cause error) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed, l.cause = true, cause
	ch := l.ch
	l.mu.Unlock()
	_ = ch.Close()
}
