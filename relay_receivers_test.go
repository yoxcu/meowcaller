package meowcaller

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// twoChannels is a link with both; get has a packet of a member come over a channel.
func twoChannels() (l *relayLink, first, uplink *dyingChannel, get func(ch *dyingChannel)) {
	first, uplink = newDyingChannel(), newDyingChannel()
	l = newRelayLink(first, &relayEndpoint{})
	_ = l.setUplink(uplink, l.Endpoint(), []byte{1}, func() error { return nil })
	return l, first, uplink, func(ch *dyingChannel) {
		ch.toUs <- []byte{0x80, 120}
		_, _ = l.Recv(make([]byte, 10))
		l.heard()
	}
}

// dyingChannel can fail as one does whose other end is gone: nobody called Close.
type dyingChannel struct {
	*fakeRelayChannel
	noSend, noRecv chan struct{}
}

func newDyingChannel() *dyingChannel {
	return &dyingChannel{newFakeRelayChannel(), make(chan struct{}), make(chan struct{})}
}

func (c *dyingChannel) Send(p []byte) (int, error) {
	select {
	case <-c.noSend:
		return 0, errors.New("dead")
	default:
		return c.fakeRelayChannel.Send(p)
	}
}

func (c *dyingChannel) Recv(buf []byte) (int, error) {
	select {
	case <-c.noRecv:
		return 0, errors.New("dead")
	case p := <-c.toUs:
		return copy(buf, p), nil
	case <-c.closed:
		return 0, errors.New("closed")
	}
}

func isDown(ch *dyingChannel) bool {
	synctest.Wait()
	select {
	case <-ch.closed:
		return true
	default:
		return false
	}
}

// Which channel is closed when only one is to be left, or another uplink comes.
func TestReceivingChannelStays(t *testing.T) {
	const undecided = "undecided"
	type run struct {
		over    string
		packets int // 20 ms apart
	}
	for name, tc := range map[string]struct {
		runs []run
		want string
	}{
		"nobody heard":                 {nil, "first"},
		"first":                        {[]run{{"first", 1}}, "first"},
		"a stray":                      {[]run{{"first", 50}, {"uplink", 1}}, undecided},
		"a stray, then silence, again": {[]run{{"first", 50}, {"uplink", 1}, {"", 150}, {"uplink", 1}}, undecided},
		"a stray, the first goes on":   {[]run{{"first", 50}, {"uplink", 1}, {"first", 110}}, "first"},
		"just gone over":               {[]run{{"first", 1}, {"uplink", 90}}, undecided},
		// [Seen live] with two others, both at the same moment. Who was heard over the first and is
		// muted now, or who leaves, changes nothing.
		"gone over":                     {[]run{{"first", 50}, {"uplink", 110}}, "uplink"},
		"never heard over the first":    {[]run{{"uplink", 110}}, "uplink"},
		"split":                         {[]run{{"first", 50}, {"uplink", 60}, {"first", 1}, {"uplink", 60}, {"first", 1}, {"uplink", 60}}, undecided},
		"gone over and back":            {[]run{{"uplink", 110}, {"first", 110}}, "first"},
		"gone over, a stray at the end": {[]run{{"uplink", 110}, {"first", 1}}, undecided},
	} {
		for _, change := range []string{"one left", "another uplink", "allocate"} {
			synctest.Test(t, func(t *testing.T) {
				l, first, uplink, get := twoChannels()
				defer l.close(nil)
				for _, r := range tc.runs {
					for range r.packets {
						switch r.over {
						case "first":
							get(first)
						case "uplink":
							get(uplink)
						}
						time.Sleep(20 * time.Millisecond)
					}
				}
				time.Sleep(3 * time.Second) // a pause decides nothing
				if l.ready() != (tc.want != undecided) {
					t.Errorf("%s: ready is wrong", name)
				}
				next := newDyingChannel()
				defer next.Close()
				var err error
				begun := false
				switch change {
				case "one left":
					l.dropUplink()
				case "another uplink":
					err = l.setUplink(next, l.Endpoint(), nil, func() error { begun = true; return nil })
				default:
					_, err = l.Allocate([]byte{7})
				}
				if refused := change == "another uplink" && tc.want == undecided; refused != errors.Is(err, errReceiverUndecided) ||
					refused != isDown(next) || begun != (change == "another uplink" && !refused) {
					t.Errorf("%s, %s: %v, allocate sent: %v", name, change, err, begun)
				}
				closesFirst := tc.want == "uplink"
				closesUplink := tc.want == "first" && change != "allocate"
				if isDown(first) != closesFirst || isDown(uplink) != closesUplink {
					t.Errorf("%s, %s: the first is closed: %v, the uplink: %v", name, change, isDown(first), isDown(uplink))
				}
			})
		}
	}
}

// Something comes over the other channel while the relay gets the allocate on a new one: the relay
// may go on over the new one by then, which is not closed any more.
func TestNewUplinkStaysOnceAllocated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, first, uplink, get := twoChannels()
		defer l.close(nil)
		get(first)
		next := newDyingChannel()
		if err := l.setUplink(next, l.Endpoint(), nil, func() error { get(uplink); return nil }); err != nil {
			t.Error(err)
		}
		if isDown(next) || isDown(first) || !isDown(uplink) {
			t.Error("not just the uplink before is closed")
		}
		if err := l.setUplink(newDyingChannel(), l.Endpoint(), nil, func() error { return errors.New("dead") }); err == nil || isDown(next) {
			t.Error("one that failed replaces the uplink")
		}
	})
}

// The uplink dies, noticed by the read or by a write: the link goes on over the first channel, but
// not if it was the uplink that received.
func TestUplinkDies(t *testing.T) {
	for _, receives := range []bool{true, false} {
		for _, by := range []string{"read", "media", "keepalive"} {
			synctest.Test(t, func(t *testing.T) {
				l, first, uplink, get := twoChannels()
				defer l.close(nil)
				lost := false
				l.onUplinkLost(func() { lost = true })
				get(first)
				for range 110 {
					if receives {
						get(uplink)
					} else {
						get(first)
					}
					time.Sleep(20 * time.Millisecond)
				}
				var err error
				switch by {
				case "read":
					close(uplink.noRecv)
					synctest.Wait()
					_, err = l.Send([]byte{5})
				case "media":
					close(uplink.noSend)
					_, err = l.Send([]byte{5})
				default:
					close(uplink.noSend)
					err = l.KeepAlive([]byte{2}, []byte{3})
				}
				if (err != nil) != receives || lost == receives || isDown(first) != receives {
					t.Errorf("receives: %v, %s: %v, an uplink is asked for: %v, the first is closed: %v", receives, by, err, lost, isDown(first))
				}
			})
		}
	}
}

// The first channel dies while the uplink receives: that goes on with our keepalive, whether the
// write or the read fails first, and what died is closed.
func TestUplinkReplacesTheDeadFirst(t *testing.T) {
	for _, writeFirst := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			l, first, uplink, get := twoChannels()
			defer l.close(nil)
			get(uplink)
			if !writeFirst {
				close(first.noRecv)
				synctest.Wait()
			}
			close(first.noSend)
			if err := l.KeepAlive([]byte{2}, []byte{3}); err != nil {
				t.Errorf("the keepalive ends: %v", err)
			}
			if !isDown(first) || isDown(uplink) {
				t.Error("not just the dead one is closed")
			}
		})
	}
}
