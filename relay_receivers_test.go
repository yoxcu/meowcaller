package meowcaller

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// twoChannels is a link with both; get has a packet of a member come over a channel.
func twoChannels() (l *relayLink, first, uplink *dyingChannel, get func(ch *dyingChannel, pid uint32)) {
	first, uplink = newDyingChannel(), newDyingChannel()
	l = newRelayLink(first, &relayEndpoint{})
	_ = l.setUplink(uplink, l.Endpoint(), []byte{1})
	return l, first, uplink, func(ch *dyingChannel, pid uint32) {
		ch.toUs <- []byte{0x80, 120}
		_, _ = l.Recv(make([]byte, 10))
		l.heard(pid)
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
	const f, u = false, true // over the first, the uplink
	type run struct {
		pid     uint32
		uplink  bool
		packets int // 20 ms apart
	}
	for name, tc := range map[string]struct {
		runs []run
		want relayReceiver
	}{
		"nobody heard":                  {nil, receiverFirst},
		"first":                         {[]run{{2, f, 50}, {3, f, 50}}, receiverFirst},
		"a stray":                       {[]run{{2, f, 50}, {2, u, 1}}, receiverUndecided},
		"strays, then the first again":  {[]run{{2, f, 50}, {2, u, 4}, {2, f, 1}}, receiverFirst},
		"just gone over":                {[]run{{2, f, 1}, {2, u, 20}}, receiverUndecided},
		"gone over":                     {[]run{{2, f, 50}, {2, u, 40}}, receiverUplink},
		"both gone over":                {[]run{{2, f, 50}, {3, f, 50}, {2, u, 40}, {3, u, 40}}, receiverUplink},
		"split":                         {[]run{{2, f, 50}, {3, f, 50}, {3, u, 40}}, receiverUndecided},
		"a newcomer, over the uplink":   {[]run{{2, f, 50}, {3, u, 1}}, receiverUndecided},
		"gone over and back":            {[]run{{2, u, 40}, {2, f, 40}}, receiverFirst},
		"gone over, a stray at the end": {[]run{{2, u, 40}, {2, f, 1}}, receiverUndecided},
	} {
		for _, change := range []string{"one left", "another uplink", "allocate"} {
			synctest.Test(t, func(t *testing.T) {
				l, first, uplink, get := twoChannels()
				defer l.close(nil)
				for _, r := range tc.runs {
					for range r.packets {
						if r.uplink {
							get(uplink, r.pid)
						} else {
							get(first, r.pid)
						}
						time.Sleep(20 * time.Millisecond)
					}
				}
				time.Sleep(3 * time.Second) // a pause decides nothing
				if l.ready() != (tc.want != receiverUndecided) {
					t.Errorf("%s: ready is wrong", name)
				}
				next := newDyingChannel()
				defer next.Close()
				var err error
				switch change {
				case "one left":
					l.dropUplink()
				case "another uplink":
					err = l.setUplink(next, l.Endpoint(), nil)
				default:
					_, err = l.Allocate([]byte{7})
				}
				if undecided := change == "another uplink" && tc.want == receiverUndecided; undecided != errors.Is(err, errReceiverUndecided) || undecided != isDown(next) {
					t.Errorf("%s, %s: %v", name, change, err)
				}
				closesFirst := tc.want == receiverUplink
				closesUplink := tc.want == receiverFirst && change != "allocate"
				if isDown(first) != closesFirst || isDown(uplink) != closesUplink {
					t.Errorf("%s, %s: the first is closed: %v, the uplink: %v", name, change, isDown(first), isDown(uplink))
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
			get(uplink, 2)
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

// Who left does not count, nor what came over a channel that is gone.
func TestReceiversForget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, first, uplink, get := twoChannels()
		defer l.close(nil)
		get(first, 2)
		get(uplink, 3)
		if l.ready() {
			t.Error("decided while they are split")
		}
		l.retain([]uint32{2})
		if !l.ready() {
			t.Error("who left still counts")
		}
		get(uplink, 3)
		_ = uplink.Close()
		synctest.Wait()
		if n := len(l.receivers); n != 1 {
			t.Errorf("%d members are known, want the one on the first", n)
		}
	})
}
