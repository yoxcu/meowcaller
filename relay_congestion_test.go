package meowcaller

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/internal/relaytest"
	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
)

// slowConn is a socket whose datagrams arrive rtt later, and one after the other at
// bytesPerSecond (0: no limit), in a buffer without end.
type slowConn struct {
	net.PacketConn
	rtt            time.Duration
	bytesPerSecond int

	mu   sync.Mutex
	free time.Time // when the link has sent all it has
}

func (c *slowConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	packet := append([]byte(nil), p...)
	c.mu.Lock()
	if now := time.Now(); c.free.Before(now) {
		c.free = now
	}
	if c.bytesPerSecond > 0 {
		c.free = c.free.Add(time.Duration(len(p)) * time.Second / time.Duration(c.bytesPerSecond))
	}
	at := c.free.Add(c.rtt)
	c.mu.Unlock()
	time.AfterFunc(time.Until(at), func() { _, _ = c.PacketConn.WriteTo(packet, addr) })
	return len(p), nil
}

// The real video sender on a real SCTP channel, 25 pictures a second of 2000 bytes, a key
// frame of 25 kB at the start and 80 ms after each request. A link that only takes its time
// costs no picture; one that is slower than the video does, and then the source is asked
// for key frames no faster than videoPLIInterval.
func TestVideoOverSCTP(t *testing.T) {
	for _, tc := range []struct {
		name           string
		rtt            time.Duration
		bytesPerSecond int
	}{
		{"40 ms", 40 * time.Millisecond, 0},
		{"80 ms", 80 * time.Millisecond, 0},
		{"150 ms", 150 * time.Millisecond, 0},
		{"200 kbit/s", 40 * time.Millisecond, 25000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr, opened := relaytest.Listen(t, true)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ch, err := relay.ConnectRelayMedia(ctx, addr, relay.WithPacketConn(func(*net.UDPAddr) (net.PacketConn, error) {
				conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
				return &slowConn{PacketConn: conn, rtt: tc.rtt, bytesPerSecond: tc.bytesPerSecond}, err
			}))
			if err != nil {
				t.Fatal(err)
			}
			defer ch.Close()
			server := <-opened
			go func() {
				buf := make([]byte, 1<<16)
				for {
					if _, err := server.Read(buf); err != nil && err != io.ErrShortBuffer {
						return
					}
				}
			}()
			pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
			if err != nil {
				t.Fatal(err)
			}
			var key atomic.Bool
			var asked atomic.Int32
			sender := &videoSender{
				pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 3600), ch: ch, active: true, keyframeRequired: true,
				requestIDR: func() {
					asked.Add(1)
					time.AfterFunc(80*time.Millisecond, func() { key.Store(true) })
				},
			}
			key.Store(true)
			const pictures = 100
			var maxWait time.Duration
			ticker := time.NewTicker(40 * time.Millisecond)
			defer ticker.Stop()
			for range pictures {
				au := make([]byte, 2000)
				nal := byte(0x41)
				if key.Swap(false) {
					au, nal = make([]byte, 25000), 0x65
				}
				for i := range au {
					au[i] = 0xaa
				}
				copy(au, []byte{0, 0, 0, 1, nal})
				sender.send(au, 40*time.Millisecond)
				_, wait := ch.Backlog()
				maxWait = max(maxWait, wait)
				<-ticker.C
			}
			sender.mu.Lock()
			sent := sender.frame
			sender.mu.Unlock()
			t.Logf("%d of %d pictures sent, %d key frames asked for, a backlog of up to %v", sent, pictures, asked.Load(), maxWait)
			if tc.bytesPerSecond == 0 {
				if sent != pictures || asked.Load() != 0 {
					t.Error("pictures were dropped on a link that is not congested")
				}
				return
			}
			if sent == pictures || asked.Load() == 0 {
				t.Error("nothing was dropped on a link slower than the video")
			}
			if limit := int32(pictures*40*time.Millisecond/videoPLIInterval) + 1; asked.Load() > limit {
				t.Errorf("asked for more than %d key frames", limit)
			}
			if maxWait > 3*time.Second {
				t.Errorf("the backlog grew to %v", maxWait)
			}
		})
	}
}
