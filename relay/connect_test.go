package relay

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
)

// localRelay is a relay's transport on loopback: DTLS, and with sctpToo also SCTP and the
// pre-negotiated DataChannel, which it returns on the channel.
func localRelay(t *testing.T, sctpToo bool) (*net.UDPAddr, <-chan *datachannel.DataChannel) {
	t.Helper()
	cert, err := selfsign.GenerateSelfSigned()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := dtls.ListenWithOptions("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, dtls.WithCertificates(cert))
	if err != nil {
		t.Fatal(err)
	}
	opened := make(chan *datachannel.DataChannel, 1)
	ended := make(chan struct{})
	var server net.Conn
	t.Cleanup(func() {
		_ = listener.Close()
		<-ended
		if server != nil {
			_ = server.Close()
		}
	})
	go func() {
		defer close(ended)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		server = conn
		if !sctpToo {
			_ = conn.(*dtls.Conn).Handshake()
			return
		}
		assoc, err := sctp.ServerWithOptions(sctp.WithNetConn(conn))
		if err != nil {
			return
		}
		dc, err := datachannel.Dial(assoc, 0, &datachannel.Config{
			Negotiated: true, LoggerFactory: logging.NewDefaultLoggerFactory(),
		})
		if err != nil {
			return
		}
		opened <- dc
	}()
	return listener.Addr().(*net.UDPAddr), opened
}

// waitNoStack waits until no goroutine but the caller's runs in one of the packages.
func waitNoStack(t *testing.T, packages ...string) {
	t.Helper()
	var stacks string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		buf := make([]byte, 1<<20)
		stacks = string(buf[:runtime.Stack(buf, true)])
		left := false
		for _, p := range packages {
			left = left || strings.Contains(stacks, p)
		}
		if !left {
			return
		}
	}
	t.Fatalf("goroutines left:\n%s", stacks)
}

// An attempt that its context ends leaves nothing behind, whichever handshake it is in:
// a relay that answers nothing, and one that never gets past DTLS.
func TestConnectRelayMediaEndsWithItsContext(t *testing.T) {
	silent, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	for _, tc := range []struct {
		name string
		addr func(t *testing.T) *net.UDPAddr
		left []string // the packages with no goroutine left
	}{
		{"no answer", func(*testing.T) *net.UDPAddr { return silent.LocalAddr().(*net.UDPAddr) }, []string{"pion/dtls", "pion/sctp"}},
		{"dtls only", func(t *testing.T) *net.UDPAddr { addr, _ := localRelay(t, false); return addr }, []string{"pion/sctp"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := tc.addr(t)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := ConnectRelayMedia(ctx, addr)
				done <- err
			}()
			select {
			case err := <-done:
				var transport *CallTransportError
				if !errors.As(err, &transport) || transport.Op != "connect" || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("err = %v, want a connect error that names the deadline", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the attempt outlived its context")
			}
			waitNoStack(t, tc.left...)
		})
	}
}

// Close ends a reader that waits, and returns also when the relay no longer answers: a
// call that moves to another relay closes the old one from its keepalive loop. The
// connecting context may be long over by then.
func TestRelayMediaChannelCloseEndsAWaitingReader(t *testing.T) {
	addr, opened := localRelay(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	ch, err := ConnectRelayMedia(ctx, addr)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	server := <-opened
	if _, err = ch.Send([]byte("up")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	if n, err := server.Read(buf); err != nil || string(buf[:n]) != "up" {
		t.Fatalf("relay read %q, %v", buf[:n], err)
	}
	read := make(chan error, 1)
	go func() {
		_, err := ch.Recv(make([]byte, 16))
		read <- err
	}()
	time.Sleep(50 * time.Millisecond)
	closed := make(chan struct{})
	go func() { _ = ch.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close hangs")
	}
	select {
	case err := <-read:
		if err == nil {
			t.Fatal("the reader got a packet from a closed channel")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the reader still waits after Close")
	}
	if _, err := ch.Send([]byte("x")); err == nil {
		t.Fatal("a closed channel still sends")
	}
}
