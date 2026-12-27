// Package relaytest is a media relay's transport for tests.
package relaytest

import (
	"net"
	"testing"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
)

// Listen starts a relay's transport on loopback: DTLS, and with sctpToo also SCTP and the
// pre-negotiated DataChannel, which it returns on the channel.
func Listen(t testing.TB, sctpToo bool) (*net.UDPAddr, <-chan *datachannel.DataChannel) {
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
