package relay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
	"github.com/rs/zerolog"
)

// Relay media transport: a pre-negotiated WebRTC DataChannel over
// SCTP-over-DTLS-over-UDP to a single WhatsApp relay endpoint. Only
// ClassifyRelayPacket is unit-testable; the connection path talks to a live relay.

// RelayPacketKind classifies a packet seen on the relay channel by its first byte.
type RelayPacketKind int

const (
	RelayPacketStun RelayPacketKind = iota
	RelayPacketRtcp
	RelayPacketRtp
	RelayPacketOther
)

const (
	// DataChannelLabel is the pre-negotiated (id=0) DataChannel label WA Web uses.
	DataChannelLabel = "pre-negotiated"
	// SctpPort is the SCTP-over-DTLS WebRTC port (a WebRTC convention; pion's
	// sctp.Client negotiates over the DTLS conn and does not take it as config).
	SctpPort = 5000
)

// ClassifyRelayPacket demuxes STUN from RTP/RTCP using the RTP version and payload
// type ranges. WhatsApp video RTCP sets a profile bit, so its first byte can be 0x91.
func ClassifyRelayPacket(data []byte, log ...zerolog.Logger) RelayPacketKind {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L57-L70
	lg := pickLog(log)
	if len(data) < 2 {
		lg.Trace().Int("packet_bytes", len(data)).Msg("relay packet too short to classify")
		return RelayPacketOther
	}
	first := data[0]
	if first&0xc0 != 0 {
		if data[1] >= 192 && data[1] <= 223 {
			lg.Trace().Int("packet_bytes", len(data)).Str("kind", "rtcp").Msg("classified relay packet")
			return RelayPacketRtcp
		}
		if first>>6 == 2 {
			lg.Trace().Int("packet_bytes", len(data)).Str("kind", "rtp").Msg("classified relay packet")
			return RelayPacketRtp
		}
		lg.Trace().Int("packet_bytes", len(data)).Str("kind", "other").Msg("classified relay packet")
		return RelayPacketOther
	}
	lg.Trace().Int("packet_bytes", len(data)).Str("kind", "stun").Msg("classified relay packet")
	return RelayPacketStun
}

// CallTransportError categorizes a relay-transport failure so a consumer can branch:
// Connect is fatal (the call can't reach the relay); Send/Recv are recoverable on an
// established channel.
type CallTransportError struct {
	Op  string // "connect", "send", or "recv"
	Err error
}

func (e *CallTransportError) Error() string { return "relay " + e.Op + ": " + e.Err.Error() }
func (e *CallTransportError) Unwrap() error { return e.Err }

// RelayMediaChannel is an open relay media channel; STUN/RTP/RTCP travel as binary
// DataChannel messages. It owns the whole stack so Close tears it down cleanly
// (the reference relies on Rust Drop; Go needs explicit cleanup).
type RelayMediaChannel struct {
	udp      net.PacketConn
	dtlsConn net.Conn
	assoc    *sctp.Association
	dc       *datachannel.DataChannel
	log      zerolog.Logger

	sendMu  sync.Mutex // orders the writes as backlog has them
	backlog sendBacklog
}

// Close tears down the media stack in reverse order of construction.
func (c *RelayMediaChannel) Close() error {
	c.log.Debug().Msg("tearing down relay media channel")
	var firstErr error
	for _, closer := range []func() error{c.dc.Close, c.assoc.Close, c.dtlsConn.Close, c.udp.Close} {
		if err := closer(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		c.log.Debug().Err(firstErr).Msg("relay media channel teardown error")
	}
	return firstErr
}

// Send writes one media/STUN packet as a binary DataChannel message.
func (c *RelayMediaChannel) Send(data []byte) (int, error) {
	// NOT VALIDATED: no vector exists for the live transport; exercised only against a real relay.
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L118-L124
	c.sendMu.Lock()
	n, err := c.dc.Write(data)
	if err == nil {
		c.backlog.wrote(time.Now(), n, c.dc.BufferedAmount())
	}
	c.sendMu.Unlock()
	if err != nil {
		c.log.Debug().Err(err).Int("packet_bytes", len(data)).Msg("relay send failed")
		return n, &CallTransportError{Op: "send", Err: err}
	}
	c.log.Trace().Int("packet_bytes", n).Msg("sent relay packet")
	return n, nil
}

// Backlog reports the bytes the relay has not acknowledged and how long the oldest of
// them has waited. SCTP counts what is in flight as well as what it has not put on the
// wire yet, so the bytes alone are no sign of congestion: a large picture stands there for
// round trips on an idle link. The wait shows a send rate above the link's, wherever the
// bytes queue: the media channel neither retransmits nor pushes back.
func (c *RelayMediaChannel) Backlog() (bytes uint64, wait time.Duration) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip_control/transport.rs#L131-L133
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	bytes = c.dc.BufferedAmount()
	return bytes, c.backlog.wait(time.Now(), bytes)
}

// sendBacklog remembers when the bytes a channel still buffers were written. The bytes
// written less those buffered are the ones done with, oldest first.
type sendBacklog struct {
	written uint64
	waiting []sentPacket
}

type sentPacket struct {
	end uint64 // sendBacklog.written after it
	at  time.Time
}

// wrote records a packet of n bytes; buffered is the channel's amount after it.
func (b *sendBacklog) wrote(now time.Time, n int, buffered uint64) {
	b.written += uint64(n)
	b.waiting = append(b.waiting, sentPacket{end: b.written, at: now})
	b.release(buffered)
}

func (b *sendBacklog) release(buffered uint64) {
	i := 0
	for i < len(b.waiting) && b.waiting[i].end+buffered <= b.written {
		i++
	}
	b.waiting = b.waiting[i:]
}

// wait is how long the oldest byte still buffered has waited, 0 without one.
func (b *sendBacklog) wait(now time.Time, buffered uint64) time.Duration {
	b.release(buffered)
	if len(b.waiting) == 0 {
		return 0
	}
	return now.Sub(b.waiting[0].at)
}

// Recv reads one DataChannel message into buf, returning its length.
func (c *RelayMediaChannel) Recv(buf []byte) (int, error) {
	// NOT VALIDATED: no vector exists for the live transport; exercised only against a real relay.
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L126-L132
	n, err := c.dc.Read(buf)
	if err != nil {
		c.log.Debug().Err(err).Msg("relay recv failed")
		return n, &CallTransportError{Op: "recv", Err: err}
	}
	c.log.Trace().Int("packet_bytes", n).Msg("received relay packet")
	return n, nil
}

// ConnectRelayMedia connects the full media stack (UDP→DTLS→SCTP→DataChannel) to one
// relay endpoint. Self-signed cert; server-cert verification skipped (media auth is
// HBH SRTP, not DTLS). ctx bounds the connecting only, in every phase: once it ends,
// nothing of an unfinished attempt is left. No vector — validated only against a live relay.
func ConnectRelayMedia(ctx context.Context, relayAddr *net.UDPAddr, opts ...Option) (*RelayMediaChannel, error) {
	// NOT VALIDATED: no vector exists for the live transport; exercised only against a real relay.
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L136-L195
	cfg := resolveConfig(opts)
	lg := cfg.log
	lg.Debug().Str("relay_addr", relayAddr.String()).Msg("connecting relay media stack")
	// Roll back already-allocated resources if a later step fails.
	var cleanup []func() error
	fail := func(err error) (*RelayMediaChannel, error) {
		for i := len(cleanup) - 1; i >= 0; i-- {
			_ = cleanup[i]()
		}
		if ctx.Err() != nil && err != ctx.Err() {
			err = fmt.Errorf("%w (%w)", ctx.Err(), err)
		}
		lg.Debug().Err(err).Msg("relay media connect failed")
		return nil, &CallTransportError{Op: "connect", Err: err}
	}

	// 1. UDP socket.
	udp, err := openMediaSocket(cfg, relayAddr)
	if err != nil {
		lg.Debug().Err(err).Msg("relay media connect failed")
		return nil, &CallTransportError{Op: "connect", Err: fmt.Errorf("bind udp: %w", err)}
	}
	cleanup = append(cleanup, udp.Close)
	// The handshakes below run without a context; both fail once their socket is closed.
	connected := context.AfterFunc(ctx, func() { _ = udp.Close() })
	defer connected()
	lg.Debug().Str("local_addr", udp.LocalAddr().String()).Msg("relay udp socket bound")

	// 2. DTLS client (self-signed cert; skip server-cert verification).
	cert, err := selfsign.GenerateSelfSignedWithDNS("wa-voip")
	if err != nil {
		return fail(fmt.Errorf("dtls self-signed cert: %w", err))
	}
	dtlsConn, err := dtls.ClientWithOptions(udp, relayAddr,
		dtls.WithCertificates(cert),
		dtls.WithInsecureSkipVerify(true),
	)
	if err != nil {
		return fail(fmt.Errorf("dtls handshake: %w", err))
	}
	cleanup = append(cleanup, dtlsConn.Close)
	lg.Debug().Msg("relay dtls handshake complete")

	// 3. SCTP association over the DTLS conn.
	assoc, err := sctp.ClientWithOptions(sctp.WithNetConn(dtlsConn), sctp.WithName("wa-voip"))
	if err != nil {
		return fail(fmt.Errorf("sctp client: %w", err))
	}
	cleanup = append(cleanup, assoc.Close)
	lg.Debug().Msg("relay sctp association established")

	// 4. Pre-negotiated DataChannel id=0. LoggerFactory is required: datachannel
	// does not default it and dereferences it on construction.
	// datachannel.Dial applies the channel type only after a DCEP ACK, which a
	// pre-negotiated channel never gets, so the stream reliability is set here.
	stream, err := assoc.OpenStream(0, sctp.PayloadTypeWebRTCBinary)
	if err != nil {
		return fail(fmt.Errorf("datachannel open stream: %w", err))
	}
	applyMediaReliability(stream)
	dc, err := datachannel.Client(stream, mediaDataChannelConfig())
	if err != nil {
		return fail(fmt.Errorf("datachannel dial: %w", err))
	}
	cleanup = append(cleanup, dc.Close)
	if !connected() {
		return fail(ctx.Err())
	}
	lg.Debug().Str("label", DataChannelLabel).Msg("relay datachannel open")

	return &RelayMediaChannel{udp: udp, dtlsConn: dtlsConn, assoc: assoc, dc: dc, log: lg}, nil
}

// openMediaSocket returns the datagram socket for one relay connection: the
// caller's, when WithPacketConn is set, or a host UDP socket.
func openMediaSocket(cfg config, relayAddr *net.UDPAddr) (net.PacketConn, error) {
	if cfg.packetConn == nil {
		return net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	}
	conn, err := cfg.packetConn(relayAddr)
	if err != nil {
		return nil, err
	}
	if conn == nil {
		return nil, errors.New("media packet conn factory returned no socket")
	}
	return conn, nil
}

// mediaDataChannelConfig is the relay media DataChannel: pre-negotiated id 0,
// unordered, with no retransmissions. Media is real-time, so a lost or late
// packet is dropped rather than retransmitted or held for ordering.
func mediaDataChannelConfig() *datachannel.Config {
	// Source of truth: WAWebVoipRelayConnectionUtils (WA Web 1057172481) BASE_DATA_CHANNEL_OPTIONS = {negotiated: true, id: 0, ordered: false, maxRetransmits: 0}
	return &datachannel.Config{
		ChannelType:          datachannel.ChannelTypePartialReliableRexmitUnordered,
		ReliabilityParameter: 0,
		Negotiated:           true,
		Label:                DataChannelLabel,
		LoggerFactory:        logging.NewDefaultLoggerFactory(),
	}
}

// reliabilitySetter is the part of *sctp.Stream that sets its delivery mode.
type reliabilitySetter interface {
	SetReliabilityParams(unordered bool, relType byte, relVal uint32)
}

// applyMediaReliability makes a media stream unordered with zero
// retransmissions, matching mediaDataChannelConfig.
func applyMediaReliability(s reliabilitySetter) {
	// Source of truth: WAWebVoipRelayConnectionUtils (WA Web 1057172481) BASE_DATA_CHANNEL_OPTIONS = {negotiated: true, id: 0, ordered: false, maxRetransmits: 0}
	s.SetReliabilityParams(true, sctp.ReliabilityTypeRexmit, 0)
}
