package meowcaller

import (
	"net"
	"slices"
	"strings"

	"github.com/purpshell/meowcaller/diag"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// Option configures optional aspects of the client: the diagnostic logger and how it
// names JIDs, the diagnostics recorder, the media socket and the inbound offer gate. The
// zero configuration logs nothing, binds host UDP sockets and engages every offer.
type Option func(*config)

type config struct {
	log   zerolog.Logger
	diag  *diag.Recorder
	names jidNames

	offerGate       func(IncomingOffer) bool
	mediaPacketConn func(relayAddr *net.UDPAddr) (net.PacketConn, error)
}

func resolveConfig(opts []Option) config {
	c := config{log: zerolog.Nop()}
	for _, opt := range opts {
		opt(&c)
	}
	return c
}

// WithLogger sets the zerolog logger for debug/trace diagnostics. The library never
// configures logging itself; without this option the types are silent at zero cost.
// Pass the logger from a context, e.g. WithLogger(*zerolog.Ctx(ctx)).
func WithLogger(l zerolog.Logger) Option {
	return func(c *config) { c.log = l }
}

// WithDiagnostics attaches a developer-only *diag.Recorder that dumps exact,
// per-category call diagnostics (including raw secrets and media) to JSONL files.
// This is an opt-in maintainer carve-out from the library's sanitized logging and
// must never be enabled in production. Without it the recorder is nil and every
// diag emit is a no-op at zero cost.
func WithDiagnostics(rec *diag.Recorder) Option {
	return func(c *config) { c.diag = rec }
}

// WithJIDFormatter sets how JIDs are written into log lines and into the errors the
// library returns, for an integrator whose logs must not carry phone numbers or group
// IDs. Without it every site writes what it always wrote: the JID's text, or only its
// user part where a message names a user. The rtp and srtp packages take no
// formatter and print a participant ID raw: with one set, they get no logger for a
// peer's ID (their per-SSRC Trace lines are dropped) and this package writes their
// Debug line itself. Not affected: the diag recorder, which records raw values by
// design.
func WithJIDFormatter(f func(types.JID) string) Option {
	return func(c *config) { c.names = f }
}

// jidNames writes JIDs into log lines and errors: the WithJIDFormatter function, or
// nil for each site's own text. Every JID-bearing log field and error of this package
// goes through it; TestJIDLogSiteInventory keeps the list.
type jidNames func(types.JID) string

// jid names j.
func (f jidNames) jid(j types.JID) string {
	if f == nil {
		return j.String()
	}
	return f(j)
}

// text names a JID held as text (a peer or participant ID, a call target). A text that
// does not parse reaches the formatter as a JID whose server is that text, so a
// formatter that masks unknown servers masks it too.
func (f jidNames) text(s string) string {
	if f == nil {
		return s
	}
	j, err := types.ParseJID(s)
	if err != nil {
		j = types.JID{Server: s}
	}
	return f(j)
}

// user names j where a message carries only its user part.
func (f jidNames) user(j types.JID) string {
	if f == nil {
		return j.User
	}
	return f(j)
}

// attrs lists a stanza's attributes, sorted: "name=JID" for one that is a JID, only the
// name for any other, whose value the formatter could not mask.
func (f jidNames) attrs(attrs waBinary.Attrs) string {
	list := make([]string, 0, len(attrs))
	for name, value := range attrs {
		if j, ok := value.(types.JID); ok {
			name += "=" + f.jid(j)
		}
		list = append(list, name)
	}
	slices.Sort(list)
	return strings.Join(list, " ")
}

// WithMediaPacketConn makes every relay media connection run over the datagram
// socket fn returns instead of a host UDP socket, so media can leave through the
// same exit as signalling (a SOCKS5 UDP association, for example). fn is called
// once per relay connection with the relay's address; the call closes the socket
// when its media stops.
func WithMediaPacketConn(fn func(relayAddr *net.UDPAddr) (net.PacketConn, error)) Option {
	return func(c *config) { c.mediaPacketConn = fn }
}

// IncomingOffer is what an offer gate is told about an inbound call before the
// library engages with it.
type IncomingOffer struct {
	CallID string
	// From is the stanza's sender; Creator is the call-creator, the same user on
	// a 1:1 call.
	From    types.JID
	Creator types.JID
	// Group reports a group call or call-link invite.
	Group bool
	// Video reports that the offer advertises video.
	Video bool
}

// WithOfferGate makes the library ask before it engages with an inbound offer.
// When fn returns false nothing is decrypted, no <preaccept> is sent, no media
// starts and OnIncomingCall does not fire: the device stays as passive as a
// plain whatsmeow client. Without a gate every offer is engaged. fn runs on
// whatsmeow's event dispatch, so keep it short.
func WithOfferGate(fn func(IncomingOffer) bool) Option {
	return func(c *config) { c.offerGate = fn }
}
