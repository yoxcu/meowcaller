package meowcaller

import (
	"slices"
	"strings"

	"github.com/purpshell/meowcaller/diag"
	"github.com/rs/zerolog"
	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// Option configures optional, non-behavioral aspects of the call/media types — the
// diagnostic logger and how it names JIDs. The zero configuration logs nothing.
type Option func(*config)

type config struct {
	log   zerolog.Logger
	diag  *diag.Recorder
	names jidNames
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
