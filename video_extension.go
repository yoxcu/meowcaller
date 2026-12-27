package meowcaller

import (
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
)

// extensionLayouts is how many layouts of one camera's header extension are logged.
const extensionLayouts = 16

// extensionLog writes down what one camera's packets say in their RTP header extension, in
// group calls: whether the orientation is there in a form FrameOrientation does not read is
// not known. It logs the first packet of each layout, and the first of the next key frame
// after each <video> stanza of the device, so that two positions, or its two cameras, can be
// compared.
type extensionLog struct {
	layouts map[string]bool
	stanzas uint32 // of the device, up to the last line for one
}

// packet takes the authenticated video packet pkt, whose content is media, while remotes
// devices other than ours are connected.
func (l *extensionLog) packet(log zerolog.Logger, media unprotectedParticipantMedia, pkt []byte, remotes int) {
	profile, data, ok := rtp.RtpExtensionProfileAndData(pkt)
	name := "none"
	if ok {
		name = fmt.Sprintf("%04x", profile)
	}
	var layout strings.Builder
	fmt.Fprintf(&layout, "%d %s", remotes, name)
	for id, value := range rtp.ExtensionElements(data) {
		fmt.Fprintf(&layout, " %d:%d", id, len(value))
	}
	key := startsKeyFrame(media.Payload)
	why, stanzas := "", media.receiver.videoStanzas.Load()
	switch {
	case key && stanzas != l.stanzas:
		why, l.stanzas = "stanza", stanzas
	case !l.layouts[layout.String()] && len(l.layouts) < extensionLayouts:
		why = "layout"
	default:
		return
	}
	if l.layouts == nil {
		l.layouts = make(map[string]bool)
	}
	l.layouts[layout.String()] = true
	log.Info().Uint32("pid", media.PID).Int("remotes", remotes).Str("why", why).
		Uint16("seq", media.Header.SequenceNumber).Bool("key", key).Str("profile", name).
		Str("data", hex.EncodeToString(data)).Msg("video RTP extension")
}

// startsKeyFrame reports whether an H.264 RTP payload is the start of a key frame: an SPS or
// an IDR slice, alone, first in an aggregate or as a first fragment.
func startsKeyFrame(payload []byte) bool {
	const stapA, fuA, fuStart = 24, 28, 0x80
	at := 0
	if len(payload) > 0 {
		switch payload[0] & 0x1f {
		case stapA:
			at = 3
		case fuA:
			if at = 1; len(payload) < 2 || payload[1]&fuStart == 0 {
				return false
			}
		}
	}
	return at < len(payload) && (payload[at]&0x1f == 5 || payload[at]&0x1f == 7)
}
