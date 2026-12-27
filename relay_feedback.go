package meowcaller

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/bits"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/rs/zerolog"
)

const (
	// relayFeedbackSSRC is the sender of the RTCP that comes from the relay itself.
	relayFeedbackSSRC = 1
	// relayFeedbackGap is the least time between two lines about it.
	relayFeedbackGap = time.Second
	// relayFeedbackSample is how many bytes of a packet we do not know are logged.
	relayFeedbackSample = 64
)

// relayFeedback reads the relay's own RTCP, which is keyed hop by hop and not by a member, and
// says what is in it: at once after a quiet second, else summed up once a second. The media
// loop's.
type relayFeedback struct {
	ours    uint32 // our video's SSRC
	log     zerolog.Logger
	seed    []byte // <hbh_key> as it came, whose keys are
	keys    []srtp.E2eSrtpKeys
	since   relayFeedbackCounts
	pending bool
	logged  time.Time
}

type relayFeedbackCounts struct {
	packets    int // authenticated
	unreadable int
	lostOurs   int // packets of our video that a NACK named
	lostOther  int // of any other stream
	keyframe   int // PLI and FIR for our video
	remb       uint64
	other      map[string]int // packets of other types, "type/format"
	sample     []byte         // the first of them, or the clear header of an unreadable one
}

// take takes the relay's packet at now, with the call's current <hbh_key>, and reports whether
// it asks for a key frame of our video.
func (f *relayFeedback) take(now time.Time, seed, packet []byte) (keyframe bool) {
	f.flush(now)
	f.pending = true
	plain, ok := f.unprotect(seed, packet)
	if !ok {
		if f.since.unreadable++; f.since.sample == nil {
			f.since.sample = bytes.Clone(packet[:rtp.RtcpHeaderLen])
		}
	} else {
		f.since.packets++
		for part := range rtp.RtcpPackets(plain) {
			f.since.add(part, f.ours)
		}
		if keyframe = rtp.RtcpRequestsKeyframe(plain, f.ours); keyframe {
			f.since.keyframe++
		}
	}
	f.flush(now)
	return keyframe
}

func (f *relayFeedback) unprotect(seed, packet []byte) ([]byte, bool) {
	if !bytes.Equal(seed, f.seed) {
		f.seed, f.keys = bytes.Clone(seed), nil
		if keys, err := srtp.DeriveHbhSrtcpKeys(hbhKeyBytes(seed)); err == nil {
			f.keys = keys[:]
		}
	}
	for i := range f.keys {
		if plain, _, ok := srtp.UnprotectSrtcp(&f.keys[i], relayFeedbackSSRC, packet); ok {
			return plain, true
		}
	}
	return nil, false
}

// hbhKeyBytes is the 30-byte key in an <hbh_key>'s content: raw, or base64 once or twice.
func hbhKeyBytes(content []byte) []byte {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/main/wacore/src/voip_control/relay_parse.rs (decode_hbh_key)
	for range 2 {
		decoded, err := base64.StdEncoding.DecodeString(string(content))
		if len(content) == 30 || err != nil {
			break
		}
		content = decoded
	}
	return content
}

func (c *relayFeedbackCounts) add(part []byte, ours uint32) {
	payloadType, format, media := rtp.RtcpFeedback(part)
	switch {
	case payloadType == rtp.RtcpPtRtpfb && format == rtp.RtcpFormatNACK:
		lost := 0
		for fci := part[12:]; len(fci) >= 4; fci = fci[4:] {
			lost += 1 + bits.OnesCount16(binary.BigEndian.Uint16(fci[2:]))
		}
		if media == ours {
			c.lostOurs += lost
		} else {
			c.lostOther += lost
		}
		return
	case payloadType == rtp.RtcpPtPsfb && (format == rtp.RtcpFormatPLI || format == rtp.RtcpFormatFIR) && media == ours:
		return // take counts them
	case payloadType == rtp.RtcpPtPsfb && format == rtp.RtcpFormatALFB && len(part) >= 20 && string(part[12:16]) == "REMB":
		mantissa := uint64(part[17]&3)<<16 | uint64(binary.BigEndian.Uint16(part[18:]))
		c.remb = mantissa << (part[17] >> 2)
		return
	}
	if c.other == nil {
		c.other = make(map[string]int)
	}
	c.other[fmt.Sprintf("%d/%d", payloadType, format)]++
	if c.sample == nil {
		c.sample = bytes.Clone(part[:min(len(part), relayFeedbackSample)])
	}
}

// flush logs what came since the last line, if that is relayFeedbackGap ago.
func (f *relayFeedback) flush(now time.Time) {
	if !f.pending || now.Sub(f.logged) < relayFeedbackGap {
		return
	}
	c := f.since
	f.since, f.pending, f.logged = relayFeedbackCounts{}, false, now
	f.log.Debug().Int("packets", c.packets).Int("unreadable", c.unreadable).
		Int("nack_our_video", c.lostOurs).Int("nack_other", c.lostOther).Int("keyframe_requests", c.keyframe).
		Uint64("remb_kbps", c.remb/1000).Interface("other", c.other).Str("sample", hex.EncodeToString(c.sample)).
		Msg("relay feedback")
}
