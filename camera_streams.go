package meowcaller

import (
	"slices"
	"time"

	"github.com/purpshell/meowcaller/rtp"
)

// cameraPause is from when a camera stream that sends nothing has stopped.
const cameraPause = 500 * time.Millisecond

// cameraStreams makes one picture of the streams a member's camera comes on. WhatsApp Web
// moves its camera to another SSRC during a call and back. The one that began last is shown,
// from its first key frame on, so that a decoder never sees two streams mixed. If two run side
// by side, the older one is shown again only once the newer has stopped.
type cameraStreams struct {
	streams []*cameraStream
	shown   *cameraStream
	shift   uint32 // added to the shown stream's timestamps, whose origins differ
	lastTS  uint32 // of the last picture, shifted
	lastAt  time.Time
}

type cameraStream struct {
	ssrc        uint32
	assembler   rtp.H264ReorderingAssembler
	began, last time.Time
}

// push takes an authenticated packet received at now. use is false if its stream is not to be
// shown; else it returns the pictures to show, and whether none comes until the stream's next
// key frame.
func (c *cameraStreams) push(now time.Time, header rtp.RtpHeader, orientation int, payload []byte) (units []rtp.VideoAccessUnit, keyframeNeeded, use bool) {
	at := slices.IndexFunc(c.streams, func(s *cameraStream) bool { return s.ssrc == header.Ssrc })
	if at < 0 {
		at = len(c.streams)
		c.streams = append(c.streams, &cameraStream{ssrc: header.Ssrc})
	}
	s := c.streams[at]
	if c.shown == nil {
		c.shown = s
	}
	if now.Sub(s.last) >= cameraPause {
		s.began = now
		if s != c.shown {
			s.assembler = rtp.H264ReorderingAssembler{}
		}
	}
	s.last = now
	units, keyframeNeeded = s.assembler.Push(now, header.SequenceNumber, header.Timestamp, header.Marker, orientation, payload)
	if s != c.shown {
		if !s.began.After(c.shown.began) && now.Sub(c.shown.last) < cameraPause {
			return nil, false, false
		}
		key := slices.IndexFunc(units, func(u rtp.VideoAccessUnit) bool { return rtp.AUHasIDR(u.Data) })
		if key < 0 {
			return nil, true, true
		}
		units = units[key:]
		c.shown, c.shift = s, 0
		if !c.lastAt.IsZero() {
			next := c.lastTS + uint32(max(now.Sub(c.lastAt), time.Millisecond).Milliseconds()*90)
			c.shift = next - units[0].RTPTimestamp
		}
	}
	for i := range units {
		units[i].RTPTimestamp += c.shift
		c.lastTS, c.lastAt = units[i].RTPTimestamp, now
	}
	return units, keyframeNeeded, true
}
