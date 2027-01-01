package rtp

import "time"

const (
	// VideoGapHold is how long packets behind a sequence gap wait for the
	// missing packet before the gap is taken as loss.
	VideoGapHold = 100 * time.Millisecond

	videoGapHoldMax  = 128
	videoRestartJump = 1000
	videoLateWindow  = 256
	// videoLateTime is how old, by its RTP timestamp, a packet further behind than that can be
	// and is still late, and not the first of a stream that began anew. After an overload a relay
	// sent packets again up to 475 behind and 72 s old.
	videoLateTime = 120 * 90000
)

type videoPacket struct {
	sequence    uint16
	timestamp   uint32
	marker      bool
	orientation int
	payload     []byte
	since       time.Time // when it was held
}

// H264ReorderingAssembler puts video RTP back in sequence order before an
// H264AccessUnitAssembler. Packets behind a gap are held for up to VideoGapHold
// (or until videoGapHoldMax are held) so a reordered packet can fill the gap;
// then the gap is skipped and the assembler sees it as loss. Late and duplicate
// packets are dropped.
type H264ReorderingAssembler struct {
	assembler   H264AccessUnitAssembler
	expected    uint16
	hasExpected bool
	held        []videoPacket
	picture     VideoAccessUnit // the timestamp and orientation of the picture being released
}

// Push consumes one RTP packet received at now; orientation is its display orientation,
// negative if it names none. It returns the access units completed by the packets it
// released, and whether a loss withholds every access unit
// from here on until an IDR.
func (r *H264ReorderingAssembler) Push(now time.Time, sequence uint16, timestamp uint32, marker bool, orientation int, payload []byte) (units []VideoAccessUnit, keyframeNeeded bool) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L171-L229
	packet := videoPacket{
		sequence: sequence, timestamp: timestamp, marker: marker,
		orientation: orientation, payload: payload, since: now,
	}
	switch ahead := int16(sequence - r.expected); {
	case !r.hasExpected || ahead == 0:
		r.release(&units, packet)
		r.drain(&units)
	case ahead < 0 && (ahead > -videoLateWindow || r.older(timestamp)):
	case ahead < 0 || ahead >= videoRestartJump:
		for _, held := range r.held {
			r.release(&units, held)
		}
		r.held = r.held[:0]
		r.release(&units, packet)
	default:
		r.hold(packet, ahead)
	}
	r.expire(now, &units)
	return units, r.assembler.keyframeNeeded
}

// older reports whether the timestamp is before that of the last released picture, by at most
// videoLateTime.
func (r *H264ReorderingAssembler) older(timestamp uint32) bool {
	behind := r.picture.RTPTimestamp - timestamp
	return behind > 0 && behind <= videoLateTime
}

// VideoAccessUnit is one complete, decodable access unit, the RTP timestamp its packets
// share, and its display orientation: the last one they name, -1 if they name none. An
// earlier picture's is not taken over: how long that holds is for whoever also sees the
// <video> stanzas.
type VideoAccessUnit struct {
	RTPTimestamp uint32
	Orientation  int
	Data         []byte
}

func (r *H264ReorderingAssembler) release(units *[]VideoAccessUnit, packet videoPacket) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L171-L229
	if !r.hasExpected || packet.timestamp != r.picture.RTPTimestamp {
		r.picture = VideoAccessUnit{RTPTimestamp: packet.timestamp, Orientation: -1}
	}
	if packet.orientation >= 0 {
		r.picture.Orientation = packet.orientation
	}
	if data, complete, _ := r.assembler.Push(packet.sequence, packet.marker, packet.payload); complete {
		unit := r.picture
		unit.Data = data
		*units = append(*units, unit)
	}
	r.expected = packet.sequence + 1
	r.hasExpected = true
}

func (r *H264ReorderingAssembler) hold(packet videoPacket, ahead int16) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L211-L228
	at := len(r.held)
	for i, held := range r.held {
		d := int16(held.sequence - r.expected)
		if d == ahead {
			return
		}
		if d > ahead {
			at = i
			break
		}
	}
	r.held = append(r.held, videoPacket{})
	copy(r.held[at+1:], r.held[at:])
	packet.payload = append([]byte(nil), packet.payload...)
	r.held[at] = packet
}

func (r *H264ReorderingAssembler) drain(units *[]VideoAccessUnit) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L330-L344
	for len(r.held) > 0 && r.held[0].sequence == r.expected {
		held := r.held[0]
		r.held = r.held[1:]
		r.release(units, held)
	}
}

func (r *H264ReorderingAssembler) expire(now time.Time, units *[]VideoAccessUnit) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L349-L371
	for len(r.held) > 0 {
		oldest := r.held[0].since
		for _, held := range r.held[1:] {
			if held.since.Before(oldest) {
				oldest = held.since
			}
		}
		if now.Sub(oldest) < VideoGapHold && len(r.held) <= videoGapHoldMax {
			return
		}
		held := r.held[0]
		r.held = r.held[1:]
		r.release(units, held)
		r.drain(units)
	}
}
