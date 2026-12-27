package rtp

import "time"

const (
	// VideoGapHold is how long packets behind a sequence gap wait for the
	// missing packet before the gap is taken as loss.
	VideoGapHold = 100 * time.Millisecond

	videoGapHoldMax  = 128
	videoRestartJump = 1000
	videoLateWindow  = 256
)

type heldVideoPacket struct {
	sequence  uint16
	timestamp uint32
	marker    bool
	payload   []byte
	since     time.Time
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
	held        []heldVideoPacket
}

// Push consumes one RTP packet received at now. It returns the access units
// completed by the packets it released, and whether a loss withholds every access unit
// from here on until an IDR.
func (r *H264ReorderingAssembler) Push(now time.Time, sequence uint16, timestamp uint32, marker bool, payload []byte) (units []VideoAccessUnit, keyframeNeeded bool) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L171-L229
	switch ahead := int16(sequence - r.expected); {
	case !r.hasExpected || ahead == 0:
		r.release(&units, sequence, timestamp, marker, payload)
		r.drain(&units)
	case ahead < 0 && ahead > -videoLateWindow:
	case ahead < 0 || ahead >= videoRestartJump:
		for _, held := range r.held {
			r.release(&units, held.sequence, held.timestamp, held.marker, held.payload)
		}
		r.held = r.held[:0]
		r.release(&units, sequence, timestamp, marker, payload)
	default:
		r.hold(now, sequence, timestamp, marker, payload, ahead)
	}
	r.expire(now, &units)
	return units, r.assembler.keyframeNeeded
}

// VideoAccessUnit is one complete, decodable access unit and the RTP timestamp its packets
// share.
type VideoAccessUnit struct {
	RTPTimestamp uint32
	Data         []byte
}

func (r *H264ReorderingAssembler) release(units *[]VideoAccessUnit, sequence uint16, timestamp uint32, marker bool, payload []byte) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L171-L229
	if data, complete, _ := r.assembler.Push(sequence, marker, payload); complete {
		*units = append(*units, VideoAccessUnit{RTPTimestamp: timestamp, Data: data})
	}
	r.expected = sequence + 1
	r.hasExpected = true
}

func (r *H264ReorderingAssembler) hold(now time.Time, sequence uint16, timestamp uint32, marker bool, payload []byte, ahead int16) {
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
	r.held = append(r.held, heldVideoPacket{})
	copy(r.held[at+1:], r.held[at:])
	r.held[at] = heldVideoPacket{
		sequence:  sequence,
		timestamp: timestamp,
		marker:    marker,
		payload:   append([]byte(nil), payload...),
		since:     now,
	}
}

func (r *H264ReorderingAssembler) drain(units *[]VideoAccessUnit) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/2c7c595c763a426706a5e75ca3bcbddfe723f0a8/wacore/src/voip/fec_receive.rs#L330-L344
	for len(r.held) > 0 && r.held[0].sequence == r.expected {
		held := r.held[0]
		r.held = r.held[1:]
		r.release(units, held.sequence, held.timestamp, held.marker, held.payload)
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
		r.release(units, held.sequence, held.timestamp, held.marker, held.payload)
		r.drain(units)
	}
}
