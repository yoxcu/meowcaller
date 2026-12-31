package meowcaller

import (
	"sync"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
)

const (
	// capacityCeiling is the most we vouch for, in bit/s: the one value tried live. From its
	// first 128 kbit/s a phone jumps about half the way to it, once.
	capacityCeiling = 1_500_000
	// capacityPairs is how many pairs of packets the first value needs.
	capacityPairs = 10
	// capacityLoss is the RtcpReceptionReport.FractionLost, 5 %, from which a link carries no
	// more than what arrived.
	capacityLoss = 13
	// fastRRInterval is the time between two fast RRs, as phones send them. In the same time
	// the measurement forgets half of what it knows, once it has its first value.
	fastRRInterval = time.Second
)

// linkCapacity measures in a 1:1 call what the link carries of the peer's video, and says when
// to tell the peer (rtp.FastRR). A sender puts the packets of one picture out in a burst; the
// narrowest point of the way spaces them by its speed. The zero value is ready.
// See datasheets/fast-rr.md.
type linkCapacity struct {
	log zerolog.Logger

	mu     sync.Mutex
	stream measuredStream
	sentAt time.Time // the last fast RR, zero: none in this call
	limit  string    // what kept it below capacityCeiling, "": nothing
}

// measuredStream is the measurement of one stream of the peer.
type measuredStream struct {
	began  time.Time
	last   rtp.RtpHeader
	lastAt time.Time

	pairs    int     // so far
	bits     float64 // of the second packets of the pairs
	gap      float64 // between their two arrivals, in seconds
	halvedAt time.Time

	lost     uint8 // of our latest report on it, FractionLost and ReceiveRateBps
	received uint32
}

// packet takes an authenticated video packet of the peer, of that many bytes, as it arrived.
func (c *linkCapacity) packet(now time.Time, h rtp.RtpHeader, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &c.stream
	if s.began.IsZero() || h.Ssrc != s.last.Ssrc {
		*s = measuredStream{began: now, halvedAt: now}
	} else {
		if s.pairs >= capacityPairs && now.Sub(s.halvedAt) >= fastRRInterval {
			s.bits, s.gap, s.halvedAt = s.bits/2, s.gap/2, now
		}
		// Only neighbours within one picture: another picture can have the same timestamp.
		if h.SequenceNumber == s.last.SequenceNumber+1 && h.Timestamp == s.last.Timestamp && !s.last.Marker {
			s.pairs++
			s.bits += 8 * float64(bytes)
			s.gap += now.Sub(s.lastAt).Seconds()
		}
	}
	s.last, s.lastAt = h, now
}

// reported takes our report on a stream of the peer.
func (c *linkCapacity) reported(r *rtp.RtcpReceptionReport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := &c.stream; r.Ssrc == s.last.Ssrc {
		s.lost, s.received = r.FractionLost, r.ReceiveRateBps
	}
}

// fastRR is what a video packet of ours takes along now, nil for nothing: before there is a
// measurement, within fastRRInterval of the one before, and while nothing comes of the peer.
func (c *linkCapacity) fastRR(now time.Time) *rtp.FastRR {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &c.stream
	if s.pairs < capacityPairs || now.Sub(s.lastAt) >= fastRRInterval || now.Sub(c.sentAt) < fastRRInterval {
		return nil
	}
	measured := s.bits / max(s.gap, 1e-6) // bursts can arrive at one instant
	capacity, limit := measured, "gaps"
	if measured >= capacityCeiling {
		capacity, limit = capacityCeiling, ""
	}
	if s.lost >= capacityLoss && float64(s.received) < capacity {
		capacity, limit = float64(s.received), "loss"
	}
	if capacity < 1 {
		return nil
	}

	line := func() *zerolog.Event {
		return c.log.Info().Int("capacity_kbps", int(capacity/1000)).Int("measured_kbps", int(measured/1000))
	}
	if c.sentAt.IsZero() {
		line().Int("pairs", s.pairs).Int64("after_peer_video_ms", now.Sub(s.began).Milliseconds()).
			Msg("told the peer our link's capacity")
	} else if limit != c.limit {
		why := limit
		if why == "" {
			why = "recovered"
		}
		line().Str("why", why).Float32("loss", float32(s.lost)/256).Uint32("received_kbps", s.received/1000).
			Msg("the capacity we tell the peer changed")
	}
	c.sentAt, c.limit = now, limit
	return &rtp.FastRR{Capacity: uint32(capacity), State: 1}
}
