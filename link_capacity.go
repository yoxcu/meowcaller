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
	// more than what arrived, if it is at least capacityLostPackets: a phone starts with some 20
	// packets a second, of which one or two lost say nothing.
	capacityLoss        = 13
	capacityLostPackets = 3
	// fastRRInterval is the time between two fast RRs, as phones send them. In the same time
	// the measurement forgets half of what it knows, once it has its first value.
	fastRRInterval = time.Second
	// capacityHold is how long after an overload we tell no more than what got through then. From
	// there it is capacityRaise percent more every capacityRaiseEvery, as far as the measurement
	// goes: some 80 s more from 300 kbit/s to capacityCeiling.
	capacityHold = 30 * time.Second
	// capacityFloor is the least we tell: about what a phone begins with untold. After an overload
	// little arrives for a while, which says nothing about the link.
	capacityFloor      = 100_000
	capacityRaise      = 10
	capacityRaiseEvery = 5 * time.Second
)

// linkCapacity measures in a 1:1 call what the link carries of the peer's video, and says when
// to tell the peer (rtp.FastRR). A sender puts the packets of one picture out in a burst; a
// narrow point of the way that queues them spaces them by its speed. A limit that lets bursts
// pass shows only once its queue builds: until then the value is too high, up to
// capacityCeiling. What arrives is the least it carries. Once the link was overloaded, which
// is loss, the value rises slowly only: the peer would fill the link again. See
// datasheets/fast-rr.md. The zero value is ready.
type linkCapacity struct {
	log zerolog.Logger

	mu     sync.Mutex
	stream measuredStream
	sentAt time.Time // the last fast RR, zero: none in this call
	limit  string    // what kept it below capacityCeiling, "": nothing

	allowed float64   // the most we tell since an overload, 0: there was none
	raiseAt time.Time // when that may rise next
}

// measuredStream is the measurement of one stream of the peer, from its first packet or its
// first after fastRRInterval of silence, as when the peer's camera was off.
type measuredStream struct {
	began  time.Time
	last   rtp.RtpHeader
	lastAt time.Time

	pairs    int     // so far
	bits     float64 // of the second packets of the pairs
	gap      float64 // between their two arrivals, in seconds
	halvedAt time.Time

	lost      uint8 // of our latest report on it, FractionLost and ReceiveRateBps
	received  uint32
	lossy     bool  // that report has a loss that counts
	lostSoFar int32 // its CumulativeLost, which goes on over a silence
}

// packet takes an authenticated video packet of the peer, of that many bytes, as it arrived.
func (c *linkCapacity) packet(now time.Time, h rtp.RtpHeader, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &c.stream
	if h.Ssrc != s.last.Ssrc {
		*s = measuredStream{began: now, halvedAt: now}
	} else if now.Sub(s.lastAt) >= fastRRInterval {
		*s = measuredStream{began: now, halvedAt: now, lostSoFar: s.lostSoFar}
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
		s.lossy = r.FractionLost >= capacityLoss && r.CumulativeLost-s.lostSoFar >= capacityLostPackets
		s.lost, s.received, s.lostSoFar = r.FractionLost, r.ReceiveRateBps, r.CumulativeLost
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
	capacity, limit := max(measured, float64(s.received), capacityFloor), "gaps"
	if capacity >= capacityCeiling {
		capacity, limit = capacityCeiling, ""
	}
	if s.lossy && s.received == 0 {
		return nil // no receive rate yet to tell
	}
	overload := s.lossy && float64(s.received) < capacity
	if overload {
		capacity, limit = max(float64(s.received), capacityFloor), "loss"
	}
	switch {
	case overload:
		if c.allowed == 0 || capacity < c.allowed {
			c.allowed = capacity
		}
		c.raiseAt = now.Add(capacityHold)
	case c.allowed > 0 && !now.Before(c.raiseAt):
		c.allowed = min(c.allowed*(100+capacityRaise)/100, max(capacity, c.allowed))
		c.raiseAt = now.Add(capacityRaiseEvery)
		if c.allowed >= capacityCeiling {
			c.allowed = 0
		}
	}
	if c.allowed > 0 && c.allowed < capacity {
		capacity, limit = c.allowed, "overload before"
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
