package meowcaller

import (
	"sync"
	"time"
)

// maxKeyframeGap is the longest wait between two requests for the same key frame.
const maxKeyframeGap = 5 * time.Second

// keyframeAsks spaces our requests for a key frame, per video stream. While none comes, each
// next request waits twice as long as the one before, from videoPLIInterval up to
// maxKeyframeGap: on a link that is too slow the key frame is under way, or lost to the queue that
// each further one adds to. A key frame that comes starts anew, so the first request after a loss
// waits for nothing but videoPLIInterval since the last one. The zero value is ready.
type keyframeAsks struct {
	mu      sync.Mutex
	streams map[uint32]keyframeAsk
}

type keyframeAsk struct {
	at         time.Time // of the last request
	unanswered int       // requests since the last key frame
}

// ask reports whether a request on the stream may go out now, and counts it if so.
func (k *keyframeAsks) ask(now time.Time, ssrc uint32) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	a, asked := k.streams[ssrc]
	gap := videoPLIInterval
	for i := 1; i < a.unanswered && gap < maxKeyframeGap; i++ {
		gap *= 2
	}
	if asked && now.Sub(a.at) < min(gap, maxKeyframeGap) {
		return false
	}
	if k.streams == nil {
		k.streams = make(map[uint32]keyframeAsk)
	}
	k.streams[ssrc] = keyframeAsk{now, a.unanswered + 1}
	return true
}

// came takes a key frame of the stream.
func (k *keyframeAsks) came(ssrc uint32) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if a, asked := k.streams[ssrc]; asked {
		k.streams[ssrc] = keyframeAsk{at: a.at}
	}
}

// forget drops the stream.
func (k *keyframeAsks) forget(ssrc uint32) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.streams, ssrc)
}
