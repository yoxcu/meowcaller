package meowcaller

import (
	"sync"
	"time"

	"github.com/purpshell/meowcaller/signaling"
)

const (
	// silentCameraAfter is how long nothing comes of a member's camera before the first request
	// for a key frame that does not wait for a packet of theirs; each next one waits twice as long.
	silentCameraAfter = time.Second
	// silentCameraRequests is how many go out until a packet comes, the member speaks of their
	// camera, someone joins, or the key changes.
	silentCameraRequests = 5
)

// silentCamera watches a group member's camera for silence. All other requests for a key frame
// go out with a packet of the camera, so one that stopped, or never began, gets none. Live,
// WhatsApp Web stopped sending after another member left, or we had joined anew, without saying
// that its camera was off (datasheets/group-relay-connections.md).
type silentCamera struct {
	mu       sync.Mutex
	on, off  bool      // what their last <video> stanza said; neither: nothing
	ssrc     uint32    // of the last packet, 0: none since they turned it on
	since    time.Time // of the silence
	requests int       // in this silence
}

// packet takes an authenticated packet. If it ends a silence we asked in, it returns how often
// we did, and how long the silence was.
func (c *silentCamera) packet(now time.Time, ssrc uint32) (requests int, silence time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	requests, silence = c.requests, now.Sub(c.since)
	c.ssrc, c.since, c.requests = ssrc, now, 0
	return requests, silence
}

func (c *silentCamera) stanza(now time.Time, state int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch state {
	case signaling.VideoStateEnabled:
		c.on, c.off = true, false
	case signaling.VideoStateDisabled, signaling.VideoStateStopped:
		c.on, c.off, c.ssrc = false, true, 0
	default:
		return
	}
	c.since, c.requests = now, 0
}

// restart allows the requests anew.
func (c *silentCamera) restart(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.since, c.requests = now, 0
}

// due reports whether to ask for a key frame now, on which stream, 0: their first, and counts
// it. A member who said nothing about their camera is asked in a video call only.
func (c *silentCamera) due(now time.Time, videoCall bool) (ssrc uint32, silence time.Duration, request int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.off || !c.on && c.ssrc == 0 && !videoCall {
		return 0, 0, 0
	}
	if c.since.IsZero() {
		c.since = now
	}
	silence = now.Sub(c.since)
	if c.requests >= silentCameraRequests || silence < silentCameraAfter<<c.requests {
		return 0, 0, 0
	}
	c.requests++
	return c.ssrc, silence, c.requests
}

// silentCameraRequest is one request for a key frame that is due.
type silentCameraRequest struct {
	pid, ssrc uint32
	silence   time.Duration
	number    int
}

// silentCameras are the requests due now, to members whose media reaches us.
func (r *participantReceiveRegistry) silentCameras(now time.Time, videoCall bool) (due []silentCameraRequest) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for pid, receiver := range r.byPID {
		if receiver.awaited.Load() {
			continue
		}
		ssrc, silence, number := receiver.camera.due(now, videoCall)
		if number == 0 {
			continue
		}
		if ssrc == 0 {
			ssrc = receiver.videoSSRC
		}
		due = append(due, silentCameraRequest{pid, ssrc, silence, number})
	}
	return due
}
