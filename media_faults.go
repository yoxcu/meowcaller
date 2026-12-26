package meowcaller

import "time"

const (
	// streamFaultPackets is from how many unreadable packets on a stream is reported: a few
	// of someone who just left, or whose key is on its way, are normal.
	streamFaultPackets = 10
	// streamFaultGap is the least time between two reports of the same fault.
	streamFaultGap = 30 * time.Second
	// stillPicture is from when a camera that waits for a key frame after a loss is reported.
	stillPicture = 3 * time.Second
)

// streamFault is why one stream's packets go nowhere.
type streamFault struct {
	ssrc        uint32
	payloadType uint8
	why         string
}

// streamFaults counts the packets per fault, so that each of them, and each person's, gets
// its own line in the log.
type streamFaults map[streamFault]*faultCount

type faultCount struct {
	packets int
	logged  time.Time
}

// add counts a packet at now and returns how many there were, and whether to report it.
func (f streamFaults) add(now time.Time, fault streamFault) (packets int, report bool) {
	c := f[fault]
	if c == nil {
		c = &faultCount{}
		f[fault] = c
	}
	c.packets++
	if c.packets < streamFaultPackets || now.Sub(c.logged) < streamFaultGap {
		return c.packets, false
	}
	c.logged = now
	return c.packets, true
}

// keyframeWait is how long a camera's access units have been withheld since a loss, until
// its next IDR.
type keyframeWait struct {
	since    time.Time // zero: none is withheld
	requests int       // our PLIs meanwhile
	reported bool
}

// after takes the state after a packet at now: whether access units are withheld, and
// whether it sent a PLI. It returns the wait that is worth a report: one of stillPicture,
// once, and its end.
func (w *keyframeWait) after(now time.Time, withheld, asked bool) (still time.Duration, requests int, report bool) {
	if w.since.IsZero() {
		if withheld {
			w.since = now
			if asked {
				w.requests = 1
			}
		}
		return 0, 0, false
	}
	if asked {
		w.requests++
	}
	still, requests = now.Sub(w.since), w.requests
	if !withheld {
		report = w.reported
		*w = keyframeWait{}
		return still, requests, report
	}
	report = !w.reported && still >= stillPicture
	w.reported = w.reported || report
	return still, requests, report
}
