package meowcaller

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/rs/zerolog"
)

// memberPackets logs what arrives of each member in the seconds after a roster with a new relay
// transaction: sound does not show in the log otherwise, so a member whose camera went off
// looked like one the relay no longer forwards. It is for the goroutine that moves the media.
type memberPackets struct {
	log           zerolog.Logger
	transactionID uint32
	since         time.Time
	before        map[uint32]uint64
}

const memberPacketsWindow = 10 * time.Second

// tick is called about once a second; counts are all authenticated packets by PID so far.
func (p *memberPackets) tick(now time.Time, transactionID uint32, relay string, counts map[uint32]uint64) {
	if transactionID != p.transactionID {
		p.transactionID, p.since = transactionID, now
	} else if now.Sub(p.since) < memberPacketsWindow {
		arrived := zerolog.Dict()
		for _, pid := range slices.Sorted(maps.Keys(counts)) {
			n := counts[pid]
			if n >= p.before[pid] { // else the receiver is a new one
				n -= p.before[pid]
			}
			arrived.Uint64(fmt.Sprint(pid), n)
		}
		p.log.Info().Uint32("transaction_id", transactionID).Str("relay_name", relay).
			Dict("by_pid", arrived).Msg("packets of the members in the last second")
	}
	p.before = counts
}
