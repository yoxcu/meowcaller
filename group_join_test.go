package meowcaller

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/stun"
)

// allocates lists the new allocates among what we send to ch until wait is over, each as the
// PIDs it subscribes to; a repeat of the one before is none.
func (mt *moveTest) allocates(ch *fakeRelayChannel, last *string, wait time.Duration) (pids [][]uint32) {
	mt.Helper()
	for end := time.After(wait); ; {
		select {
		case p := <-ch.sent:
			if kind, ok := stun.StunMessageType(p); !ok || kind != stun.MsgAllocateRequest {
				continue
			}
			if tx, _ := stun.StunTransactionID(p); string(tx) != *last {
				*last = string(tx)
				_, asked := allocateContent(p)
				pids = append(pids, asked)
			}
		case <-end:
			return pids
		}
	}
}

// The relay is asked anew, for the same members, once the first packet of one it was asked for
// arrives: once for each, whatever the packet is, and not when somebody leaves.
func TestRelayIsAskedAgainWhenAMemberIsHeard(t *testing.T) {
	gt := newGroupVideoTest(t)
	var last string
	expect := func(when string, wait time.Duration, want ...[]uint32) {
		gt.Helper()
		if got := gt.allocates(gt.ch, &last, wait); fmt.Sprint(got) != fmt.Sprint(want) {
			gt.Errorf("%s: allocates for %v, want %v", when, got, want)
		}
	}
	both := []uint32{2, 3}
	if got := gt.allocates(gt.ch, &last, 1200*time.Millisecond); len(got) == 0 || !slices.Equal(got[len(got)-1], both) {
		t.Fatalf("allocates %v, want the last for %v", got, both)
	}
	gt.receive(gt.a.pli(gt.ours))
	expect("the first member is heard", 300*time.Millisecond, both)
	gt.receive(gt.a.picture(97, true)...)
	expect("more of the first", 1200*time.Millisecond)
	gt.receive(gt.b.picture(97, true)...)
	expect("the second member is heard", 300*time.Millisecond, both)
	gt.members(3, gt.a.device)
	expect("the second leaves", 1200*time.Millisecond, []uint32{2})
	gt.receive(gt.a.picture(97, false)...)
	expect("the first goes on", 300*time.Millisecond)
	gt.members(4, gt.a.device, gt.b.device)
	expect("the second is back", 1200*time.Millisecond, both)
	gt.receive(gt.b.picture(97, true)...)
	expect("the second is heard again", 300*time.Millisecond, both)
}
