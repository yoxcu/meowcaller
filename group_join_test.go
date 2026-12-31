package meowcaller

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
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
	quickUplink(t, time.Hour, time.Hour) // it repeats an allocate of its own, here on the same channel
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

// In the running call the relay is asked for whoever joined at once, key or not: only the first
// allocate for a new member may count.
func TestJoinReachesTheRelayAtOnce(t *testing.T) {
	mt := newMoveTest(t)
	a := mt.start()
	var last string
	mt.allocates(a, &last, 1100*time.Millisecond) // through a repeat of the one there is
	mt.roster(2, true, "")
	if got := mt.allocates(a, &last, 200*time.Millisecond); len(got) != 1 || !slices.Equal(got[0], []uint32{2}) {
		t.Fatalf("allocates %v after a join, want one for the member", got)
	}
	mt.roster(3, false, "")
	if got := mt.allocates(a, &last, 200*time.Millisecond); len(got) != 1 || len(got[0]) != 0 {
		t.Fatalf("allocates %v after a leave, want one for nobody", got)
	}
}

// The relay's answer to an allocate is logged once per allocate, an error with its code; that
// to an earlier one is not.
func TestRelayAnswerToAnAllocateIsLogged(t *testing.T) {
	gt := newGroupVideoTest(t)
	var current string
	gt.allocates(gt.ch, &current, 1200*time.Millisecond)
	answer := func(kind uint16, tx string, attrs ...byte) {
		gt.receive(stun.EncodeStunRequest(kind, [12]byte([]byte(tx)), attrs, []byte("key"), false))
	}
	expect := func(what string, accepted, refused int) {
		gt.Helper()
		gt.sent(100 * time.Millisecond)
		if a, r := gt.log.count("accepted our allocate", `"pids":2`), gt.log.count("refused our allocate", `"code":486,"pids":2`); a != accepted || r != refused {
			gt.Errorf("%s: %d lines of success and %d of an error, want %d and %d", what, a, r, accepted, refused)
		}
	}
	answer(stun.MsgAllocateSuccess, "another one.")
	expect("an answer to another allocate", 0, 0)
	answer(stun.MsgAllocateSuccess, current)
	answer(stun.MsgAllocateSuccess, current)
	expect("two answers", 1, 0)
	before := current
	gt.receive(gt.a.pli(gt.ours))
	gt.allocates(gt.ch, &current, 200*time.Millisecond)
	answer(stun.MsgAllocateSuccess, before)
	expect("a late answer", 1, 0)
	refusal := []byte{0, 9, 0, 4, 0, 0, 4, 86}
	answer(stun.MsgAllocateError, current, refusal...)
	answer(stun.MsgAllocateError, current, refusal...)
	expect("an error", 1, 1)
}

// Media that starts while two others are connected sends what WhatsApp Web does: an allocate
// without the receiver subscriptions, the complete one 59 ms later, and the media after that.
// With one other it is the 1:1 allocate, and the group's follows at once.
func TestFirstAllocatesOfAJoin(t *testing.T) {
	for _, both := range []bool{true, false} {
		joinCall(t, func(jt *joinTest) {
			info := jt.rosterNode("6", true, false)
			if both {
				info = jt.crowd("6", true)
			}
			jt.update(info, inviteRelay(relayA, "k", "1"))
			jt.memberKey(6)
			ch := jt.up(relayA)
			synctest.Wait()
			first := <-ch.sent
			if _, pids := allocateContent(first); len(pids) != 0 {
				t.Errorf("the first allocate subscribes to %v", pids)
			}
			if len(stun.ParseStunAttributes(first)) != map[bool]int{true: 6, false: 4}[both] {
				t.Errorf("the first allocate has %d attributes", len(stun.ParseStunAttributes(first)))
			}
			if both {
				time.Sleep(joinAllocateGap - time.Millisecond)
				synctest.Wait()
				if len(ch.sent) > 0 {
					t.Fatal("something follows before its time")
				}
				time.Sleep(time.Millisecond)
				synctest.Wait()
				second := <-ch.sent
				if token, pids := allocateContent(second); token != "token k" || !slices.Equal(pids, []uint32{2, 3}) {
					t.Errorf("the second allocate has %q and %v", token, pids)
				}
				if bytes.Equal(first[8:20], second[8:20]) {
					t.Error("both have one transaction")
				}
				jt.logged("joining a running group call at its relay", 1)
				return
			}
			ch.allocateFor(t, "token k", 2)
			jt.logged("joining a running group call at its relay", 0)
		})
	}
}

// A hangup between the two allocates ends it there.
func TestHangupBetweenTheFirstAllocates(t *testing.T) {
	joinCall(t, func(jt *joinTest) {
		jt.enters(relayA)
		ch := jt.up(relayA)
		synctest.Wait()
		_ = jt.call.Hangup()
		synctest.Wait()
		jt.isClosed(ch, "the connection")
		if len(ch.sent) != 1 {
			t.Errorf("%d packets were sent, want the first allocate only", len(ch.sent))
		}
	})
}
