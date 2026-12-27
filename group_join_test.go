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

// The relay is asked for a member who joined once the key of the roster that brought them is
// there, or a second has passed, whoever else joins or leaves meanwhile; nobody else waits.
func TestHoldJoin(t *testing.T) {
	here := &relayEndpoint{relayName: "x", addresses: []relayAddress{{ipv4: relayA, port: 3478}}}
	moved := &relayEndpoint{relayName: "y", addresses: []relayAddress{{ipv4: relayB, port: 3478}}}
	type p = []uint32
	type step struct {
		ms      int
		at      *relayEndpoint
		tx, key uint32
		roster  p
		asked   p
		wait    int // ms
	}
	for name, steps := range map[string][]step{
		"nobody added":  {{0, here, 6, 5, p{2}, p{2}, 0}},
		"somebody left": {{0, here, 6, 5, nil, nil, 0}},
		"key first":     {{0, here, 6, 6, p{2, 3}, p{2, 3}, 0}},
		"then the key":  {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {150, here, 6, 6, p{2, 3}, p{2, 3}, 0}},
		"no key": {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {400, here, 6, 5, p{2, 3}, p{2}, 600},
			{1000, here, 6, 5, p{2, 3}, p{2, 3}, 0}},
		"another joins": {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, here, 7, 5, p{2, 3, 4}, p{2}, 900},
			{150, here, 7, 6, p{2, 3, 4}, p{2, 3}, 950}, {200, here, 7, 7, p{2, 3, 4}, p{2, 3, 4}, 0}},
		"another joins, no key": {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, here, 7, 5, p{2, 3, 4}, p{2}, 900},
			{1000, here, 7, 5, p{2, 3, 4}, p{2, 3}, 100}, {1100, here, 7, 5, p{2, 3, 4}, p{2, 3, 4}, 0}},
		"another joins and leaves": {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, here, 7, 5, p{2, 3, 4}, p{2}, 900},
			{150, here, 8, 5, p{2, 3}, p{2}, 850}, {200, here, 8, 6, p{2, 3}, p{2, 3}, 0}},
		"a later roster adds none": {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, here, 7, 5, p{2, 3}, p{2}, 900},
			{150, here, 7, 6, p{2, 3}, p{2, 3}, 0}},
		"another leaves":            {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, here, 7, 5, p{3}, nil, 900}, {150, here, 7, 7, p{3}, p{3}, 0}},
		"the new one leaves":        {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, here, 7, 5, p{2}, p{2}, 0}, {900, here, 8, 5, p{2, 3}, p{2}, 1000}},
		"the relay moves meanwhile": {{0, here, 6, 5, p{2, 3}, p{2}, 1000}, {100, moved, 7, 5, p{2, 3}, p{2, 3}, 0}},
	} {
		s := groupRelayAllocateState{hasGroup: true, endpoint: here.addresses[0], pids: p{2}}
		start := time.Unix(1000, 0)
		for i, st := range steps {
			asked, wait := s.HoldJoin(st.at, st.tx, st.key, st.roster, start.Add(time.Duration(st.ms)*time.Millisecond))
			if want := time.Duration(st.wait) * time.Millisecond; wait != want || !slices.Equal(asked, st.asked) {
				t.Errorf("%s: step %d asks for %v and waits %v, want %v and %v", name, i, asked, wait, st.asked, want)
			}
		}
	}
	first := groupRelayAllocateState{}
	if asked, wait := first.HoldJoin(here, 6, 5, p{2}, time.Unix(1000, 0)); wait != 0 || !slices.Equal(asked, p{2}) {
		t.Errorf("the first allocate is for %v and waits %v", asked, wait)
	}
}

// A second member who joins while the first one's key is awaited does not delay the first, nor
// what the relay is asked once that one is heard.
func TestSecondJoinDoesNotDelayTheFirst(t *testing.T) {
	gt := newGroupVideoTest(t)
	gt.members(3, gt.a.device)
	var last string
	gt.allocates(gt.ch, &last, 1200*time.Millisecond)
	expect := func(when string, wait time.Duration, want ...[]uint32) {
		gt.Helper()
		if got := gt.allocates(gt.ch, &last, wait); fmt.Sprint(got) != fmt.Sprint(want) {
			gt.Errorf("%s: allocates for %v, want %v", when, got, want)
		}
	}
	key := func(transactionID uint32) {
		gt.Helper()
		if err := gt.eng.installGroupEpoch("CID", transactionID, iota32(), GroupKeyOurs); err != nil {
			gt.Fatal(err)
		}
	}
	gt.members(4, gt.a.device, gt.b.device)
	expect("one joins", 100*time.Millisecond)
	gt.members(5, gt.a.device, gt.b.device, mediaTestJID("444", 0))
	expect("another joins", 100*time.Millisecond)
	key(4)
	expect("the first one's key", 200*time.Millisecond, []uint32{2, 3})
	gt.receive(gt.b.picture(97, true)...)
	expect("the first is heard", 200*time.Millisecond, []uint32{2, 3})
	key(5)
	expect("the second one's key", 200*time.Millisecond, []uint32{2, 3, 4})
}

// In the running call: the members the relay knows are kept while the new one's key is
// awaited, the key sends the allocate at once, and without a key it goes out after a second.
func TestJoinReachesTheRelayWithItsKey(t *testing.T) {
	mt := newMoveTest(t)
	a := mt.start()
	var last string
	mt.allocates(a, &last, 1100*time.Millisecond) // through a repeat of the one there is
	mt.roster(2, true, "")
	if got := mt.allocates(a, &last, 400*time.Millisecond); len(got) != 0 {
		t.Fatalf("allocates %v before the key", got)
	}
	if err := mt.eng.installGroupEpoch("CID", 2, iota32(), GroupKeyOurs); err != nil {
		t.Fatal(err)
	}
	if got := mt.allocates(a, &last, 200*time.Millisecond); len(got) != 1 || !slices.Equal(got[0], []uint32{2}) {
		t.Fatalf("allocates %v with the key, want one for the member", got)
	}
	mt.roster(3, false, "")
	if got := mt.allocates(a, &last, 200*time.Millisecond); len(got) != 1 || len(got[0]) != 0 {
		t.Fatalf("allocates %v after a leave, want one for nobody", got)
	}
	mt.roster(4, true, "")
	if got := mt.allocates(a, &last, 800*time.Millisecond); len(got) != 0 {
		t.Fatalf("allocates %v within the wait", got)
	}
	if got := mt.allocates(a, &last, 500*time.Millisecond); len(got) != 1 || !slices.Equal(got[0], []uint32{2}) {
		t.Fatalf("allocates %v without a key, want one for the member", got)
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
