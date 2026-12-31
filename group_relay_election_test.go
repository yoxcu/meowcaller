package meowcaller

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/stun"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// joinTest is a join into a call with two others, in virtual time.
type joinTest struct {
	*inviteTest
	tx int
}

func joinCall(t *testing.T, fn func(jt *joinTest)) {
	inviteCall(t, func(it *inviteTest) {
		if _, err := it.join(it.lobbyAck("audio", "connected"), nil); err != nil {
			t.Fatal(err)
		}
		it.sends("the join", "accept")
		fn(&joinTest{inviteTest: it, tx: 5})
	})
}

// crowd is rosterNode with a second member, connected with PID 3.
func (jt *joinTest) crowd(tx string, in bool) waBinary.Node {
	info := jt.rosterNode(tx, in, false)
	third := jt.third()
	info.Content = append(info.Content.([]waBinary.Node), waBinary.Node{Tag: "user",
		Attrs:   waBinary.Attrs{"jid": third.ToNonAD(), "state": "connected"},
		Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"jid": third, "pid": "3"}}}})
	return info
}

// accepts answers the latest allocate.
func (jt *joinTest) accepts(ch *fakeRelayChannel) {
	jt.Helper()
	synctest.Wait()
	var tx []byte
	for len(ch.sent) > 0 {
		p := <-ch.sent
		if kind, ok := stun.StunMessageType(p); ok && kind == stun.MsgAllocateRequest {
			tx, _ = stun.StunTransactionID(p)
		}
	}
	if tx == nil {
		jt.Fatal("no allocate was sent")
	}
	ch.toUs <- stun.EncodeStunRequest(stun.MsgAllocateSuccess, [12]byte(tx), nil, []byte("k"), false)
	synctest.Wait()
}

func (jt *joinTest) quiet(what string) {
	jt.Helper()
	jt.sends(what, "")
	if r := jt.endReason(); r != "" {
		jt.Fatalf("%s: the call ended: %s", what, r)
	}
}

func TestElectRelay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		listed  string
		reports []relayReport
		want    string // relay=sum, with "-" for each report that lacks it
	}{
		{"nobody reported", "a b", nil, ""},
		{"the sum decides, not a member's best", "a b c", []relayReport{{"a": 10, "b": 60, "c": 5}, {"a": 250, "b": 70, "c": 200}}, "b=130 c=205 a=260"},
		{"a tie goes by the list", "b a", []relayReport{{"a": 5, "b": 5}}, "b=5 a=5"},
		{"the best is not listed", "a b", []relayReport{{"a": 9, "b": 8, "c": 1}}, "b=8 a=9"},
		{"the best is not named by all", "a b c", []relayReport{{"a": 9, "b": 1}, {"a": 9, "c": 2}}, "a=18 b=1- c=2-"},
		{"nothing in common", "a b", []relayReport{{"a": 9}, {"b": 8}}, "b=8- a=9-"},
		{"0 counts", "a b", []relayReport{{"a": 1, "b": 0}, {"a": 1, "b": 1}}, "b=1 a=2"},
		{"not reached by one", "a b c", []relayReport{{"a": 1, "b": 90, "c": relayUnreachable}, {"a": relayUnreachable, "b": 90}}, "b=180"},
	} {
		var got []string
		for _, s := range electRelay(strings.Fields(tc.listed), tc.reports) {
			got = append(got, fmt.Sprintf("%s=%d%s", s.relay, s.ms, strings.Repeat("-", s.missing)))
		}
		if got := strings.Join(got, " "); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestUsableRelays(t *testing.T) {
	ep := func(name string, token uint32, fna bool) relayEndpoint {
		return relayEndpoint{relayName: name, tokenID: token, isFNA: fna, addresses: []relayAddress{{ipv4: "192.0.2.1", port: 1}}}
	}
	rd := &relayData{relayTokens: [][]byte{[]byte("t"), nil}, endpoints: []relayEndpoint{
		ep("a", 0, false), ep("fna", 0, true), ep("no token", 1, false), ep("beyond", 7, false), ep("b", 0, false), ep("a", 0, false)}}
	if got := rd.usableRelays(); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("usable: %v", got)
	}
	for elected, want := range map[string]string{"": "a", "b": "b", "fna": "a", "gone": "a"} {
		rd.elected = elected
		if got := getMediaRelayEndpoint(rd, false).relayName; got != want {
			t.Errorf("elected %q: at %s, want %s", elected, got, want)
		}
	}
}

// relays is a <relay> that lists hosts, at transaction 1.
func (jt *joinTest) relays(hosts ...string) waBinary.Node { return relaysAt("1", hosts...) }

func relaysAt(tx string, hosts ...string) waBinary.Node {
	node := inviteRelay(hosts[0], "k", tx)
	for _, host := range hosts[1:] {
		kids := inviteRelay(host, "k", tx).Content.([]waBinary.Node)
		node.Content = append(node.Content.([]waBinary.Node), kids[len(kids)-1])
	}
	return node
}

// enters is the roster with us in it, its key and these relays.
func (jt *joinTest) enters(hosts ...string) {
	jt.tx++
	jt.update(jt.crowd(string(rune('0'+jt.tx)), true), jt.relays(hosts...))
	jt.memberKey(uint32(jt.tx))
}

// reports is a member's latencies to relayA, relayB and so on for transaction tx.
func (jt *joinTest) reports(from types.JID, tx string, ms ...uint32) {
	jt.Helper()
	var kids []waBinary.Node
	for i, l := range ms {
		kids = append(kids, waBinary.Node{Tag: "te", Attrs: waBinary.Attrs{"latency": latencyText(l),
			"relay_name": "relay " + []string{relayA, relayB, relayC}[i]}, Content: []byte{9, 9, 9, byte(i), 1, 1}})
	}
	jt.latency(from, tx, kids...)
}

func latencyText(ms uint32) string { return fmt.Sprint(0x2000000 + ms) }

func (jt *joinTest) latency(from types.JID, tx string, tes ...waBinary.Node) {
	rl := waBinary.Node{Tag: "relaylatency", Attrs: waBinary.Attrs{"call-id": "CID", "transaction-id": tx}, Content: tes}
	jt.eng.onRelayLatency(&events.CallRelayLatency{BasicCallMeta: types.BasicCallMeta{From: from, CallID: "CID", CallCreator: jt.member}, Data: &rl})
	synctest.Wait()
}

func (jt *joinTest) third() types.JID { return mediaTestJID("333", 0) }

func (jt *joinTest) undialed(what string) {
	jt.Helper()
	synctest.Wait()
	for host, ch := range jt.dials {
		if len(ch) > 0 {
			jt.Fatalf("%s: %s is dialled", what, host)
		}
	}
}

func (jt *joinTest) logged(want string, times int) {
	jt.Helper()
	synctest.Wait()
	if got := strings.Count(jt.logs.String(), want); got != times {
		jt.Fatalf("%q is logged %d times, want %d:\n%s", want, got, times, jt.logs)
	}
}

// at checks which relay the media is at, after a while with roster changes in it.
func (jt *joinTest) stays(ch *fakeRelayChannel, hosts ...string) {
	jt.Helper()
	jt.tx++
	jt.update(jt.crowd(string(rune('0'+jt.tx)), true), jt.relays(hosts...))
	time.Sleep(3 * time.Second)
	jt.undialed("later")
	select {
	case <-ch.closed:
		jt.Fatal("the relay was left")
	default:
	}
}

// Everybody reported: the media starts at once, on the relay with the lowest sum, and stays there
// when a later roster lists it again, whatever comes first in it.
func TestJoinOnTheElectedRelay(t *testing.T) {
	joinCall(t, func(jt *joinTest) {
		start := time.Now()
		jt.reports(jt.member, "1", 12, 28, 68) // ahead of the roster
		jt.enters(relayA, relayB, relayC)
		time.Sleep(300 * time.Millisecond)
		jt.undialed("one of two reported")
		jt.reports(jt.third(), "1", 247)
		jt.undialed("the other reported one relay")
		jt.reports(jt.third(), "1", 247, 12, 252)
		ch := jt.up(relayB)
		if waited := time.Since(start); waited > 350*time.Millisecond {
			t.Errorf("dialled after %v", waited)
		}
		time.Sleep(200 * time.Millisecond)
		jt.accepts(ch)
		jt.hears(ch, iota32())
		jt.logged(`"sums_ms":["relay `+relayB+`=40","relay `+relayA+`=259","relay `+relayC+`=320"]`, 1)
		jt.logged(`"relay_name":"relay `+relayB+`","after_ms":0,"message":"group relay election: the first packet of a member arrived"`, 1)
		jt.stays(ch, relayA, relayB, relayC)
	})
}

// Reports that are missing are waited for until the limit; the rest decides, and without any it
// is the first relay. What comes later changes nothing and is logged.
func TestElectionWaitIsBounded(t *testing.T) {
	for _, partial := range []bool{false, true} {
		joinCall(t, func(jt *joinTest) {
			jt.reports(jt.member, "9", 90, 80, 1)              // another transaction's
			jt.reports(mediaTestJID("999", 0), "1", 90, 80, 1) // not in the call
			jt.enters(relayA, relayB, relayC)
			want := relayA
			if partial {
				want = relayB
				jt.reports(jt.member, "1", 50, 20, 30)
			}
			time.Sleep(groupElectionWait - time.Millisecond)
			jt.undialed("before the limit")
			time.Sleep(time.Millisecond)
			ch := jt.up(want)
			time.Sleep(200 * time.Millisecond)
			jt.accepts(ch)
			jt.hears(ch, iota32())
			jt.reports(jt.member, "1", 50, 20, 30)
			jt.reports(jt.third(), "1", 50, 90, 10)
			jt.logged(`"would_win":"relay `+relayC+`"`, 1)
			jt.stays(ch, relayA, relayB, relayC)
		})
	}
}

// The relay all others prefer is not one of ours.
func TestElectedRelayIsNotListed(t *testing.T) {
	joinCall(t, func(jt *joinTest) {
		jt.reports(jt.member, "1", 50, 40, 1)
		jt.reports(jt.third(), "1", 50, 40, 1)
		jt.enters(relayA, relayB)
		jt.up(relayB)
	})
}

func TestHangupWhileTheRelayIsElected(t *testing.T) {
	joinCall(t, func(jt *joinTest) {
		jt.enters(relayA, relayB)
		time.Sleep(100 * time.Millisecond)
		_ = jt.call.Hangup()
		jt.sends("the hangup", "terminate")
		time.Sleep(time.Minute)
		jt.undialed("after the hangup")
		jt.sends("after the hangup", "")
	})
}

// Nothing arrives over the elected relay: the next in the order is tried, one that cannot be
// reached is passed over, and in the end it is the elected one again. The call is never left for
// silence. The media stays where somebody is heard.
func TestSilenceTriesTheOtherRelays(t *testing.T) {
	for _, second := range []string{"heard", "silent", "unreachable"} {
		t.Run(second, func(t *testing.T) {
			joinCall(t, func(jt *joinTest) {
				jt.reports(jt.member, "1", 30, 10, 20)
				jt.reports(jt.third(), "1", 30, 10, 20)
				jt.enters(relayA, relayB, relayC)
				first := jt.up(relayB)
				time.Sleep(200 * time.Millisecond)
				jt.accepts(first)
				time.Sleep(groupRelaySilence - time.Millisecond)
				jt.undialed("before the limit")
				time.Sleep(time.Millisecond)
				next := first
				if second == "unreachable" {
					jt.dialed(relayC).answer <- relayAnswer{err: fmt.Errorf("unreachable")}
					synctest.Wait()
				} else {
					next = jt.up(relayC)
					jt.isClosed(first, "the first relay's connection")
					jt.accepts(next)
				}
				if second == "heard" {
					jt.hears(next, iota32())
					jt.logged(`"relay_name":"relay `+relayC+`","after_ms":0`, 1)
					jt.logged("arrives over any relay", 0)
					jt.kinds()
					jt.stays(next, relayA, relayB, relayC)
					if got := jt.kinds(); strings.Contains(got, "terminate") {
						t.Fatalf("sent %q", got)
					}
					return
				}
				if second == "silent" {
					time.Sleep(groupRelaySilence)
				}
				last := jt.up(relayA)
				jt.isClosed(next, "the connection before")
				jt.accepts(last)
				time.Sleep(groupRelaySilence)
				again := jt.up(relayB)
				jt.isClosed(last, "the last relay's connection")
				jt.accepts(again)
				jt.kinds()
				time.Sleep(time.Minute / 4)
				jt.undialed("all are silent")
				jt.logged(`"relay_name":"relay `+relayB+`","message":"nothing of the others arrives over any relay, staying at this one"`, 1)
				jt.quiet("all are silent")
			})
		})
	}
}

// A call that rang here is not left for silence: the media ends up on the elected relay again.
func TestSilentAnswerEndsUpOnTheElectedRelay(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		it.ring()
		it.answer()
		it.sends("the answer", "accept")
		jt := &joinTest{inviteTest: it, tx: 5}
		jt.enters(relayA, relayB)
		jt.reports(jt.member, "1", 30, 10)
		jt.reports(jt.third(), "1", 30, 10)
		for _, host := range []string{relayB, relayA, relayB} {
			ch := jt.up(host)
			time.Sleep(200 * time.Millisecond)
			jt.accepts(ch)
			time.Sleep(groupRelaySilence)
		}
		time.Sleep(time.Minute / 4)
		jt.undialed("after all")
		jt.quiet("an answered call")
	})
}

// A call we placed starts on the first relay, without waiting.
func TestNoElectionInACallWePlace(t *testing.T) {
	joinCall(t, func(jt *joinTest) {
		jt.entry().direction = CallDirectionOutgoing
		jt.enters(relayA, relayB)
		jt.undialedExcept(relayA)
	})
}

func (jt *joinTest) undialedExcept(host string) {
	jt.Helper()
	synctest.Wait()
	if len(jt.dials[host]) != 1 {
		jt.Fatalf("%s is not dialled at once", host)
	}
	jt.up(host)
}
