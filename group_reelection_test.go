package meowcaller

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// electionTest is a joined group call in which the others talk all the time.
type electionTest struct {
	*joinTest
	voices map[types.JID]*participantVoice
	relay  int // transaction
}

func electionCall(t *testing.T, fn func(et *electionTest)) {
	joinCall(t, func(jt *joinTest) {
		fn(&electionTest{joinTest: jt, voices: map[types.JID]*participantVoice{}, relay: 1})
	})
}

// talk has a member send over ch every 500 ms until the relay is closed or the function called.
func (et *electionTest) talk(ch *fakeRelayChannel, from types.JID) (stop func()) {
	voice := et.voices[from]
	if voice == nil {
		voice = newParticipantVoice(et.T, iota32(), et.self, from, 440)
		keys, err := srtp.DeriveE2eKeysFromRaw(iota32(), rtp.FormatE2ESrtpParticipantID(from.String()))
		if err != nil {
			et.Fatal(err)
		}
		voice.pipe.installSendKeys(keys)
		et.voices[from] = voice
	}
	end, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		for {
			select {
			case ch.toUs <- voice.packet(et.T):
			case <-ch.closed:
				return
			case <-end:
				return
			}
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ch.closed:
				return
			case <-end:
				return
			}
		}
	}()
	return func() { close(end); <-ended; synctest.Wait() }
}

// begins has the media run on host, with both others or only the first member there, who talk.
func (et *electionTest) begins(host string, both bool) (ch *fakeRelayChannel, stop func()) {
	et.Helper()
	et.changes(both, host)
	ch = et.up(host)
	time.Sleep(200 * time.Millisecond)
	et.accepts(ch)
	stops := []func(){et.talk(ch, et.member)}
	if both {
		stops = append(stops, et.talk(ch, et.third()))
	}
	time.Sleep(5 * time.Second)
	et.undialed("before the change")
	return ch, func() {
		for _, stop := range stops {
			stop()
		}
	}
}

// changes is a roster with a new relay transaction, its key and these relays.
func (et *electionTest) changes(both bool, hosts ...string) {
	et.Helper()
	et.tx++
	et.relay++
	tx := string(rune('0' + et.tx))
	info := et.rosterNode(tx, true, false)
	if both {
		info = et.crowd(tx, true)
	}
	et.update(info, relaysAt(string(rune('0'+et.relay)), hosts...))
	et.memberKey(uint32(et.tx))
	synctest.Wait()
}

// says is a member's latency to one relay, as WhatsApp Web sends them.
func (et *electionTest) says(from types.JID, host string, ms uint32) {
	et.Helper()
	te := waBinary.Node{Tag: "te", Attrs: waBinary.Attrs{"latency": latencyText(ms), "relay_name": "relay " + host}, Content: []byte{9, 9, 9, 9, 1, 1}}
	et.latency(from, string(rune('0'+et.relay)), te)
}

func (et *electionTest) open(ch *fakeRelayChannel, what string) {
	et.Helper()
	synctest.Wait()
	select {
	case <-ch.closed:
		et.Fatalf("%s: the relay was left", what)
	default:
	}
}

// arrives waits for a member's voice over ch.
func (et *electionTest) arrives(ch *fakeRelayChannel, from types.JID) (stop func()) {
	et.Helper()
	heard := make(chan struct{}, 1024)
	et.call.OnParticipantAudio(func(f ParticipantAudioFrame) {
		if f.Device == from {
			select {
			case heard <- struct{}{}:
			default:
			}
		}
	})
	stop = et.talk(ch, from)
	select {
	case <-heard:
	case <-time.After(2 * time.Second):
		et.Fatalf("%v is not heard:\n%s", from, et.logs)
	}
	return stop
}

// Seen live, five times in one call: the phone leaves and comes back, and each time
// the reports have another relay win than the one that Web goes on sending over. Moving there
// ended that for good.
func TestStayWhereSomebodyIsHeard(t *testing.T) {
	for _, at := range []string{relayA, relayB} { // listed after the change, or not
		electionCall(t, func(et *electionTest) {
			web, phone := et.member, et.third()
			et.changes(true, at)
			ch := et.up(at)
			et.accepts(ch)
			et.talk(ch, web)
			for range 3 {
				gone := et.talk(ch, phone)
				time.Sleep(5 * time.Second)
				for range len(et.dials[at]) {
					et.up(at) // the uplink, as the phone came after us
				}
				et.changes(false, relayA, relayC, relayD)
				gone()
				for i, host := range []string{relayA, relayC, relayD} {
					et.says(web, host, []uint32{274, 293, 23}[i])
				}
				time.Sleep(20 * time.Second)
				et.undialed("Web is heard")
				et.open(ch, "after the leave")
				et.changes(true, relayA, relayC, relayD)
				for _, from := range []types.JID{web, phone} {
					et.says(from, relayA, 170)
					et.says(from, relayC, 35)
					et.says(from, relayD, 172)
				}
			}
			et.open(ch, "after the return")
			et.logged("group's relay cannot", 0)
			et.logged("the group call's relay moved", 0)
			if !strings.Contains(et.logs.String(), `"by_pid":{"2":2,"3":2},"message":"packets of the members in the last second"`) {
				t.Errorf("no count of both members:\n%s", et.logs)
			}
		})
	}
}

// Seen live: 1.6 s after the second member came, the media of both went on over our new
// connection. The relay was left as silent, and nothing of them came anywhere any more.
func TestHeardOverTheUplink(t *testing.T) {
	electionCall(t, func(et *electionTest) {
		first, stop := et.begins(relayA, false)
		et.changes(true, relayA, relayC, relayD)
		stopB := et.talk(first, et.third())
		time.Sleep(1200 * time.Millisecond)
		uplink := et.up(relayA)
		stop()
		stopB()
		for _, from := range []types.JID{et.member, et.third()} {
			et.arrives(uplink, from)
			for i, host := range []string{relayA, relayC, relayD} {
				et.says(from, host, uint32(150+10*i))
			}
		}
		time.Sleep(20 * time.Second)
		et.undialed("they are heard over the uplink")
		et.open(uplink, "heard over it")
		et.logged("nothing of the others arrives", 0)
	})
}

// The others leave the relay we are at, at once or some time after the roster: silence has us
// follow to the one with the lowest sum of what was reported by then.
func TestSilenceElects(t *testing.T) {
	for _, tc := range []struct {
		name, at, want string
		after          time.Duration // they go on sending
		reports        []string
	}{
		{"not listed", relayB, relayC, 0, []string{relayA, relayC, relayD}},
		{"listed", relayA, relayC, 0, []string{relayA, relayC, relayD}},
		{"just after the roster", relayA, relayC, time.Second, []string{relayA, relayC, relayD}},
		{"not listed, later", relayB, relayC, 30 * time.Second, []string{relayA, relayC, relayD}},
		{"one report", relayB, relayD, 0, []string{relayD}},
		{"no report", relayB, relayA, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			electionCall(t, func(et *electionTest) {
				old, stop := et.begins(tc.at, false)
				et.changes(false, relayA, relayC, relayD)
				for _, host := range tc.reports {
					et.says(et.member, host, map[string]uint32{relayA: 30, relayC: 10, relayD: 20}[host])
				}
				time.Sleep(tc.after)
				stop()
				time.Sleep(groupRelaySilence - 600*time.Millisecond)
				et.undialed("before the limit")
				et.open(old, "before the limit")
				time.Sleep(600 * time.Millisecond)
				now := et.up(tc.want)
				et.isClosed(old, "the old relay")
				et.accepts(now)
				et.arrives(now, et.member)
				et.logged(`"trigger":"silence","transaction_id":3`, 1)
				time.Sleep(10 * time.Second)
				et.undialed("they are heard")
			})
		})
	}
}

func TestHangupDuringAnElection(t *testing.T) {
	electionCall(t, func(et *electionTest) {
		old, _ := et.begins(relayB, true)
		et.kinds()
		et.changes(true, relayA, relayC)
		time.Sleep(time.Second)
		et.kinds()
		_ = et.call.Hangup()
		et.sends("the hangup", "terminate")
		et.isClosed(old, "the relay")
		time.Sleep(time.Minute)
		et.undialed("after the hangup")
		et.logged(`"transaction_id":3,"sums_ms"`, 0)
	})
}

// The second roster comes while the first one's winner is dialled: its election counts.
func TestTwoRosterChangesInARow(t *testing.T) {
	electionCall(t, func(et *electionTest) {
		old, stop := et.begins(relayB, true)
		et.changes(false, relayA, relayC)
		et.says(et.member, relayA, 5)
		et.says(et.member, relayC, 50)
		stop()
		time.Sleep(groupRelaySilence)
		stale := et.dialed(relayA)
		et.changes(true, relayA, relayC)
		for _, from := range []types.JID{et.member, et.third()} {
			et.says(from, relayA, 60)
			et.says(from, relayC, 20)
		}
		ch := newFakeRelayChannel()
		stale.answer <- relayAnswer{ch: ch}
		synctest.Wait()
		et.isClosed(old, "the relay before")
		time.Sleep(groupRelaySilence)
		now := et.up(relayC)
		et.isClosed(ch, "the silent winner of the first")
		et.accepts(now)
		et.arrives(now, et.member)
		et.arrives(now, et.third())
		time.Sleep(5 * time.Second)
		et.undialed("later")
	})
}

// Nothing arrives after a change, moved or not: the other relays are tried once each, the
// elected one is where it ends, and the call is not left.
func TestSilenceAfterAChange(t *testing.T) {
	for _, tc := range []struct {
		at    string
		order []string
	}{
		{relayB, []string{"", relayC, relayD, relayA, relayC}},
		{relayC, []string{"", relayD, relayA, relayC}},
	} {
		electionCall(t, func(et *electionTest) {
			ch, stop := et.begins(tc.at, true)
			et.kinds()
			et.changes(true, relayA, relayC, relayD)
			stop()
			time.Sleep(10 * time.Millisecond)
			for _, from := range []types.JID{et.member, et.third()} {
				et.says(from, relayA, 30)
				et.says(from, relayC, 10)
				et.says(from, relayD, 20)
			}
			for _, host := range tc.order {
				if host != "" {
					synctest.Wait()
					if len(et.dials[host]) == 0 {
						t.Fatalf("%s is not dialled:\n%s", host, et.logs)
					}
					next := et.up(host)
					et.isClosed(ch, "the relay before "+host)
					ch = next
					et.accepts(ch)
				}
				time.Sleep(groupRelaySilence - 20*time.Millisecond)
				et.undialed("before the limit")
				time.Sleep(30 * time.Millisecond)
			}
			time.Sleep(3 * time.Second)
			for host, dials := range et.dials {
				if host != relayC && len(dials) > 0 { // that is the uplink, for who was not heard
					t.Fatalf("after all: %s is dialled", host)
				}
			}
			if got := et.kinds(); strings.Contains(got, "terminate") {
				t.Fatalf("sent %q", got)
			}
			et.open(ch, "after all")
		})
	}
}

// A report that comes after the election moves the media only if nobody was heard since.
func TestLateReport(t *testing.T) {
	for _, silent := range []bool{false, true} {
		electionCall(t, func(et *electionTest) {
			et.changes(true, relayA, relayC)
			et.says(et.member, relayA, 100)
			time.Sleep(groupElectionWait)
			now := et.up(relayA)
			et.accepts(now)
			if !silent {
				et.arrives(now, et.member)
			}
			time.Sleep(groupRelaySilence / 2)
			et.says(et.member, relayC, 10)
			et.logged(`"would_win":"relay `+relayC+`"`, 1)
			if silent {
				c := et.up(relayC)
				et.isClosed(now, "the relay before")
				et.accepts(c)
				et.arrives(c, et.member)
				return
			}
			time.Sleep(10 * time.Second)
			et.undialed("somebody is heard")
			et.open(now, "somebody is heard")
		})
	}
}

// In a call we place every member that comes is an election, not held up for longer than at a join.
func TestElectionInACallWePlace(t *testing.T) {
	electionCall(t, func(et *electionTest) {
		et.entry().direction = CallDirectionOutgoing
		et.changes(false, relayA)
		first := et.up(relayA)
		et.accepts(first)
		et.changes(false, relayA, relayC)
		et.says(et.member, relayA, 20)
		time.Sleep(groupElectionWait - 10*time.Millisecond)
		et.undialed("before the limit")
		et.says(et.member, relayC, 10)
		second := et.up(relayC)
		et.isClosed(first, "the first relay")
		et.accepts(second)
		et.arrives(second, et.member)
		et.logged(`"trigger":"roster"`, 1)
		if strings.Contains(et.kinds(), "relaylatency") {
			t.Fatal("we echo latencies in a call we placed")
		}
	})
}

// What a member sends about a relay: 0 counts, what is not readable does not, and a relay reached
// before is not lost by an "unreachable".
func TestRelayReportValues(t *testing.T) {
	electionCall(t, func(et *electionTest) {
		et.changes(false, relayA, relayC)
		et.up(relayA)
		te := func(text, host string) waBinary.Node {
			return waBinary.Node{Tag: "te", Attrs: waBinary.Attrs{"latency": text, "relay_name": "relay " + host}, Content: []byte{9, 9, 9, 9, 1, 1}}
		}
		et.latency(et.member, "2", te("rubbish", relayA), te(latencyText(0), relayC), te(latencyText(relayUnreachable), relayD))
		et.latency(et.member, "2", te(latencyText(relayUnreachable), relayC), te(latencyText(7), relayD))
		et.eng.mu.Lock()
		defer et.eng.mu.Unlock()
		got := et.eng.calls["CID"].relayReports.reports[2][rtp.FormatE2ESrtpParticipantID(et.member.String())]
		if len(got) != 2 || got["relay "+relayC] != 0 || got["relay "+relayD] != 7 {
			t.Errorf("noted %v", got)
		}
	})
}
