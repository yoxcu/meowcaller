package meowcaller

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// These tests run a group call that others started from its offer on, in virtual time:
// the real signaling and media loop, with a recorder for our stanzas, the relays of
// relay_move_test.go and an encryption without Signal sessions.

type inviteTest struct {
	*moveTest
	logs   *testLog
	offers []*Call         // what OnIncomingCall got
	sent   []waBinary.Node // our stanzas, in order
	refuse string          // sending a stanza of this kind fails
	keys   map[types.JID][]byte
	broken map[types.JID]bool // devices that cannot be keyed
	hangs  map[types.JID]bool // devices whose encryption waits for its deadline
	slow   map[types.JID]bool // devices whose encryption takes a second
}

// inviteCall runs fn in a bubble, with an engine that has no call yet.
func inviteCall(t *testing.T, fn func(it *inviteTest)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		it := &inviteTest{moveTest: newMoveTest(t), logs: &testLog{}, keys: map[types.JID][]byte{},
			broken: map[types.JID]bool{}, hangs: map[types.JID]bool{}, slow: map[types.JID]bool{}}
		eng := it.eng
		delete(eng.calls, "CID")
		eng.c.log = zerolog.New(it.logs).Level(zerolog.DebugLevel)
		eng.c.wa = &whatsmeow.Client{Store: &store.Device{LID: it.self, Account: &waAdv.ADVSignedDeviceIdentity{Details: []byte("identity")}}}
		eng.c.ownGroupJIDs = func() []types.JID { return []types.JID{it.self} }
		eng.sendCallNode = func(ctx context.Context, node waBinary.Node) error {
			if ctx.Err() != nil { // as whatsmeow's socket
				return ctx.Err()
			}
			if kind := node.GetChildren()[0].Tag; kind == it.refuse {
				return errors.New("refused by the test")
			}
			eng.mu.Lock()
			defer eng.mu.Unlock()
			it.sent = append(it.sent, node)
			return nil
		}
		eng.encryptCallKey = func(ctx context.Context, device types.JID, key []byte) ([]byte, string, bool, error) {
			if it.hangs[device] {
				<-ctx.Done()
				return nil, "", false, ctx.Err()
			}
			if it.slow[device] {
				time.Sleep(time.Second)
			}
			if it.broken[device] {
				return nil, "", false, errors.New("no session")
			}
			eng.mu.Lock()
			defer eng.mu.Unlock()
			it.keys[device] = bytes.Clone(key)
			return []byte("ciphertext"), "pkmsg", true, nil
		}
		eng.c.OnIncomingCall(func(c *Call) {
			it.offers = append(it.offers, c)
			it.call = c
			c.OnEnd(func(reason string) { it.ended <- reason })
		})
		fn(it)
	})
}

// kinds are the stanzas we sent since the last time, by tag.
func (it *inviteTest) kinds() string {
	synctest.Wait()
	it.eng.mu.Lock()
	defer it.eng.mu.Unlock()
	var out []string
	for _, n := range it.sent {
		out = append(out, n.GetChildren()[0].Tag)
	}
	it.sent = nil
	return strings.Join(out, " ")
}

func (it *inviteTest) sends(what, want string) {
	it.Helper()
	if got := it.kinds(); got != want {
		it.Fatalf("%s: sent %q, want %q", what, got, want)
	}
}

// endReason is how the call ended meanwhile, "" if it goes on.
func (it *inviteTest) endReason() string {
	synctest.Wait()
	select {
	case r := <-it.ended:
		return r
	default:
		return ""
	}
}

func (it *inviteTest) entry() *engineCall { return it.eng.lookup("CID") }

// rosterNode is a <group_info> at transaction tx: us invited, or connected with PID 1
// once in, and the member connected with PID 2.
func (it *inviteTest) rosterNode(tx string, in, rekey bool) waBinary.Node {
	info := waBinary.Attrs{"call-id": "CID", "call-creator": it.member, "transaction-id": tx, "connected-limit": "32", "media": "audio"}
	if rekey {
		info["rekey"] = "1"
	}
	user := func(jid types.JID, state, pid string) waBinary.Node {
		device := waBinary.Attrs{"jid": jid}
		if pid != "" {
			device["pid"] = pid
		}
		return waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid.ToNonAD(), "state": state},
			Content: []waBinary.Node{{Tag: "device", Attrs: device}}}
	}
	us := user(it.self, "outgoing", "")
	if in {
		us = user(it.self, "connected", "1")
	}
	return waBinary.Node{Tag: "group_info", Attrs: info, Content: []waBinary.Node{us, user(it.member, "connected", "2")}}
}

// inviteRelay is a <relay> on host whose key names it; tx "" leaves its transaction out.
func inviteRelay(host, key, tx string) waBinary.Node {
	attrs := waBinary.Attrs{"uuid": "u", "participant_uuid": "p"}
	if tx != "" {
		attrs["transaction-id"] = tx
	}
	ip := []byte{192, 0, 2, host[len(host)-1] - '0', 3478 >> 8, 3478 & 0xff}
	return waBinary.Node{Tag: "relay", Attrs: attrs, Content: []waBinary.Node{
		{Tag: "key", Content: []byte(key)}, {Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte("token " + key)},
		{Tag: "te2", Attrs: waBinary.Attrs{"relay_name": "relay " + host, "token_id": "0", "auth_token_id": "1"}, Content: ip},
	}}
}

// offer delivers the call's offer with attrs and children.
func (it *inviteTest) offer(attrs waBinary.Attrs, children ...waBinary.Node) {
	data := &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "CID", "call-creator": it.member}, Content: children}
	for k, v := range attrs {
		data.Attrs[k] = v
	}
	it.eng.onOffer(&events.CallOffer{BasicCallMeta: types.BasicCallMeta{From: types.NewJID("CID", "call"),
		CallCreator: it.member, CallID: "CID"}, Data: data})
}

// ring delivers an ordinary offer and takes the preaccept.
func (it *inviteTest) ring(children ...waBinary.Node) {
	it.Helper()
	it.offer(nil, append([]waBinary.Node{it.rosterNode("1", false, false)}, children...)...)
	if len(it.offers) == 0 || it.call.State() != CallPhaseRinging {
		it.Fatalf("the offer does not ring:\n%s", it.logs)
	}
	it.sends("the offer", "preaccept")
}

func (it *inviteTest) answer() {
	it.Helper()
	if err := it.call.Answer(); err != nil {
		it.Fatal(err)
	}
}

// update delivers a group_update.
func (it *inviteTest) update(children ...waBinary.Node) {
	it.eng.onUnknownCallEvent(&waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{"from": types.NewJID("CID", "call"), "id": "U", "t": "1"},
		Content: []waBinary.Node{{Tag: "group_update", Attrs: waBinary.Attrs{"call-id": "CID", "call-creator": it.member}, Content: children}}})
}

// memberKey is the member's enc_rekey, decrypted.
func (it *inviteTest) memberKey(tx uint32) {
	it.Helper()
	if err := it.eng.installGroupEpoch("CID", tx, iota32(), "member"); err != nil {
		it.Fatal(err)
	}
}

// hears checks that the member's voice, encrypted with key, comes through ch.
func (it *inviteTest) hears(ch *fakeRelayChannel, key []byte) {
	it.Helper()
	heard := make(chan ParticipantAudioFrame, 8)
	it.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f })
	voice := newParticipantVoice(it.T, iota32(), it.self, it.member, 440)
	keys, err := srtp.DeriveE2eKeysFromRaw(key, rtp.FormatE2ESrtpParticipantID(it.member.String()))
	if err != nil {
		it.Fatal(err)
	}
	voice.pipe.installSendKeys(keys)
	ch.toUs <- voice.packet(it.T)
	select {
	case f := <-heard:
		if f.Device != it.member {
			it.Fatalf("heard %v", f.Device)
		}
	case <-time.After(time.Second):
		it.Fatalf("the member is not heard:\n%s", it.logs)
	}
}

// The whole answer, in the orders the relay and the key can come: the accept goes out at
// once, the relay is told who is there, and the member is heard.
func TestGroupInviteAnswered(t *testing.T) {
	relayOf := func(host string) waBinary.Node { return inviteRelay(host, "key of "+host, "1") }
	for i, tc := range []struct {
		name string
		run  func(it *inviteTest) (host string, key []byte)
	}{
		{"relay in the offer, key after the accept", func(it *inviteTest) (string, []byte) {
			it.ring(relayOf(relayA))
			it.answer()
			it.sends("the answer", "accept")
			it.update(it.rosterNode("2", true, false))
			it.memberKey(2)
			return relayA, iota32()
		}},
		{"relay and key after the accept", func(it *inviteTest) (string, []byte) {
			it.ring()
			it.answer()
			it.sends("the answer", "accept")
			it.update(it.rosterNode("2", true, false), relayOf(relayB))
			it.memberKey(2)
			return relayB, iota32()
		}},
		{"key while it rang", func(it *inviteTest) (string, []byte) {
			it.ring()
			it.memberKey(1)
			it.answer()
			it.sends("the answer", "accept")
			it.update(it.rosterNode("2", true, false), relayOf(relayA))
			return relayA, iota32()
		}},
		{"we make the key", func(it *inviteTest) (string, []byte) {
			it.ring()
			it.answer()
			it.sends("the answer", "accept")
			it.update(it.rosterNode("2", true, true), relayOf(relayA))
			it.sends("the rekey request", "enc_rekey")
			return relayA, it.keys[it.member]
		}},
		{"asked while it rang and again after the accept", func(it *inviteTest) (string, []byte) {
			it.ring()
			it.update(it.rosterNode("2", false, true), relayOf(relayA))
			it.sends("the request while it rings", "")
			it.answer()
			it.sends("the answer", "accept") // that roster does not have us in the call
			it.update(it.rosterNode("3", true, true))
			it.sends("the rekey request", "enc_rekey")
			return relayA, it.keys[it.member]
		}},
		{"asked as a member before the accept is through", func(it *inviteTest) (string, []byte) {
			it.ring()
			it.update(it.rosterNode("2", true, true), relayOf(relayA))
			it.sends("the request while it rings", "")
			it.answer()
			it.sends("the answer", "accept enc_rekey")
			return relayA, it.keys[it.member]
		}},
		{"asked in the accept's ack", func(it *inviteTest) (string, []byte) {
			it.ring()
			it.answer()
			it.sends("the answer", "accept")
			it.eng.onCallAck(&waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "type": "accept"},
				Content: []waBinary.Node{it.rosterNode("2", true, true), relayOf(relayA)}})
			it.sends("the rekey request", "enc_rekey")
			return relayA, it.keys[it.member]
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inviteCall(t, func(it *inviteTest) {
				host, key := tc.run(it)
				ch := it.up(host)
				ch.allocateFor(it.T, "token key of "+host, 2)
				it.hears(ch, key)
				if i == 0 { // past the limit for calls without media; its media is real work
					time.Sleep(groupMediaLimit)
				}
				if r := it.endReason(); r != "" || it.call.State() != CallPhaseActive {
					t.Fatalf("ended %q, phase %d", r, it.call.State())
				}
			})
		})
	}
}

// What the offer says about the relay is a stopgap: the first one an ack or a group_update
// brings replaces it, also at the same transaction and in the running media.
func TestGroupInviteRelayOfTheOffer(t *testing.T) {
	for _, tc := range []struct {
		name            string
		offerTx, lateTx string
	}{{"the same transaction", "1", "1"}, {"none", "", ""}, {"an older one", "5", "2"}} {
		t.Run(tc.name, func(t *testing.T) {
			inviteCall(t, func(it *inviteTest) {
				it.ring(inviteRelay(relayA, "offered", tc.offerTx))
				it.memberKey(1)
				it.answer()
				ch := it.up(relayA)
				ch.allocateFor(it.T, "token offered", 2)
				it.update(it.rosterNode("1", false, false), inviteRelay(relayA, "after the accept", tc.lateTx))
				ch.allocateFor(it.T, "token after the accept", 2)
				// Another offer does not bring the stopgap back.
				it.offer(nil, it.rosterNode("3", true, false), inviteRelay(relayA, "offered", "9"))
				if got := string(it.entry().groupUpdate.Relay.Key); got != "after the accept" {
					t.Fatalf("the call's relay is the %q one", got)
				}
				var relays []GroupStep
				for _, s := range it.call.GroupSteps() {
					if s.Kind == GroupStepRelay {
						relays = append(relays, s)
					}
				}
				if len(relays) != 3 || relays[0].Source != "offer" || relays[1].Source != "group_update" || relays[1].Repeat {
					t.Fatalf("relay steps %+v", relays)
				}
			})
		})
	}
}

// A relay in the offer that cannot be read is no relay; the call rings all the same.
func TestGroupInviteUnreadableRelay(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		it.ring(waBinary.Node{Tag: "relay", Attrs: waBinary.Attrs{"uuid": "u"}})
		if it.entry().groupUpdate.Relay != nil || !strings.Contains(it.logs.String(), "the group offer's relay is unreadable") {
			t.Fatalf("relay %+v, log:\n%s", it.entry().groupUpdate.Relay, it.logs)
		}
	})
}

// An ended-shaped offer rings nobody. It ends the group call that still rings here, not
// one we answered and no 1:1 call; its roster need not be complete.
func TestGroupInviteEndedOffer(t *testing.T) {
	ended := waBinary.Attrs{"is_call_ended": "1", "terminate_reason": "accepted_elsewhere"}
	partial := waBinary.Node{Tag: "group_info"}
	inviteCall(t, func(it *inviteTest) {
		it.offer(ended, partial)
		if it.sends("an ended offer", ""); len(it.offers) != 0 || it.entry() != nil {
			t.Fatal("an ended offer made a call")
		}
		it.ring()
		it.offer(ended, partial)
		if r := it.endReason(); r != "accepted_elsewhere" || it.entry() != nil {
			t.Fatalf("the ringing call: end %q", r)
		}
		it.sends("the end", "")

		it.ring()
		it.answer()
		it.sends("the answer", "accept")
		it.offer(ended, partial)
		if r := it.endReason(); r != "" {
			t.Fatalf("the answered call ended: %q", r)
		}
		it.eng.finishCall("CID", "over")
		it.endReason()

		direct := &Call{eng: it.eng, id: "CID", phase: CallPhaseRinging}
		it.eng.calls["CID"] = &engineCall{call: direct, direction: CallDirectionIncoming}
		it.offer(ended)
		if direct.State() != CallPhaseRinging {
			t.Fatal("an ended-shaped offer ended a 1:1 call")
		}
	})
}

// A repeated offer keeps the one call, ringing or answered, and takes its roster; a
// terminate still reaches its handle. Once the call ended here, the offer rings anew.
func TestGroupInviteRepeatedOffer(t *testing.T) {
	for _, answered := range []bool{false, true} {
		inviteCall(t, func(it *inviteTest) {
			it.ring()
			first := it.call
			if answered {
				it.answer()
				it.sends("the answer", "accept")
			}
			it.offer(nil, it.rosterNode("4", answered, false))
			it.sends("the repeat", "")
			if st, _ := first.GroupState(); len(it.offers) != 1 || st.TransactionID != 4 {
				t.Fatalf("answered %v: %d calls, roster %d", answered, len(it.offers), st.TransactionID)
			}
			it.eng.onTerminate("CID", "group_call_ended")
			if r := it.endReason(); r != "group_call_ended" || first.State() != CallPhaseEnded {
				t.Fatalf("answered %v: the terminate gave %q", answered, r)
			}
			it.ring()
			if len(it.offers) != 2 || it.call == first {
				t.Fatalf("answered %v: the offer after the end did not ring", answered)
			}
			if !answered && !it.call.EndLocally("nobody joined") {
				t.Fatal("not ended locally")
			}
		})
	}
	inviteCall(t, func(it *inviteTest) {
		it.refuse = "preaccept"
		it.offer(nil, it.rosterNode("1", false, false))
		if len(it.offers) != 0 || it.entry() != nil {
			t.Fatal("a call without its preaccept was kept")
		}
		it.refuse = ""
		it.ring()
	})
}

// An offer that lists us as only invited rings nobody and leaves nothing behind: it comes
// when we connect during a call, and after a ring that ended. The offer after it that calls
// us rings, without a relay of its own too [seen live]. A call that rings here goes on.
func TestGroupInviteOnlyInvited(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		invited := func(tx string) waBinary.Node {
			n := it.rosterNode(tx, false, false)
			n.Content.([]waBinary.Node)[0].Attrs["state"] = "invited"
			return n
		}
		ignored := func(when string, calls int) {
			t.Helper()
			it.offer(nil, invited("5"))
			it.sends(when, "")
			if len(it.offers) != calls || it.entry() != nil {
				t.Fatalf("%s: %d calls, entry %v", when, len(it.offers), it.entry())
			}
		}
		ignored("while connecting", 0)
		it.ring()
		it.offer(nil, invited("5"))
		it.sends("while it rings", "")
		if len(it.offers) != 1 || it.entry() == nil {
			t.Fatal("the ring was not kept")
		}
		it.eng.onTerminate("CID", "")
		it.endReason()
		ignored("after the ring", 1)
		it.ring()
		if len(it.offers) != 2 {
			t.Fatal("rung again, it did not ring")
		}
		it.call.EndLocally("done")
	})
}

// An accept that cannot be sent is an error, and the call is over.
func TestGroupInviteAcceptNotSent(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		it.ring()
		it.refuse = "accept"
		if err := it.call.Answer(); err == nil {
			t.Fatal("Answer reported no error")
		}
		if r := it.endReason(); r != "accept_failed" || it.entry() != nil {
			t.Fatalf("end %q", r)
		}
		time.Sleep(2 * groupMediaLimit)
		it.sends("the failed answer", "")
	})
}

// A call that ends while its accept goes out is not answered.
func TestGroupInviteEndsDuringTheAccept(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		it.ring()
		send := it.eng.sendCallNode
		it.eng.sendCallNode = func(ctx context.Context, n waBinary.Node) error {
			it.eng.onTerminate("CID", "group_call_ended")
			return send(ctx, n)
		}
		if err := it.call.Answer(); err == nil || it.call.State() != CallPhaseEnded {
			t.Fatalf("Answer gave %v, phase %d", err, it.call.State())
		}
	})
}

// An answered call whose media cannot start ends by itself, without key or relay after
// groupMediaLimit and at once when the relay cannot be used, and only that call.
func TestGroupInviteWithoutMedia(t *testing.T) {
	relay := inviteRelay(relayA, "k", "1")
	for _, tc := range []struct {
		name string
		run  func(it *inviteTest)
		want string
		in   time.Duration
	}{
		{"nothing comes", func(it *inviteTest) {}, "no_media", groupMediaLimit},
		{"no key", func(it *inviteTest) { it.update(it.rosterNode("2", true, false), relay) }, "no_media", groupMediaLimit},
		{"no relay", func(it *inviteTest) { it.memberKey(2) }, "no_media", groupMediaLimit},
		{"the relay is unreachable", func(it *inviteTest) {
			it.memberKey(2)
			it.update(it.rosterNode("2", true, false), relay)
			it.dialed(relayA).answer <- relayAnswer{err: errors.New("unreachable")}
		}, "media_lost", 0},
		{"the relay has no token", func(it *inviteTest) {
			bad := inviteRelay(relayA, "k", "1")
			bad.Content = slices.Delete(bad.Content.([]waBinary.Node), 1, 2)
			it.memberKey(2)
			it.update(it.rosterNode("2", true, false), bad)
			it.up(relayA)
		}, "media_lost", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inviteCall(t, func(it *inviteTest) {
				it.ring()
				it.answer()
				start := time.Now()
				tc.run(it)
				if tc.in > 0 {
					time.Sleep(tc.in - time.Millisecond)
					if r := it.endReason(); r != "" {
						t.Fatalf("ended with %q after %s", r, time.Since(start))
					}
					time.Sleep(time.Millisecond)
				}
				if r := it.endReason(); r != tc.want || it.entry() != nil {
					t.Fatalf("end %q after %s, want %q", r, time.Since(start), tc.want)
				}
				it.sends("the end", "accept terminate")
			})
		})
	}
	t.Run("ended and rung again", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			it.ring()
			it.answer()
			time.Sleep(groupMediaLimit / 2)
			it.eng.onTerminate("CID", "")
			it.endReason()
			it.kinds()
			it.ring()
			it.answer()
			time.Sleep(groupMediaLimit - time.Second)
			if r := it.endReason(); r != "" {
				t.Fatalf("the first call's limit ended the second: %q", r)
			}
			time.Sleep(time.Second)
			if r := it.endReason(); r != "no_media" {
				t.Fatalf("the second call: %q", r)
			}
		})
	})
	t.Run("a call we started", func(t *testing.T) {
		mt := newMoveTest(t)
		mt.roster(1, true, relayA)
		if err := mt.eng.installGroupEpoch("CID", 1, iota32(), GroupKeyOurs); err != nil {
			t.Fatal(err)
		}
		mt.dialed(relayA).answer <- relayAnswer{err: errors.New("unreachable")}
		if reason := <-mt.ended; reason != "media_lost" {
			t.Fatalf("ended: %q", reason)
		}
	})
}

// How a group call that others started ends here: leaving it, also by the media's end, is
// always told with one terminate; before our accept only a decline is told, with one reject.
func TestGroupInviteExit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave func(it *inviteTest)
		want  string // the stanza; none if empty
	}{
		{"hangup", func(it *inviteTest) { it.answer(); _ = it.call.Hangup() }, "terminate"},
		{"hangup while it rings", func(it *inviteTest) { _ = it.call.Hangup() }, ""},
		{"reject", func(it *inviteTest) { _ = it.call.Reject() }, "reject"},
		{"only here", func(it *inviteTest) { it.call.EndLocally("answered elsewhere") }, ""},
		{"no media", func(it *inviteTest) { it.answer(); time.Sleep(groupMediaLimit) }, "terminate"},
		{"lost relay", func(it *inviteTest) {
			it.memberKey(1)
			it.answer()
			it.update(it.rosterNode("2", true, false), inviteRelay(relayA, "k", "1"))
			ch := it.up(relayA)
			synctest.Wait()
			ch.Close()
		}, "terminate"},
	} {
		inviteCall(t, func(it *inviteTest) {
			it.ring()
			tc.leave(it)
			synctest.Wait()
			var exits []waBinary.Node
			it.eng.mu.Lock()
			for _, n := range it.sent {
				if n.GetChildren()[0].Tag != "accept" {
					exits = append(exits, n)
				}
			}
			it.sent = nil
			it.eng.mu.Unlock()
			if it.endReason() == "" {
				t.Fatalf("%s: the call goes on", tc.name)
			}
			if tc.want == "" {
				if len(exits) != 0 {
					t.Fatalf("%s: sent %v", tc.name, exits)
				}
			} else if len(exits) != 1 || exits[0].GetChildren()[0].Tag != tc.want || exits[0].Attrs["to"] != types.NewJID("CID", "call") ||
				tc.want == "reject" && exits[0].GetChildren()[0].Attrs["count"] != "0" {
				t.Fatalf("%s: sent %v, want one %s to the call", tc.name, exits, tc.want)
			}
			// The call is over: nothing more, whoever asks.
			_ = it.call.Hangup()
			_ = it.call.Reject()
			it.sends(tc.name+" twice", "")
		})
	}
}

// Every other call tells WhatsApp as before: a 1:1 call, a group
// call we started, a 1:1 call that became a group call.
func TestOtherCallsTellWhatsAppTheirEnd(t *testing.T) {
	for _, tc := range []struct {
		name string
		call engineCall
	}{
		{"1:1, incoming", engineCall{direction: CallDirectionIncoming, answered: true}},
		{"1:1, outgoing", engineCall{direction: CallDirectionOutgoing}},
		{"a group call we started", engineCall{direction: CallDirectionOutgoing, group: true}},
		{"a 1:1 call that became a group call", engineCall{direction: CallDirectionIncoming, group: true, answered: true}},
	} {
		for want, end := range map[string]func(*Call) error{"terminate": (*Call).Hangup, "reject": (*Call).Reject} {
			inviteCall(t, func(it *inviteTest) {
				m := tc.call
				m.call = &Call{eng: it.eng, id: "CID", phase: CallPhaseActive}
				m.from, m.creator = it.member, it.member
				it.eng.calls["CID"] = &m
				if err := end(m.call); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				it.sends(tc.name, want)
			})
		}
	}
}

// The server's refusal ends a call when it is the offer's; any other stanza's, also the
// accept's of a call that may run already, says nothing about the call, nor does an offer's once the call is active: it rang one person.
func TestCallAckError(t *testing.T) {
	for _, tc := range []struct {
		stanza string
		group  bool
		phase  CallPhase
		ends   bool
	}{
		{"offer", false, CallPhaseCalling, true}, {"offer", true, CallPhaseCalling, true},
		{"offer", true, CallPhaseConnecting, true}, {"offer", true, CallPhaseActive, false},
		{"", false, CallPhaseCalling, true}, {"", true, CallPhaseCalling, true},
		{"accept", false, CallPhaseCalling, false}, {"accept", true, CallPhaseCalling, false},
		{"preaccept", false, CallPhaseCalling, false}, {"enc_rekey", true, CallPhaseCalling, false},
		{"video", false, CallPhaseCalling, false}, {"relaylatency", false, CallPhaseCalling, false},
	} {
		eng, call := testEngineWithOutgoingCall()
		eng.calls["CID"].group = tc.group
		call.phase = tc.phase
		reason := ""
		call.OnEnd(func(r string) { reason = r })
		ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "error": "500"},
			Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"call-id": "CID"}}}}
		if tc.stanza != "" {
			ack.Attrs["type"] = tc.stanza
		}
		eng.onCallAck(ack)
		if ended := reason == "server:500"; ended != tc.ends || (eng.lookup("CID") == nil) != tc.ends {
			t.Errorf("%q refused, group %v, phase %v: ended %v (%q), want %v", tc.stanza, tc.group, tc.phase, ended, reason, tc.ends)
		}
	}
}

// Ringing a member of a call that others started again: one offer to their account with
// their devices and only who is connected in its roster, without a key or a relay. Nobody
// who is connected, unknown or us, nobody before the call runs, and nobody once they joined
// or we left while their devices were looked up.
func TestRingParticipant(t *testing.T) {
	third, unknown := mediaTestJID("333", 0), mediaTestJID("444", 0)
	inviteCall(t, func(it *inviteTest) {
		cache := reflect.ValueOf(it.eng.c.wa).Elem().FieldByName("userDevicesCache")
		cache = reflect.NewAt(cache.Type(), unsafe.Pointer(cache.UnsafeAddr())).Elem()
		cache.Set(reflect.MakeMap(cache.Type()))
		phone, companion := third, mediaTestJID("333", 5)
		for who, has := range map[types.JID][]types.JID{third: {phone, companion},
			it.member.ToNonAD(): {it.member}, unknown: {unknown}, it.self.ToNonAD(): {it.self}} {
			entry := reflect.New(cache.Type().Elem()).Elem()
			devices := entry.FieldByName("devices")
			reflect.NewAt(devices.Type(), unsafe.Pointer(devices.UnsafeAddr())).Elem().Set(reflect.ValueOf(has))
			cache.SetMapIndex(reflect.ValueOf(who), entry)
		}

		roster := func(tx, state string) waBinary.Node {
			n := it.rosterNode(tx, true, false)
			n.Content = append(n.Content.([]waBinary.Node), waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": third, "state": state}})
			return n
		}
		it.ring()
		it.answer()
		it.sends("the answer", "accept")
		it.update(roster("2", "invited"))
		it.kinds()
		if err := it.call.RingParticipant(it.Context(), third.String()); err == nil {
			it.Error("rung before the call runs")
		}
		it.call.setPhase(CallPhaseActive)
		for _, who := range []types.JID{it.member, unknown, it.self} {
			if err := it.call.RingParticipant(it.Context(), who.ToNonAD().String()); err == nil {
				it.Errorf("%s rung", who)
			}
		}
		it.sends("the refusals", "")

		if err := it.call.RingParticipant(it.Context(), third.String()); err != nil {
			it.Fatal(err)
		}
		synctest.Wait()
		if len(it.sent) != 1 || it.sent[0].Attrs["to"] != third {
			it.Fatalf("sent %v", it.sent)
		}
		offer := it.sent[0].GetChildren()[0]
		if offer.Tag != "offer" || offer.Attrs["call-id"] != "CID" || offer.Attrs["call-creator"] != it.member {
			it.Errorf("the offer %v", offer.Attrs)
		}
		if got := childTags(offer); got != "audio net destination group_info" {
			it.Errorf("its children %q", got)
		}
		destination, info := offer.GetChildByTag("destination"), offer.GetChildByTag("group_info")
		var to, in []any
		for _, n := range destination.GetChildren() {
			to = append(to, n.Attrs["jid"])
		}
		for _, n := range info.GetChildren() {
			in = append(in, n.Attrs["jid"], n.Attrs["state"])
		}
		if !slices.Equal(to, []any{phone, companion}) ||
			!slices.Equal(in, []any{it.self.ToNonAD(), "connected", it.member.ToNonAD(), "connected"}) {
			it.Errorf("to %v, roster %v", to, in)
		}
		if it.endReason() != "" {
			it.Error("the call ended")
		}

		it.kinds()
		lock := reflect.ValueOf(it.eng.c.wa).Elem().FieldByName("userDevicesCacheLock")
		lookup := (*sync.Mutex)(unsafe.Pointer(lock.UnsafeAddr()))
		for _, tc := range []struct {
			name, tx  string
			meanwhile func()
			want      string // the stanzas
		}{
			{"they joined", "3", func() { it.update(roster("4", "connected")) }, ""},
			{"we left", "5", func() { _ = it.call.Hangup() }, "terminate"},
		} {
			it.update(roster(tc.tx, "invited"))
			it.kinds()
			lookup.Lock()
			rung := make(chan error, 1)
			go func() { rung <- it.call.RingParticipant(it.Context(), third.String()) }()
			for stacks := make([]byte, 1<<20); !bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte("GetUserDevices")); {
				runtime.Gosched()
			}
			tc.meanwhile()
			lookup.Unlock()
			if err := <-rung; err == nil {
				it.Errorf("%s meanwhile: rung", tc.name)
			}
			it.sends(tc.name+" meanwhile", tc.want)
		}
	})
}

// childTags are n's children by tag.
func childTags(n waBinary.Node) string {
	var tags []string
	for _, c := range n.GetChildren() {
		tags = append(tags, c.Tag)
	}
	return strings.Join(tags, " ")
}

// A key of ours goes to every device that can be keyed, with our identity where the
// receiver needs it. A device that cannot goes without; if none can, there is no key, and
// the request can be answered again.
func TestGroupKeyFanout(t *testing.T) {
	third := mediaTestJID("333", 1)
	roster := func(it *inviteTest) waBinary.Node {
		n := it.rosterNode("2", true, true)
		n.Content = append(n.Content.([]waBinary.Node), waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": third.ToNonAD(), "state": "connected"},
			Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"jid": third, "pid": "3"}}}})
		return n
	}
	t.Run("one cannot be keyed", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			it.broken[it.member] = true
			it.ring()
			it.answer()
			it.kinds()
			it.update(roster(it))
			synctest.Wait()
			if len(it.sent) != 1 || it.sent[0].Attrs["to"] != third {
				t.Fatalf("sent %v, want the third's key", it.sent)
			}
			action := it.sent[0].GetChildren()[0]
			identity, ok := action.GetOptionalChildByTag("device-identity")
			if content, _ := identity.Content.([]byte); !ok || len(content) == 0 {
				t.Fatalf("no device identity in %v", action)
			}
			if m := it.entry(); !m.hasGroupEpoch || !bytes.Equal(m.groupRawEpoch, it.keys[third]) {
				t.Fatal("the key we sent is not ours")
			}
			if !strings.Contains(it.logs.String(), "group epoch for") {
				t.Errorf("the device without a key is not logged:\n%s", it.logs)
			}
		})
	})
	t.Run("nobody can be keyed", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			it.broken[it.member], it.broken[third] = true, true
			it.ring()
			it.answer()
			it.kinds()
			it.update(roster(it))
			if it.sends("the failed key", ""); it.entry().hasGroupEpoch {
				t.Fatal("a key that nobody has is in use")
			}
			it.broken = nil
			it.update(roster(it))
			it.sends("the repeated request", "enc_rekey enc_rekey")
		})
	})
	t.Run("the server does not answer", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			it.hangs[third] = true
			it.ring()
			it.update(roster(it))
			start := time.Now()
			it.answer()
			it.sends("the answer", "accept enc_rekey") // the member does not wait for the third
			if took := time.Since(start); took != 0 || !it.entry().hasGroupEpoch {
				t.Fatalf("the member's key took %s, in use %v", took, it.entry().hasGroupEpoch)
			}
			time.Sleep(groupRekeyTimeout)
			it.sends("the deadline", "")
			if !strings.Contains(it.logs.String(), "encrypt: context deadline exceeded") {
				t.Fatalf("the third's failure is not logged:\n%s", it.logs)
			}
		})
	})
	t.Run("the server does not answer for the first one", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			it.hangs[it.member] = true
			it.ring()
			it.update(roster(it))
			it.answer()
			it.sends("the answer", "accept enc_rekey")
			time.Sleep(groupRekeyTimeout)
		})
	})
	t.Run("the deadline is the encryption's alone", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			encrypt := it.eng.encryptCallKey
			it.eng.encryptCallKey = func(ctx context.Context, device types.JID, key []byte) ([]byte, string, bool, error) {
				<-ctx.Done() // ready in its last moment
				return encrypt(context.Background(), device, key)
			}
			it.ring()
			it.update(roster(it))
			it.answer()
			time.Sleep(groupRekeyTimeout)
			it.sends("the deadline", "accept enc_rekey enc_rekey")
		})
	})
	t.Run("the call ends meanwhile", func(t *testing.T) {
		inviteCall(t, func(it *inviteTest) {
			it.slow[it.member], it.slow[third] = true, true
			it.ring()
			it.update(roster(it))
			it.answer()
			synctest.Wait()
			it.eng.onTerminate("CID", "")
			time.Sleep(groupRekeyTimeout)
			it.sends("a key for an ended call", "accept")
		})
	})
}

// A member's key that is as new as the roster's request answers it: Answer makes none.
func TestGroupInviteKeyAnswersTheRequest(t *testing.T) {
	for _, tc := range []struct {
		key  uint32
		want string
	}{{1, "accept enc_rekey"}, {2, "accept"}, {3, "accept"}} {
		inviteCall(t, func(it *inviteTest) {
			it.ring()
			it.update(it.rosterNode("2", true, true))
			it.memberKey(tc.key)
			it.answer()
			it.sends("the answer", tc.want)
		})
	}
}

// A request for a key that the roster of the moment does not make, or not of this very
// device as a member, is not answered: our key would take the place of the members' own.
func TestGroupInviteKeysOnlyAsAMember(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(it *inviteTest)
		want string // after the accept
	}{
		{"asked while we only rang, superseded", func(it *inviteTest) {
			it.update(it.rosterNode("2", false, true))
			it.update(it.rosterNode("7", false, false))
			it.answer()
		}, ""},
		{"asked as a member, superseded", func(it *inviteTest) {
			it.update(it.rosterNode("2", true, true))
			it.update(it.rosterNode("7", true, false))
			it.answer()
		}, ""},
		{"a roster without us after the accept", func(it *inviteTest) {
			it.answer()
			it.update(it.rosterNode("2", false, true))
		}, ""},
		{"only our phone is in the call", func(it *inviteTest) {
			it.answer()
			phone := it.rosterNode("2", true, true)
			device := it.self
			device.Device++
			phone.Content.([]waBinary.Node)[0].Content.([]waBinary.Node)[0].Attrs["jid"] = device
			it.update(phone)
		}, ""},
		{"the request comes in a repeat of the roster", func(it *inviteTest) {
			it.update(it.rosterNode("2", true, false))
			it.update(it.rosterNode("2", true, true))
			it.answer()
		}, " enc_rekey"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inviteCall(t, func(it *inviteTest) {
				it.ring()
				tc.run(it)
				it.sends("the answer", "accept"+tc.want)
				if tc.want == "" {
					it.memberKey(2) // refused if there were one of ours
				}
			})
		})
	}
}

// A relay that cannot be reached does not end the call if the roster names another one by
// then: the offer's is only a stopgap. The same one again does.
func TestGroupInviteRelayReplacedDuringTheFirstDial(t *testing.T) {
	for _, host := range []string{relayB, relayA} {
		inviteCall(t, func(it *inviteTest) {
			it.ring(inviteRelay(relayA, "offered", "1"))
			it.memberKey(1)
			it.answer()
			first := it.dialed(relayA)
			it.update(it.rosterNode("2", true, false), inviteRelay(host, "real", "2"))
			first.answer <- relayAnswer{err: errors.New("unreachable")}
			if host == relayA {
				if r := it.endReason(); r != "media_lost" {
					t.Fatalf("the same relay: end %q", r)
				}
				return
			}
			ch := it.up(relayB)
			ch.allocateFor(t, "token real", 2)
			it.hears(ch, iota32())
		})
	}
}

// A group call takes no relay marked FNA while there is another, whoever started it; an
// incoming 1:1 call goes on taking the caller's.
func TestGroupInviteAvoidsFNA(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		fna := inviteRelay(relayB, "k", "1").Content.([]waBinary.Node)[2]
		fna.Attrs["is_fna"] = "1"
		relay := inviteRelay(relayA, "k", "1")
		relay.Content = append([]waBinary.Node{fna}, relay.Content.([]waBinary.Node)...)
		it.ring(relay)
		it.memberKey(1)
		it.answer()
		it.up(relayA)
	})
	rd := &relayData{endpoints: []relayEndpoint{{relayName: "plain", authTokenID: 1}, {relayName: "caller's", isFNA: true}}}
	if ep := getMediaRelayEndpoint(rd, true); ep.relayName != "caller's" {
		t.Errorf("an incoming 1:1 call takes %s", ep.relayName)
	}
}

// The steps say what came, when and from where; no credentials.
func TestGroupSteps(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		it.ring(inviteRelay(relayA, "secret", "1"))
		it.answer()
		it.update(it.rosterNode("2", true, true), inviteRelay(relayA, "secret", "1"))
		it.up(relayA)
		synctest.Wait()
		var got []string
		for _, s := range it.call.GroupSteps() {
			got = append(got, strings.TrimSpace(s.Kind+" "+s.Source))
			if s.Repeat != (s.Source == "group_update") {
				t.Errorf("%+v: repeat", s)
			}
		}
		if want := []string{"relay offer", "relay group_update", "key ours", "media"}; !slices.Equal(got, want) {
			t.Fatalf("steps %q, want %q", got, want)
		}
		if strings.Contains(it.logs.String(), "secret") {
			t.Errorf("a credential in the log:\n%s", it.logs)
		}
	})
}

// A video call is accepted as one whether or not we will show a camera, a voice call never.
func TestGroupInviteAcceptMedia(t *testing.T) {
	for _, video := range []bool{false, true} {
		inviteCall(t, func(it *inviteTest) {
			var children []waBinary.Node
			if video {
				children = append(children, waBinary.Node{Tag: "video"})
			}
			it.ring(children...)
			it.answer()
			synctest.Wait()
			accept := it.sent[len(it.sent)-1].GetChildren()[0]
			if _, got := accept.GetOptionalChildByTag("video"); accept.Tag != "accept" || got != video {
				t.Errorf("answered a call with video %t: <%s> with video %t", video, accept.Tag, got)
			}
			if it.call.IsVideo() != video {
				t.Errorf("the call's video is %t, want %t", it.call.IsVideo(), video)
			}
		})
	}
}

// testLog is a log that can be read while the call goes on writing it.
type testLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *testLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *testLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}
