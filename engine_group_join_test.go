package meowcaller

import (
	"context"
	"errors"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// lobbyAck is the server's answer to the lobby query: rosterNode's roster for media, the
// member in state.
func (it *inviteTest) lobbyAck(media, state string) *waBinary.Node {
	info := it.rosterNode("5", false, false)
	info.Attrs["media"] = media
	users := info.Content.([]waBinary.Node)
	users[0].Attrs["state"] = "invited"
	users[1].Attrs["state"] = state
	return &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "type": "lobby"}, Content: []waBinary.Node{info}}
}

// lobby has the lobby query answered with answer (nil: it never comes) or fail, and returns
// where the queries sent are collected.
func (it *inviteTest) lobby(answer *waBinary.Node, fail error) *[]waBinary.Node {
	queries := new([]waBinary.Node)
	it.eng.requestCallNode = func(ctx context.Context, n waBinary.Node, id string) (*waBinary.Node, error) {
		if n.Attrs["id"] != id {
			it.Errorf("the query's ID is %v, the awaited one %s", n.Attrs["id"], id)
		}
		*queries = append(*queries, n)
		if answer == nil && fail == nil {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return answer, fail
	}
	return queries
}

// join runs JoinGroupCall with that lobby and returns the queries sent.
func (it *inviteTest) join(answer *waBinary.Node, fail error) ([]waBinary.Node, error) {
	queries := it.lobby(answer, fail)
	call, err := it.eng.c.JoinGroupCall(it.Context(), "CID", it.member)
	if call != nil {
		it.call = call
		call.OnEnd(func(reason string) { it.ended <- reason })
	}
	return *queries, err
}

// Going into a call that runs: one lobby query, one accept and no preaccept, nobody rings;
// the lobby's roster is not the call's, and the update after the accept starts the media.
// Leaving sends one terminate.
func TestJoinGroupCall(t *testing.T) {
	for _, media := range []string{"audio", "video"} {
		t.Run(media, func(t *testing.T) {
			inviteCall(t, func(it *inviteTest) {
				queries, err := it.join(it.lobbyAck(media, "connected"), nil)
				if err != nil {
					t.Fatal(err)
				}
				if len(queries) != 1 || queries[0].Attrs["to"] != types.NewJID("CID", "call") {
					t.Fatalf("queries %v", queries)
				}
				lobby := queries[0].GetChildren()[0]
				if lobby.Tag != "lobby" || lobby.Attrs["call-id"] != "CID" || lobby.Attrs["call-creator"] != it.member ||
					lobby.Attrs["query"] != "1" {
					t.Fatalf("query %v", lobby)
				}
				accept := it.sent[0].GetChildren()[0]
				if _, video := accept.GetOptionalChildByTag("video"); video != (media == "video") || it.call.IsVideo() != video {
					t.Errorf("the accept has video %v, the call %v", video, it.call.IsVideo())
				}
				it.sends("the join", "accept")
				if _, ok := it.call.GroupState(); ok || len(it.offers) != 0 {
					t.Errorf("the lobby's roster was installed, or the call rang here (%d)", len(it.offers))
				}
				it.update(it.rosterNode("6", true, true), inviteRelay(relayA, "key of "+relayA, "1"))
				it.sends("the rekey request", "enc_rekey")
				ch := it.up(relayA)
				ch.allocateFor(it.T, "token key of "+relayA, 2)
				it.hears(ch, it.keys[it.member])
				it.kinds()
				if err := it.call.Hangup(); err != nil {
					t.Fatal(err)
				}
				it.sends("leaving", "terminate")
			})
		})
	}
}

// CheckGroupCall sends the query of a join and nothing else: no call is entered.
func TestCheckGroupCall(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		queries := it.lobby(it.lobbyAck("audio", "connected"), nil)
		if err := it.eng.c.CheckGroupCall(it.Context(), "CID", it.member); err != nil {
			t.Errorf("a call that runs: %v", err)
		}
		if len(*queries) != 1 || (*queries)[0].GetChildren()[0].Tag != "lobby" {
			t.Errorf("queries %v", *queries)
		}
		it.sends("the check", "")
		if it.entry() != nil {
			t.Error("a call was entered")
		}
	})
}

// Every answer that does not let us in, or that CheckGroupCall finds no call with: the error,
// nothing sent but the query, no call left.
func TestJoinGroupCallNotIn(t *testing.T) {
	sendErr := errors.New("socket closed")
	other := func(it *inviteTest) *waBinary.Node {
		ack := it.lobbyAck("audio", "connected")
		ack.Content.([]waBinary.Node)[0].Attrs["call-id"] = "OTHER"
		return ack
	}
	broken := func(it *inviteTest) *waBinary.Node {
		ack := it.lobbyAck("audio", "connected")
		delete(ack.Content.([]waBinary.Node)[0].Attrs, "transaction-id")
		return ack
	}
	plain := func(tag, code string) func(*inviteTest) *waBinary.Node {
		return func(*inviteTest) *waBinary.Node {
			n := &waBinary.Node{Tag: tag, Attrs: waBinary.Attrs{"class": "call"}}
			if code != "" {
				n.Attrs["error"] = code
			}
			return n
		}
	}
	for _, tc := range []struct {
		name   string
		answer func(*inviteTest) *waBinary.Node
		fail   error
		want   error // nil: neither over nor unknown
	}{
		{"nobody connected", func(it *inviteTest) *waBinary.Node { return it.lobbyAck("audio", "invited") }, nil, ErrGroupCallOver},
		{"no roster", plain("ack", ""), nil, ErrGroupCallOver},
		{"an error", plain("ack", "404"), nil, ErrGroupCallOver},
		{"no answer", nil, nil, ErrGroupCallUnknown},
		{"another call", other, nil, ErrGroupCallUnknown},
		{"an unreadable roster", broken, nil, ErrGroupCallUnknown},
		{"the connection was lost", plain("xmlstreamend", ""), nil, nil},
		{"not sent", nil, sendErr, sendErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inviteCall(t, func(it *inviteTest) {
				var answer *waBinary.Node
				if tc.answer != nil {
					answer = tc.answer(it)
				}
				_, joined := it.join(answer, tc.fail)
				checked := it.eng.c.CheckGroupCall(it.Context(), "CID", it.member)
				for _, err := range []error{joined, checked} {
					if err == nil || tc.want != nil && !errors.Is(err, tc.want) ||
						tc.want == nil && (errors.Is(err, ErrGroupCallOver) || errors.Is(err, ErrGroupCallUnknown)) {
						t.Errorf("error %v, want %v", err, tc.want)
					}
				}
				it.sends("the join", "")
				if it.entry() != nil {
					t.Error("a call is left")
				}
			})
		})
	}
	inviteCall(t, func(it *inviteTest) { // known here: it rings
		it.ring()
		if queries, err := it.join(it.lobbyAck("audio", "connected"), nil); err == nil || len(queries) != 0 {
			t.Errorf("a call that rings here: %d queries, error %v", len(queries), err)
		}
		if it.call.State() != CallPhaseRinging {
			t.Error("it does not ring any more")
		}
	})
	inviteCall(t, func(it *inviteTest) {
		it.refuse = "accept"
		if _, err := it.join(it.lobbyAck("audio", "connected"), nil); err == nil || it.entry() != nil {
			t.Errorf("an accept that did not go out: %v, call left %v", err, it.entry() != nil)
		}
	})
}

// A join that the server refuses ends at once, though its ack names no call; one that gets
// neither key nor relay ends after groupMediaLimit and says that we leave.
func TestJoinGroupCallFails(t *testing.T) {
	inviteCall(t, func(it *inviteTest) {
		if _, err := it.join(it.lobbyAck("audio", "connected"), nil); err != nil {
			t.Fatal(err)
		}
		it.eng.onCallAck(&waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "type": "accept", "error": "500", "id": it.sent[0].Attrs["id"]}})
		if r := it.endReason(); r != "server:500" {
			t.Errorf("refused: ended %q", r)
		}
	})
	inviteCall(t, func(it *inviteTest) {
		if _, err := it.join(it.lobbyAck("audio", "connected"), nil); err != nil {
			t.Fatal(err)
		}
		it.sends("the join", "accept")
		time.Sleep(groupMediaLimit)
		if r := it.endReason(); r != "no_media" {
			t.Errorf("without media: ended %q", r)
		}
		it.sends("the end", "terminate")
	})
}
