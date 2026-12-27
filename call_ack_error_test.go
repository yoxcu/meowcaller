package meowcaller

import (
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func callErrorAck(ackType, code string) *waBinary.Node {
	attrs := waBinary.Attrs{"class": "call", "error": code}
	if ackType != "" {
		attrs["type"] = ackType
	}
	return &waBinary.Node{Tag: "ack", Attrs: attrs, Content: []waBinary.Node{{
		Tag: "error", Attrs: waBinary.Attrs{"call-id": "CID"},
	}}}
}

// An error ack on the accept of an answered inbound call does not end it. The
// caller may already be connected (PR #50: a hosted companion rejected first and
// the server acked our accept with error 500).
func TestErrorAckOnAcceptKeepsAnsweredCall(t *testing.T) {
	eng, call := testEngineWithIncomingCall()
	recordCallNodes(eng)
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	eng.onCallAck(callErrorAck("accept", "500"))
	if call.State() == CallPhaseEnded {
		t.Fatal("an error ack on our accept ended the answered call")
	}
}

// An error ack on our offer still ends the call: the server refused to place it.
func TestErrorAckOnOfferEndsCall(t *testing.T) {
	for _, ackType := range []string{"offer", ""} {
		eng, call := testEngineWithOutgoingCall()
		eng.onCallAck(callErrorAck(ackType, "403"))
		if call.State() != CallPhaseEnded {
			t.Fatalf("type=%q: an error ack on the offer did not end the call", ackType)
		}
	}
}

// The ack of a refused offer need not name the call [seen live: 411 for a group offer]: its
// ID, the offer's, ends the call, 1:1 or group. The refusal of any other stanza, a ring in
// a call that is not active yet among them, ends nothing.
func TestErrorAckByStanzaID(t *testing.T) {
	for _, tc := range []struct {
		name, id, kind string
		ends           bool
	}{
		{"the offer", "OFFER", "offer", true},
		{"the offer, without a type", "OFFER", "", true},
		{"another offer", "RING", "offer", false},
		{"another stanza", "OTHER", "", false},
		{"no ID", "", "", false},
	} {
		for _, group := range []bool{false, true} {
			eng, call := testEngineWithOutgoingCall()
			eng.calls["CID"].entryID = "OFFER"
			eng.calls["CID"].group = group
			reason := ""
			call.OnEnd(func(r string) { reason = r })
			ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call", "error": "411"}}
			if tc.id != "" {
				ack.Attrs["id"] = tc.id
			}
			if tc.kind != "" {
				ack.Attrs["type"] = tc.kind
			}
			eng.onCallAck(ack)
			if ended := call.State() == CallPhaseEnded; ended != tc.ends || ended && reason != "server:411" {
				t.Errorf("%s, group %v: ended %v (%q)", tc.name, group, ended, reason)
			}
		}
	}
}
