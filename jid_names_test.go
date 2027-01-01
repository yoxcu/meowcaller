package meowcaller

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const (
	jidTestNumber = "15550000001"     // a fake phone number
	jidTestLID    = "100000000000001" // a 15-digit LID
)

// jidTestMask stands in for an integrator's masking formatter: a text that is no JID
// arrives with an empty user.
func jidTestMask(j types.JID) string {
	if j.User == "" {
		return "masked-text"
	}
	return "masked@" + j.Server
}

func TestJIDNamesDefaultIsEachSitesText(t *testing.T) {
	var names jidNames
	pn := types.NewADJID(jidTestNumber, 0, 1)
	if got := names.jid(pn); got != pn.String() {
		t.Fatalf("jid = %q, want %q", got, pn.String())
	}
	if got := names.user(pn); got != jidTestNumber {
		t.Fatalf("user = %q, want %q", got, jidTestNumber)
	}
	for _, text := range []string{"", jidTestLID + ":0@lid", jidTestNumber + ".1.2@s.whatsapp.net", "no-at-sign"} {
		if got := names.text(text); got != text {
			t.Fatalf("text(%q) = %q", text, got)
		}
	}
}

func TestJIDNamesFormatter(t *testing.T) {
	names := jidNames(jidTestMask)
	pn := types.NewADJID(jidTestNumber, 0, 1)
	if names.jid(pn) != "masked@s.whatsapp.net" || names.user(pn) != "masked@s.whatsapp.net" {
		t.Fatalf("jid/user = %q/%q", names.jid(pn), names.user(pn))
	}
	if got := names.text(jidTestLID + ":3@lid"); got != "masked@lid" {
		t.Fatalf("text of a LID = %q", got)
	}
	// A text that does not parse reaches the formatter as a JID whose server is the text.
	var seen types.JID
	jidNames(func(j types.JID) string { seen = j; return "" }).text(jidTestNumber + ".1.2@s.whatsapp.net")
	if seen.User != "" || seen.Server != jidTestNumber+".1.2@s.whatsapp.net" {
		t.Fatalf("unparsable text reached the formatter as %#v", seen)
	}
}

// jidLogScenario drives the JID-bearing log lines a test reaches without a WhatsApp
// connection, and one returned error, and returns them as lines.
func jidLogScenario(t *testing.T, names jidNames) []string {
	t.Helper()
	var buf bytes.Buffer
	log := zerolog.New(&buf).Level(zerolog.DebugLevel)
	opts := []Option{WithLogger(log), WithJIDFormatter(names)}
	pnDevice := types.NewADJID(jidTestNumber, 0, 1)
	lidDevice := types.JID{User: jidTestLID, Device: 3, Server: types.HiddenUserServer}

	direct, _ := testEngineWithOutgoingCall()
	direct.c.log, direct.c.names = log, names
	direct.onPreAccept(&events.CallPreAccept{
		BasicCallMeta:  types.BasicCallMeta{CallID: "CID", From: pnDevice},
		CallRemoteMeta: types.CallRemoteMeta{RemotePlatform: "android"},
	})
	direct.onAccept(&events.CallAccept{
		BasicCallMeta:  types.BasicCallMeta{CallID: "CID", From: pnDevice},
		CallRemoteMeta: types.CallRemoteMeta{RemotePlatform: "android"},
	})
	direct.onReject(&events.CallReject{BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: pnDevice}})

	group, _, _ := testGroupEngine("GROUP")
	group.c.log, group.c.names = log, names
	group.calls["GROUP"].direction = CallDirectionOutgoing
	group.onAccept(&events.CallAccept{BasicCallMeta: types.BasicCallMeta{CallID: "GROUP", From: pnDevice}})
	group.onReject(&events.CallReject{BasicCallMeta: types.BasicCallMeta{CallID: "GROUP", From: pnDevice}})

	NewOutgoingSession("CID", pnDevice, pnDevice, opts...)
	NewIncomingSession("CID", pnDevice, pnDevice, opts...)
	if _, err := NewMediaPipeline(make([]byte, 32), lidDevice.String(), pnDevice.String(), 7, FrameSamples, opts...); err != nil {
		t.Fatalf("NewMediaPipeline: %v", err)
	}
	// The receive registry's media peer, then an <accept>'s from, both phone-number
	// devices: rtp derives each one's SSRCs from that ID.
	registry, err := newParticipantReceiveRegistry("CID", make([]byte, 32), lidDevice.String(), pnDevice.String(), nil, opts...)
	if err != nil {
		t.Fatalf("newParticipantReceiveRegistry: %v", err)
	}
	if err = registry.RekeyFallback(types.NewADJID(jidTestNumber, 0, 2).String()); err != nil {
		t.Fatalf("RekeyFallback: %v", err)
	}
	_, err = parseCallTarget(jidTestNumber+".1.2@s.whatsapp.net", names)
	if err == nil {
		t.Fatal("parseCallTarget accepted a malformed JID")
	}
	buf.WriteString(err.Error() + "\n")
	return strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
}

// jidLogGolden is jidLogScenario's output without a formatter.
var jidLogGolden = []string{
	`{"level":"info","call_id":"CID","from":"15550000001:1@s.whatsapp.net","platform":"android","message":"peer preaccepted outgoing call"}`,
	`{"level":"info","call_id":"CID","from":"15550000001:1@s.whatsapp.net","platform":"android","video":true,"message":"peer accepted outgoing call"}`,
	`{"level":"info","call_id":"CID","from":"15550000001:1@s.whatsapp.net","reason":"","ends_call":true,"message":"reject received"}`,
	`{"level":"info","call_id":"GROUP","from":"15550000001:1@s.whatsapp.net","message":"participant accepted group call"}`,
	`{"level":"debug","call_id":"GROUP","has_group_epoch":false,"group_epoch_bytes":0,"has_group_update":false,"has_group_relay":false,"message":"group media prerequisites incomplete"}`,
	`{"level":"info","call_id":"GROUP","from":"15550000001:1@s.whatsapp.net","reason":"","ends_call":false,"message":"reject received"}`,
	`{"level":"debug","call_id":"CID","peer_jid":"15550000001:1@s.whatsapp.net","direction":"outgoing","message":"call session created"}`,
	`{"level":"debug","call_id":"CID","peer_jid":"15550000001:1@s.whatsapp.net","direction":"incoming","message":"call session created"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:1@s.whatsapp.net","ssrc":7,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`{"level":"debug","call_id":"CID","lid":"15550000001:1@s.whatsapp.net","stream_count":9,"message":"derived relay stream ssrcs"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:1@s.whatsapp.net","ssrc":882887332,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:1@s.whatsapp.net","ssrc":2562646247,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:1@s.whatsapp.net","ssrc":1448573226,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`{"level":"debug","call_id":"CID","lid":"15550000001:2@s.whatsapp.net","stream_count":9,"message":"derived relay stream ssrcs"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:2@s.whatsapp.net","ssrc":597112379,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:2@s.whatsapp.net","ssrc":3053356907,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`{"level":"debug","self_jid":"100000000000001:3@lid","peer_jid":"15550000001:2@s.whatsapp.net","ssrc":2777649653,"samples_per_packet":960,"warp_mi_tag_len":4,"message":"media pipeline initialized"}`,
	`parse target JID "15550000001.1.2@s.whatsapp.net": unexpected number of dots in JID`,
}

func TestJIDLogLinesDefaultUnchanged(t *testing.T) {
	if got := jidLogScenario(t, nil); !slices.Equal(got, jidLogGolden) {
		t.Fatalf("log lines without a formatter changed:\n%s\nwant:\n%s",
			strings.Join(got, "\n"), strings.Join(jidLogGolden, "\n"))
	}
}

func TestJIDLogLinesFormatted(t *testing.T) {
	masked := strings.NewReplacer(
		`"15550000001:1@s.whatsapp.net"`, `"masked@s.whatsapp.net"`,
		`"15550000001:2@s.whatsapp.net"`, `"masked@s.whatsapp.net"`,
		`"100000000000001:3@lid"`, `"masked@lid"`,
		`"15550000001.1.2@s.whatsapp.net"`, `"masked-text"`,
	)
	got := jidLogScenario(t, jidTestMask)
	for i, line := range got {
		if strings.Contains(line, jidTestNumber) || strings.Contains(line, jidTestLID) {
			t.Errorf("line %d names a raw JID: %s", i, line)
		}
		if i < len(jidLogGolden) && line != masked.Replace(jidLogGolden[i]) {
			t.Errorf("line %d = %s\nwant %s", i, line, masked.Replace(jidLogGolden[i]))
		}
	}
	if len(got) != len(jidLogGolden) {
		t.Fatalf("%d lines, want %d", len(got), len(jidLogGolden))
	}
}

// TestReceiveRegistryTraceNamesNoPeerNumber: below Debug, rtp also writes a Trace line
// per derived SSRC that names the participant; with a formatter set it gets no logger
// for a peer, so a peer named by phone number leaves no number at any level.
func TestReceiveRegistryTraceNamesNoPeerNumber(t *testing.T) {
	var buf bytes.Buffer
	opts := []Option{WithLogger(zerolog.New(&buf).Level(zerolog.TraceLevel)), WithJIDFormatter(jidTestMask)}
	self := types.JID{User: jidTestLID, Device: 3, Server: types.HiddenUserServer}
	registry, err := newParticipantReceiveRegistry("CID", make([]byte, 32), self.String(),
		types.NewADJID(jidTestNumber, 0, 1).String(), nil, opts...)
	if err != nil {
		t.Fatalf("newParticipantReceiveRegistry: %v", err)
	}
	if err = registry.RekeyFallback(types.NewADJID(jidTestNumber, 0, 2).String()); err != nil {
		t.Fatalf("RekeyFallback: %v", err)
	}
	if err = registry.ApplyGroupRawEpoch(2, make([]byte, 32)); err != nil {
		t.Fatalf("ApplyGroupRawEpoch: %v", err)
	}
	if strings.Contains(buf.String(), jidTestNumber) || strings.Contains(buf.String(), jidTestLID) {
		t.Fatalf("registry lines name a raw JID:\n%s", buf.String())
	}
	if got := strings.Count(buf.String(), `"lid":"masked@s.whatsapp.net","stream_count":9,"message":"derived relay stream ssrcs"`); got != 2 {
		t.Fatalf("%d formatted relay stream lines, want 2:\n%s", got, buf.String())
	}
}

// jidFormattedSites are the log fields and error arguments that name a JID through
// jidNames, keyed "file function: argument", with their count.
var jidFormattedSites = map[string]int{
	"group_relay_election.go noteRelayReport: e.c.names.jid(from)":                    1,
	"engine.go placeCall: e.c.names.jid(peerLID)":                                     2,
	"engine.go placeCall: e.c.names.jid(self)":                                        1,
	"engine.go placeCall: e.c.names.jid(dev)":                                         1,
	"engine.go onRelay: e.c.names.text(peerLID)":                                      2,
	"engine.go onPreAccept: e.c.names.jid(ev.From)":                                   1,
	"engine.go onAccept: e.c.names.jid(ev.From)":                                      2,
	"engine.go onAccept: e.c.names.text(answeringPeer)":                               2,
	"engine.go onReject: e.c.names.jid(ev.From)":                                      1,
	"engine.go dismissOtherCalleeDevices: e.c.names.jid(answerer)":                    1,
	"engine.go dismissOtherCalleeDevices: e.c.names.jid(dev)":                         2,
	"engine.go parseCallTarget: names.text(target)":                                   1,
	"engine.go resolvePeerLID: names.user(jid)":                                       2,
	"engine_group_api.go discoverTargetDevices: e.c.names.jid(target)":                1,
	"engine_group_api.go discoverGroupParticipants: e.c.names.jid(user)":              1,
	"engine_group_control.go distributeRequestedGroupEpoch: e.c.names.jid(recipient)": 1,
	"engine_media.go runMedia: e.c.names.text(selfLID)":                               1,
	"engine_media.go runMedia: e.c.names.text(peerLID)":                               1,
	"group_media_receive.go newReceiver: r.names.text(participantID)":                 2,
	"group_media_receive.go prepareGroupUpdateLocked: r.names.text(participantID)":    1,
	"group_media_receive.go DecodeAudio: r.names.text(receiver.participantID)":        1,
	"session.go NewOutgoingSession: s.names.jid(peerJID)":                             1,
	"session.go NewIncomingSession: s.names.jid(peerJID)":                             1,
	"session.go NewMediaPipeline: cfg.names.text(selfJID)":                            1,
	"session.go NewMediaPipeline: cfg.names.text(peerJID)":                            1,
}

// participantIDReason covers rtp's and srtp's own Debug/Trace lines. They take no
// formatter and print the participant ID raw, which for a peer can be a phone-number
// device. They log only with a logger, and jidLoggedDerivations lists every call that
// hands them one.
const participantIDReason = "printed raw, only with a logger: see jidLoggedDerivations"

// jidUnformattedSites are the JID-bearing arguments that are not formatted, each with
// the reason it is no phone number or group ID in a log.
var jidUnformattedSites = map[string]string{
	"rtp/ssrc.go DeriveWasmParticipantSsrc: lid":                     participantIDReason,
	"rtp/ssrc.go DeriveWasmRelayStreamSsrcs: lid":                    participantIDReason,
	"rtp/ssrc.go E2EParticipantIDVariants: jid":                      "no caller outside tests",
	"srtp/e2e.go DeriveE2eKeys: participantLid":                      participantIDReason,
	"srtp/e2e.go DeriveE2eSrtcpKeys: participantLid":                 participantIDReason,
	"srtp/e2e.go DeriveE2eKeysFromRaw: participantLid":               participantIDReason,
	"srtp/e2e.go DeriveE2eSRTCPKeysFromRaw: participantLID":          participantIDReason,
	"srtp/sframe.go DeriveE2eSframeKeyForParticipant: participantID": participantIDReason,
	"srtp/sframe.go NewSframeSession: peerID":                        participantIDReason,
	"srtp/sframe.go NewSframeSession: selfID":                        participantIDReason,
}

const (
	ownLIDReason  = "our own LID (Store.GetLID)"
	peerLogReason = "a peer's ID: peerLog gives no logger once a formatter is set, and newReceiver writes rtp's Debug line itself"
)

// jidLoggedDerivations are the calls from this package into rtp and srtp that pass a
// logger, keyed "file function: callee(participant ID argument, logger argument)", each
// with the reason the participant ID those lines print is no phone number.
var jidLoggedDerivations = map[string]string{
	"engine_media.go runMedia: rtp.DeriveWasmParticipantSsrc(selfParticipantID, log)":                                        ownLIDReason,
	"engine_media.go runMedia: rtp.DeriveWasmRelayStreamSsrcs(selfParticipantID, log)":                                       ownLIDReason,
	"group_media_receive.go newReceiver: rtp.DeriveWasmRelayStreamSsrcs(participantID, r.peerLog())":                         peerLogReason,
	"group_media_receive.go newReceiver: rtp.DeriveWasmParticipantSsrc(participantID, r.peerLog())":                          peerLogReason,
	"group_media_receive.go attachSendPipeline: srtp.DeriveE2eKeysFromRaw(r.selfID, r.log)":                                  ownLIDReason,
	"group_media_receive.go attachSRTCPSender: srtp.DeriveE2eSRTCPKeysFromRaw(r.selfID, r.log)":                              ownLIDReason,
	"group_media_receive.go prepareGroupRawEpochLocked: srtp.DeriveE2eSRTCPKeysFromRaw(r.selfID, r.log)":                     ownLIDReason,
	"group_media_receive.go prepareGroupRawEpochLocked: srtp.DeriveE2eSRTCPKeysFromRaw(receiver.participantID, r.peerLog())": peerLogReason,
}

var (
	jidArgPattern = regexp.MustCompile(`(?i)jid|lid|from|creator|peer|self|recipient|target|participant|device|user|sender`)
	notJIDArg     = regexp.MustCompile(`(?i)(^|\.)call_?id$|index$|^len\(|\.pid$|enctype$|ssrc\)?$|^M(in|ax)GroupCallTargets$`)
)

// TestJIDLogSiteInventory finds every zerolog Str field and fmt.Errorf argument in the
// module (examples and browser tooling aside) whose expression looks like a JID, and
// requires each to be a jidNames call listed in jidFormattedSites or to be listed in
// jidUnformattedSites. A new JID site fails here until it is formatted or explained.
func TestJIDLogSiteInventory(t *testing.T) {
	formatted := map[string]int{}
	unformatted := map[string]bool{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch filepath.ToSlash(path) {
			case "examples", "audio", "docs", "datasheets", "scripts", "diag/extension", "diag/extension-server", "third_party":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			return err
		}
		text := func(n ast.Node) string {
			return string(src[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				var args []ast.Expr
				switch {
				case sel.Sel.Name == "Str" && len(call.Args) == 2:
					args = call.Args[1:]
				case sel.Sel.Name == "Errorf" && text(sel.X) == "fmt" && len(call.Args) > 1:
					args = call.Args[1:]
				}
				for _, arg := range args {
					if _, lit := arg.(*ast.BasicLit); lit {
						continue
					}
					expr := text(arg)
					key := filepath.ToSlash(path) + " " + fn.Name.Name + ": " + expr
					if isJIDNamesCall(arg, text) {
						formatted[key]++
						continue
					}
					if !jidArgPattern.MatchString(expr) || notJIDArg.MatchString(expr) {
						continue
					}
					if _, listed := jidUnformattedSites[key]; !listed {
						t.Errorf("%s: %s passes %s unformatted: name it through jidNames or list it in jidUnformattedSites",
							fset.Position(arg.Pos()), sel.Sel.Name, expr)
					}
					unformatted[key] = true
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range jidFormattedSites {
		if formatted[key] != want {
			t.Errorf("formatted site %q found %d times, want %d", key, formatted[key], want)
		}
	}
	for key, got := range formatted {
		if _, listed := jidFormattedSites[key]; !listed {
			t.Errorf("formatted site %q (%d) is not in jidFormattedSites", key, got)
		}
	}
	for key := range jidUnformattedSites {
		if !unformatted[key] {
			t.Errorf("jidUnformattedSites lists %q, which no longer exists", key)
		}
	}
}

// isJIDNamesCall reports whether arg is a call of a jidNames method (x.names.jid(...)).
func isJIDNamesCall(arg ast.Expr, text func(ast.Node) string) bool {
	call, ok := arg.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch sel.Sel.Name {
	case "jid", "text", "user":
		return text(sel.X) == "names" || strings.HasSuffix(text(sel.X), ".names")
	}
	return false
}

// TestJIDLoggedDerivations finds every call from this package into rtp or srtp that
// passes a logger together with a JID-like argument, and requires each to be listed in
// jidLoggedDerivations: those packages print the participant ID raw, so a new call that
// hands them a logger fails here until its ID is shown to be no phone number.
func TestJIDLoggedDerivations(t *testing.T) {
	loggerArg := regexp.MustCompile(`(?i)(^|\.)(log|peerLog\(\))$`)
	found := map[string]bool{}
	fset := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		text := func(n ast.Node) string {
			return string(src[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || len(call.Args) < 2 {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || (text(sel.X) != "rtp" && text(sel.X) != "srtp") {
					return true
				}
				logger := text(call.Args[len(call.Args)-1])
				if !loggerArg.MatchString(logger) {
					return true
				}
				var ids []string
				for _, arg := range call.Args[:len(call.Args)-1] {
					if expr := text(arg); jidArgPattern.MatchString(expr) && !notJIDArg.MatchString(expr) {
						ids = append(ids, expr)
					}
				}
				if len(ids) == 0 {
					return true
				}
				key := path + " " + fn.Name.Name + ": " + text(call.Fun) + "(" + strings.Join(append(ids, logger), ", ") + ")"
				if _, listed := jidLoggedDerivations[key]; !listed {
					t.Errorf("%s: %s hands rtp/srtp a logger with a participant ID: list it in jidLoggedDerivations or pass none",
						fset.Position(call.Pos()), key)
				}
				found[key] = true
				return true
			})
		}
	}
	for key := range jidLoggedDerivations {
		if !found[key] {
			t.Errorf("jidLoggedDerivations lists %q, which no longer exists", key)
		}
	}
}

// A mute_v2 or video stanza of a group call logs its sender fields, JIDs through the
// formatter and other attributes by name only, but for the transaction ID; a direct call's logs nothing.
func TestGroupMemberStanzaNamesSender(t *testing.T) {
	sender := types.NewADJID(jidTestNumber, 0, 1)
	stanza := func(callID, tag string) *waBinary.Node {
		return &waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{ // no id: the video ack is not sent
			"from": types.NewJID(callID, "call"), "participant": sender, "note": jidTestNumber,
		}, Content: []waBinary.Node{{Tag: tag, Attrs: waBinary.Attrs{"call-id": callID, "call-creator": sender, "mute-state": "1", "transaction-id": "7"}}}}
	}
	group, _, _ := testGroupEngine("GROUP")
	direct, _ := testEngineWithOutgoingCall()
	for _, kind := range []string{"mute_v2", "video"} {
		var buf bytes.Buffer
		group.c.log, group.c.names = zerolog.New(&buf).Level(zerolog.InfoLevel), jidTestMask
		group.onCallRaw(stanza("GROUP", kind))
		masked := jidTestMask(sender)
		want := `{"level":"info","call_id":"GROUP","kind":"` + kind + `","stanza":"from=` + jidTestMask(types.NewJID("GROUP", "call")) +
			` note participant=` + masked + `","action":"call-creator=` + masked + ` call-id mute-state transaction-id","transaction_id":"7","message":"group member mute or video stanza"}`
		if got, _, _ := strings.Cut(buf.String(), "\n"); got != want {
			t.Errorf("%s: %s\nwant %s", kind, got, want)
		}
		if strings.Contains(buf.String(), jidTestNumber) {
			t.Errorf("%s names a raw number: %s", kind, buf.String())
		}
		buf.Reset()
		direct.c.log = zerolog.New(&buf)
		direct.onCallRaw(stanza("CID", kind))
		if strings.Contains(buf.String(), "group member") {
			t.Errorf("direct call, %s: %s", kind, buf.String())
		}
	}
}
