package meowcaller

import (
	"fmt"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
)

// Each member's report about each of our streams is logged a few times after they joined and
// then once a minute, also that there is none.
func TestMemberReceptionLines(t *testing.T) {
	const audio, video = 0x11, 0x22
	pipe := func(ssrc uint32, seq uint16) *MediaPipeline {
		p, err := NewMediaPipeline(iota32(), mediaTestJID("111", 14).String(), mediaTestJID("222", 0).String(), ssrc, FrameSamples)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.ProtectRTP(&rtp.RtpHeader{SequenceNumber: seq, Ssrc: ssrc}, []byte{1}); err != nil {
			t.Fatal(err)
		}
		return p
	}
	log := &syncBuffer{}
	m := memberReception{log: zerolog.New(log), ours: []ownStream{{"audio", audio, pipe(audio, 500)}, {"video", video, pipe(video, 900)}}}
	start := time.Unix(1000, 0)
	line := func(want int, pid int, stream, rest string) {
		t.Helper()
		if n := log.count(fmt.Sprintf(`"pid":%d,"stream":"%s",%s`, pid, stream, rest), `"message":"member's reception of us"`); n != want {
			t.Errorf("%d lines for PID %d, %s with %s, want %d in\n%s", n, pid, stream, rest, want, log.buf.String())
		}
	}
	m.retain(start, []uint32{2})
	m.retain(start.Add(time.Second), []uint32{2, 3})
	m.take(2, rtp.BuildGroupSenderReport(9, nil, 0, &rtp.RtcpReceptionReport{
		Ssrc: audio, FractionLost: 7, ExtendedHighestSequence: 1<<16 | 498}, rtp.RTCPGroupReportExtension{}))
	m.take(2, rtp.BuildGroupSenderReport(9, nil, 0, &rtp.RtcpReceptionReport{Ssrc: 0x33}, rtp.RTCPGroupReportExtension{}))
	m.take(4, nil)
	m.flush(start.Add(1900 * time.Millisecond))
	if n := log.count("reception"); n != 0 {
		t.Fatalf("%d lines at once", n)
	}
	m.flush(start.Add(2 * time.Second))
	m.flush(start.Add(2100 * time.Millisecond))
	line(1, 2, "audio", `"has_report":true,"highest_seq":498,"our_seq":500,"fraction_lost":7,"srtcp_packets":2,"since_join_ms":2000`)
	line(1, 2, "video", `"has_report":false,"highest_seq":0,"our_seq":900,"fraction_lost":0,"srtcp_packets":2,"since_join_ms":2000`)
	line(0, 3, "audio", "")
	m.flush(start.Add(3 * time.Second))
	line(1, 3, "audio", `"has_report":false,"highest_seq":0,"our_seq":500,"fraction_lost":0,"srtcp_packets":0,"since_join_ms":2000`)
	m.retain(start.Add(4*time.Second), []uint32{2})
	for ms := 4000; ms <= 200_000; ms += 100 {
		m.flush(start.Add(time.Duration(ms) * time.Millisecond))
	}
	line(7, 2, "audio", "") // at 2, 5, 10, 20, 80, 140 and 200 s
	line(1, 3, "audio", "")
}

// In the running call a member's SRTCP report about our camera reaches the lines.
func TestMemberReceptionInTheCall(t *testing.T) {
	gt := newGroupVideoTest(t)
	sender := &mediaSrtcpSender{keys: gt.a.srtcpKeys, ssrc: gt.a.ssrc, profile: true, index: 1}
	report, err := sender.groupSenderReport(nil, 0, &rtp.RtcpReceptionReport{Ssrc: gt.ours, ExtendedHighestSequence: 77})
	if err != nil {
		t.Fatal(err)
	}
	gt.receive(gt.b.pli(gt.ours), report)
	gt.sent(2100 * time.Millisecond)
	gt.receive(gt.b.picture(97, true)...)
	gt.sent(100 * time.Millisecond)
	if gt.log.count(`"pid":2,"stream":"video","has_report":true,"highest_seq":77,`) != 1 ||
		gt.log.count(`"pid":3,"stream":"video","has_report":false,`, `"srtcp_packets":1,`) != 1 ||
		gt.log.count("member's reception of us") != 4 {
		t.Errorf("no such lines in\n%s", gt.log.buf.String())
	}
}
