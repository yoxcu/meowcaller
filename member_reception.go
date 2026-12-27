package meowcaller

import (
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
)

// memberReceptionAt is how long after a join the lines about a member are logged; after the
// last of them one follows every memberReceptionGap.
var memberReceptionAt = []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second}

const memberReceptionGap = time.Minute

// memberReception logs what each member of a group call reports about our streams, above all
// that they report nothing: then they get no packet of ours, or none they can read. The media
// loop's.
type memberReception struct {
	ours    []ownStream
	log     zerolog.Logger
	members map[uint32]*receptionOfUs // by PID
}

// ownStream is one of the streams we send.
type ownStream struct {
	name string
	ssrc uint32
	pipe *MediaPipeline
}

type receptionOfUs struct {
	joined  time.Time
	lines   int              // logged so far, about each stream
	packets int              // of the member's SRTCP since the last line
	reports []streamReported // since the last line, as memberReception.ours
}

// streamReported is a member's latest report about one of our streams.
type streamReported struct {
	has          bool
	highest      uint16
	our          uint16 // the last sequence number we had sent then
	fractionLost uint8
}

// retain takes the PIDs of the current roster: who is new has joined at now.
func (m *memberReception) retain(now time.Time, pids []uint32) {
	members := make(map[uint32]*receptionOfUs, len(pids))
	for _, pid := range pids {
		if members[pid] = m.members[pid]; members[pid] == nil {
			members[pid] = &receptionOfUs{joined: now, reports: make([]streamReported, len(m.ours))}
		}
	}
	m.members = members
}

// take takes a member's decrypted SRTCP packet.
func (m *memberReception) take(pid uint32, plain []byte) {
	member := m.members[pid]
	if member == nil {
		return
	}
	member.packets++
	for i, stream := range m.ours {
		if report, ok := rtp.RtcpReceptionReportOn(plain, stream.ssrc); ok {
			member.reports[i] = streamReported{
				has: true, highest: uint16(report.ExtendedHighestSequence),
				our: stream.pipe.SenderStats().LastSequence, fractionLost: report.FractionLost,
			}
		}
	}
}

// flush logs the lines that are due.
func (m *memberReception) flush(now time.Time) {
	for pid, member := range m.members {
		since := now.Sub(member.joined)
		if since < memberReceptionDue(member.lines) {
			continue
		}
		for i, stream := range m.ours {
			report := member.reports[i]
			if !report.has {
				report.our = stream.pipe.SenderStats().LastSequence
			}
			m.log.Info().Uint32("pid", pid).Str("stream", stream.name).Bool("has_report", report.has).
				Uint16("highest_seq", report.highest).Uint16("our_seq", report.our).Uint8("fraction_lost", report.fractionLost).
				Int("srtcp_packets", member.packets).Int64("since_join_ms", since.Milliseconds()).
				Msg("member's reception of us")
		}
		member.lines++
		member.packets = 0
		clear(member.reports)
	}
}

// memberReceptionDue is how long after a join the line that follows the first lines ones is due.
func memberReceptionDue(lines int) time.Duration {
	if lines < len(memberReceptionAt) {
		return memberReceptionAt[lines]
	}
	return memberReceptionAt[len(memberReceptionAt)-1] + time.Duration(lines-len(memberReceptionAt)+1)*memberReceptionGap
}
