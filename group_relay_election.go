package meowcaller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
)

// When we join a group call, its relay is elected: the server lists relays in the roster, and
// every member sends the others its latency to each (<relaylatency> with the roster's
// transaction). The one with the lowest sum is where the others are heard: a good guess, not the
// rule.
//
// A roster change in a running call lists relays and brings latencies as well, but the others
// need not move, and leaving a relay they went on sending over silenced them until the next
// roster. So a connection that brings something is never left. What was seen live is in
// datasheets/group-relay-connections.md.
//
// A relay is known by its name. Its address is not the same for every member.

// groupElectionWait is how long after the roster we wait for the latencies, while nobody is
// heard. At a join they came after 0.25 to 0.6 s. A variable for tests.
var groupElectionWait = 700 * time.Millisecond

// groupRelaySilence is how long nothing of anybody may arrive over a relay before we take
// another. A variable for tests.
var groupRelaySilence = 2 * time.Second

// relayUnreachable is the latency a member sends for a relay it does not reach. [Seen live
// from WhatsApp Web, taken back after 2 s.]
const relayUnreachable = 0x7fffff

// maxRelayReports bounds the transactions latencies are kept of.
const maxRelayReports = 8

// relayReport is one member's latencies in ms by relay name.
type relayReport map[string]uint32

// relaySum is a relay's standing in an election.
type relaySum struct {
	relay   string
	ms      uint32
	missing int // the reports that do not name it
}

// electRelay ranks the listed relays, the lowest sum of latencies first and those with the same
// sum as listed. A relay that some reports do not name comes after all that more of them name:
// its sum says less. One that a member does not reach, or that nobody names, is not ranked.
func electRelay(listed []string, reports []relayReport) (ranked []relaySum) {
relays:
	for _, name := range listed {
		sum := relaySum{relay: name}
		for _, report := range reports {
			switch ms, ok := report[name]; {
			case !ok:
				sum.missing++
			case ms == relayUnreachable:
				continue relays
			default:
				sum.ms += ms
			}
		}
		if sum.missing < len(reports) {
			ranked = append(ranked, sum)
		}
	}
	slices.SortStableFunc(ranked, func(a, b relaySum) int {
		return cmp.Or(cmp.Compare(a.missing, b.missing), cmp.Compare(a.ms, b.ms))
	})
	return ranked
}

// allName reports whether every report has every listed relay. A member can send its latencies
// one by one [seen live].
func allName(listed []string, reports []relayReport) bool {
	for _, report := range reports {
		for _, name := range listed {
			if _, ok := report[name]; !ok {
				return false
			}
		}
	}
	return true
}

func relaySums(ranked []relaySum) (out []string) {
	for _, s := range ranked {
		text := fmt.Sprintf("%s=%d", s.relay, s.ms)
		if s.missing > 0 {
			text += fmt.Sprintf(" (%d missing)", s.missing)
		}
		out = append(out, text)
	}
	return out
}

// usableRelays are the names of the relays that a group call's media can use, as listed.
func (rd *relayData) usableRelays() (names []string) {
	for _, ep := range rd.endpoints {
		if ep.isFNA || ep.relayName == "" || slices.Contains(names, ep.relayName) ||
			int(ep.tokenID) >= len(rd.relayTokens) || len(rd.relayTokens[ep.tokenID]) == 0 {
			continue
		}
		names = append(names, ep.relayName)
	}
	return names
}

// relayElection is the last election held; the reports that come later are held against it.
type relayElection struct {
	transactionID uint32
	others        []string // the connected others' participant IDs
	listed        []string
	winner        string
}

// relayReports collects the members' latencies of a call. engine.mu guards it.
type relayReports struct {
	rosterAt time.Time                         // when the relay transaction we have came
	reports  map[uint32]map[string]relayReport // by transaction and participant ID
	election *relayElection                    // nil: none yet
}

// of are the reports of these members for a transaction.
func (r *relayReports) of(transactionID uint32, members []string) (reports []relayReport) {
	for _, member := range members {
		if report := r.reports[transactionID][member]; report != nil {
			reports = append(reports, report)
		}
	}
	return reports
}

// noteRelayReport takes a member's <relaylatency>. One that comes after the election is logged.
func (e *engine) noteRelayReport(callID string, from types.JID, transactionID uint32, probes []rlProbe) {
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || !m.group || len(probes) == 0 {
		e.mu.Unlock()
		return
	}
	r := &m.relayReports
	if r.reports == nil || r.reports[transactionID] == nil && len(r.reports) >= maxRelayReports {
		r.reports = map[uint32]map[string]relayReport{}
	}
	if r.reports[transactionID] == nil {
		r.reports[transactionID] = map[string]relayReport{}
	}
	member := rtp.FormatE2ESrtpParticipantID(from.String())
	report := r.reports[transactionID][member]
	if report == nil {
		report = relayReport{}
		r.reports[transactionID][member] = report
	}
	for _, p := range probes {
		if p.relayName == "" || !p.readable {
			continue
		}
		if _, known := report[p.relayName]; known && p.latency == relayUnreachable {
			continue // it was reached before; live, it was again 2 s later
		}
		report[p.relayName] = p.latency
	}
	select {
	case m.relayNudge <- struct{}{}:
	default: // one is waiting already, or no media runs (nil)
	}
	election := r.election
	if election == nil || election.transactionID != transactionID {
		e.mu.Unlock()
		return
	}
	reports := r.of(transactionID, election.others)
	e.mu.Unlock()
	var latencies []string
	for _, p := range probes {
		latencies = append(latencies, fmt.Sprintf("%s=%d", p.relayName, p.latency))
	}
	ranked := electRelay(election.listed, reports)
	ev := e.c.log.Info().Str("call_id", callID).Str("from", e.c.names.jid(from)).Uint32("transaction_id", transactionID).
		Strs("latencies_ms", latencies).Str("winner", election.winner)
	if len(ranked) > 0 {
		ev = ev.Str("would_win", ranked[0].relay)
	}
	ev.Strs("sums_ms", relaySums(ranked)).Int("reported", len(reports)).Int("others", len(election.others)).
		Msg("relay latencies came too late for the election")
}

func dedupe(names []string) (out []string) {
	for _, n := range names {
		if !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}

// connectedRemoteParticipantIDs are the devices of connectedRemoteParticipantPIDs.
func connectedRemoteParticipantIDs(update groupCallUpdate, selfID string) (ids []string) {
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if id := rtp.FormatE2ESrtpParticipantID(device.JID.String()); device.HasPID && id != selfID {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// relayElector decides which relay a call's media is at. As long as nobody was heard, an election
// is held for every relay transaction that finds somebody else connected. After that the media
// stays where it is, listed or not, and an election is held only once nothing arrives. If nothing
// arrives after an election either, the other listed relays are tried in its order.
//
// Its methods are for the goroutine that moves the media, but for accepted and packet, which
// are the receive loop's.
type relayElector struct {
	e              *engine
	callID, selfID string
	log            zerolog.Logger
	nudge          func() // has next called

	held          bool   // an election
	transactionID uint32 // of the last one
	target        string // the relay to be at; "": what the roster says
	left          []string
	tried         []string
	trying        bool // nothing arrived where we were: the others are at target before us
	staying       bool // on what brought them before the last roster, without an election
	stayed        bool // the media was at target already
	watching      bool // for silence
	due           time.Time
	leaving       bool // the relay we are at is not listed any more, and may go away

	since    atomic.Int64 // from when on packets count, in Unix nanoseconds; 0: not yet
	awaiting atomic.Bool  // the relay's answer, which since is set to
	last     atomic.Int64 // the last packet of a member
	heard    atomic.Bool  // a packet ever
	first    atomic.Bool  // the next packet is to be logged
}

// relayView is what an election goes by.
type relayView struct {
	rd            *relayData
	transactionID uint32
	rosterAt      time.Time
	others        []string
	listed        []string
	reports       []relayReport
	answering     bool // we joined or answered the call
}

// view is nil if there is nothing to elect: a 1:1 call, nobody else connected, or only the relay
// an offer names, which stands in until somebody is.
func (el *relayElector) view() *relayView {
	el.e.mu.Lock()
	defer el.e.mu.Unlock()
	m := el.e.calls[el.callID]
	if m == nil || !m.multiParty() || m.groupUpdate == nil || m.groupUpdate.Relay == nil || m.groupUpdate.Relay.provisional {
		return nil
	}
	rd, err := groupRelayData(*m.groupUpdate)
	others := connectedRemoteParticipantIDs(*m.groupUpdate, el.selfID)
	if err != nil || len(others) == 0 {
		return nil
	}
	v := &relayView{
		rd: rd, transactionID: m.groupUpdate.Relay.TransactionID, rosterAt: m.relayReports.rosterAt,
		others: others, listed: rd.usableRelays(), answering: m.direction == CallDirectionIncoming,
	}
	v.reports = m.relayReports.of(v.transactionID, others)
	for i, report := range v.reports { // they go on changing
		v.reports[i] = maps.Clone(report)
	}
	return v
}

// complete says that no report can change anything any more.
func (v *relayView) complete() bool {
	return len(v.listed) < 2 || len(v.reports) == len(v.others) && allName(v.listed, v.reports)
}

// beforeStart holds the election for media that has not started, in a call we joined or answered
// with two or more others connected, and returns the relay data to start with. nil: no such
// call, and the media starts on the first relay listed.
func (el *relayElector) beforeStart(ctx context.Context, nudge <-chan struct{}) *relayData {
	limit := time.NewTimer(time.Hour)
	defer limit.Stop()
	var expires time.Time // whatever a newer roster would allow: the wait is bounded
	for ctx.Err() == nil {
		v := el.view()
		if v == nil || !v.answering || len(v.others) < 2 {
			return nil
		}
		if expires.IsZero() {
			expires = v.rosterAt.Add(groupElectionWait)
			limit.Reset(time.Until(expires))
		}
		if v.complete() || !time.Now().Before(expires) {
			el.elect(v, "", "join")
			v.rd.elected = el.target
			return v.rd
		}
		select {
		case <-ctx.Done():
		case <-nudge:
		case <-limit.C:
		}
	}
	return nil
}

// elect holds the election for v; at is where the media is, "" before it started.
func (el *relayElector) elect(v *relayView, at, trigger string) {
	ranked := electRelay(v.listed, v.reports)
	winner := getMediaRelayEndpoint(v.rd, false).relayName
	if slices.Contains(v.listed, at) {
		winner = at
	}
	if len(ranked) > 0 {
		winner = ranked[0].relay
	}
	order := []string{winner}
	for _, s := range ranked {
		order = append(order, s.relay)
	}
	el.left = dedupe(append(order, v.listed...))[1:]
	if len(el.left) > 0 { // if all are silent we stay where it was most likely
		el.left = append(el.left, winner)
	}
	el.held, el.transactionID, el.tried, el.trying, el.staying = true, v.transactionID, nil, false, false
	el.watching = el.watching || at == "" || el.heard.Load()
	el.aim(winner, at)
	el.e.mu.Lock()
	if m := el.e.calls[el.callID]; m != nil {
		m.relayReports.election = &relayElection{transactionID: v.transactionID, others: v.others, listed: v.listed, winner: winner}
	}
	el.e.mu.Unlock()
	el.log.Info().Str("trigger", trigger).Uint32("transaction_id", v.transactionID).Strs("sums_ms", relaySums(ranked)).
		Strs("listed", v.listed).Int("reported", len(v.reports)).Int("others", len(v.others)).Str("winner", winner).
		Str("at", at).Bool("elected", len(ranked) > 0).Int64("since_roster_ms", time.Since(v.rosterAt).Milliseconds()).
		Msg("group relay election")
}

// aim makes name the relay to be at, and waits for a packet over it.
func (el *relayElector) aim(name, at string) {
	el.target, el.stayed = name, name == at
	el.tried = append(el.tried, name)
	el.since.Store(0)
	el.awaiting.Store(at == "")
	el.first.Store(true)
	if el.stayed {
		el.since.Store(time.Now().UnixNano())
	}
}

// next is the relay the media, now at at, has to be at: a name, or "" for what the roster says.
// hold: stay, even if it is not listed. It has to be called again at due, unless that is zero.
func (el *relayElector) next(now time.Time, at string) (target string, hold bool) {
	el.due = time.Time{}
	v := el.view()
	if v == nil {
		return "", false
	}
	if !el.held || el.transactionID != v.transactionID {
		if el.heard.Load() {
			el.stay(v, at)
		} else if until := v.rosterAt.Add(groupElectionWait); !v.complete() && now.Before(until) {
			el.due = until
			return "", true
		} else {
			trigger := "start"
			if el.held {
				trigger = "roster"
			}
			el.elect(v, at, trigger)
		}
	}
	if el.watching {
		el.watch(now, at, v)
	}
	return el.target, el.staying
}

// stay keeps the media at at after v's roster, as long as something arrives there.
func (el *relayElector) stay(v *relayView, at string) {
	el.held, el.transactionID, el.tried, el.left = true, v.transactionID, nil, nil
	el.aim(at, at)
	el.since.Store(v.rosterAt.UnixNano())
	el.staying, el.trying, el.watching = true, false, true
}

// watch ends the wait for a packet, or takes the next relay if there was none for too long, or a
// later report has another one win.
func (el *relayElector) watch(now time.Time, at string, v *relayView) {
	since, last := el.since.Load(), el.last.Load()
	if since != 0 && last >= since {
		// What comes just after a roster can be from before the others left for another relay.
		// From a relay that is not listed they can leave at any time.
		if !el.stayed || el.trying || time.Duration(last-since) >= groupRelaySilence && slices.Contains(v.listed, at) {
			el.watching = false
			return
		}
	} else if el.staying {
		// only silence ends that
	} else if ranked := electRelay(v.listed, v.reports); len(ranked) > 0 && !el.trying && !slices.Contains(el.tried, ranked[0].relay) {
		el.log.Info().Str("trigger", "late report").Uint32("transaction_id", v.transactionID).Strs("sums_ms", relaySums(ranked)).
			Str("winner", ranked[0].relay).Str("at", at).Msg("group relay election")
		el.left = slices.DeleteFunc(el.left, func(name string) bool { return name == ranked[0].relay })
		el.aim(ranked[0].relay, at)
		return
	}
	if since == 0 {
		return
	}
	if until := time.Unix(0, max(since, last)).Add(groupRelaySilence); now.Before(until) {
		el.due = until
		return
	}
	if el.staying {
		el.elect(v, at, "silence")
		el.trying = true
		if el.target != at {
			return
		}
	}
	el.advance(at)
}

// advance takes the next relay to try. After the last we stay.
func (el *relayElector) advance(at string) {
	for len(el.left) > 0 {
		name := el.left[0]
		el.left = el.left[1:]
		if name == at {
			continue
		}
		el.log.Warn().Str("relay_name", at).Str("next", name).
			Msg("nothing of the others arrives over this relay, trying another")
		el.trying = true
		el.aim(name, at)
		return
	}
	el.log.Warn().Str("relay_name", at).Msg("nothing of the others arrives over any relay, staying at this one")
	el.watching = false
}

// moved says that the media is at relay at now; elsewhere than at the target if that could not
// be reached before it started, or is not listed by a newer roster.
func (el *relayElector) moved(at string) {
	if el.target == "" {
		return
	}
	el.target, el.stayed = at, false
	el.awaiting.Store(true)
	el.since.Store(time.Now().UnixNano()) // also if the relay never answers
}

// started is moved for the relay that the media starts at: its answer is waited for.
func (el *relayElector) started(at string) {
	if el.held {
		el.target = at
	}
}

// failed says that the relay name cannot be reached. The media stays at at if that is listed and
// not known to be silent; else the next relay is taken, and with none left what the roster says.
func (el *relayElector) failed(name, at string, listed bool) {
	el.log.Warn().Str("relay_name", name).Msg("the group's relay cannot be reached")
	el.left = slices.DeleteFunc(el.left, func(other string) bool { return other == name })
	if listed && !el.trying {
		el.aim(at, at)
		return
	}
	el.target = ""
	if listed {
		el.target = at
	}
	if listed || len(el.left) > 0 {
		el.advance(at)
	}
}

// accepted is for the receive loop: the relay took our allocate.
func (el *relayElector) accepted() {
	if el.awaiting.Swap(false) {
		el.since.Store(time.Now().UnixNano())
		el.nudge()
	}
}

// packet is for the receive loop: something of a member arrived over the relay we are at, named
// relay.
func (el *relayElector) packet(relay string) {
	now := time.Now().UnixNano()
	if el.awaiting.Load() { // as good as the answer, if that was missed; not over moved's time
		el.since.CompareAndSwap(0, now)
	}
	el.last.Store(now)
	heard := el.heard.Swap(true)
	since := el.since.Load()
	if !el.first.Load() || since == 0 && heard || !el.first.CompareAndSwap(true, false) {
		return
	}
	ev := el.log.Info().Str("relay_name", relay)
	if since != 0 {
		ev = ev.Int64("after_ms", (now-since)/int64(time.Millisecond))
	}
	ev.Msg("group relay election: the first packet of a member arrived")
}
