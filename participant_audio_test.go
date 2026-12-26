package meowcaller

import (
	"bytes"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/purpshell/meowcaller/mlow"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
	"github.com/polymorfa/hypermeow/types"
)

// participantVoice is one member's sending side: MLow at hz through its own SRTP pipeline.
type participantVoice struct {
	pipe  *MediaPipeline
	enc   *mlow.MlowEncoder
	hz    float64
	phase int
}

func newParticipantVoice(t *testing.T, callKey []byte, self, sender types.JID, hz float64) *participantVoice {
	t.Helper()
	ssrc, err := rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(sender.String()), 0)
	if err != nil {
		t.Fatalf("derive sender SSRC: %v", err)
	}
	pipe, err := NewMediaPipeline(callKey, sender.String(), self.String(), ssrc, FrameSamples)
	if err != nil {
		t.Fatalf("sender pipeline: %v", err)
	}
	return &participantVoice{pipe: pipe, enc: mlow.NewMlowEncoder(), hz: hz}
}

func (v *participantVoice) packet(t *testing.T) []byte {
	t.Helper()
	packet, err := v.pipe.ProtectAudio(v.payload(t))
	if err != nil {
		t.Fatalf("protect: %v", err)
	}
	return packet
}

// typedPacket is payload as v's packet seq of another payload type than ProtectAudio's.
func (v *participantVoice) typedPacket(t *testing.T, payloadType uint8, seq uint16, payload []byte) []byte {
	t.Helper()
	packet, err := v.pipe.ProtectRTP(&rtp.RtpHeader{
		PayloadType: payloadType, SequenceNumber: seq, Timestamp: uint32(seq) * FrameSamples, Ssrc: v.pipe.stream.Ssrc,
	}, payload)
	if err != nil {
		t.Fatalf("protect: %v", err)
	}
	return packet
}

// redPayload is main in the SplitRed layer behind copies of the frames before it.
func redPayload(main []byte, redundant ...[]byte) []byte {
	var p []byte
	for i, r := range redundant {
		p = append(p, 0x80|byte(6*(len(redundant)-i)), byte(len(r)))
	}
	p = append(p, 0x00)
	return append(p, slices.Concat(append(redundant, main)...)...)
}

func (v *participantVoice) payload(t *testing.T) []byte {
	t.Helper()
	pcm := make([]float32, FrameSamples)
	for i := range pcm {
		pcm[i] = float32(0.5 * math.Sin(2*math.Pi*v.hz*float64(v.phase)/SampleRate))
		v.phase++
	}
	payload, err := v.enc.Encode(pcm)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return payload
}

// toneLevel is the amplitude of hz in pcm.
func toneLevel(pcm []float32, hz float64) float64 {
	var re, im float64
	for i, s := range pcm {
		sin, cos := math.Sincos(2 * math.Pi * hz * float64(i) / SampleRate)
		re += float64(s) * cos
		im += float64(s) * sin
	}
	return 2 * math.Hypot(re, im) / float64(len(pcm))
}

// audioDelivery is runMedia's inbound audio state around deliverParticipantAudio.
type audioDelivery struct {
	registry *participantReceiveRegistry
	call     *Call
	mixer    *participantAudioMixer
	playout  *audioPlayoutBuffer
	mu       sync.Mutex
	mixing   atomic.Bool
}

func newAudioDelivery(t *testing.T, callKey []byte, self, peer types.JID) *audioDelivery {
	t.Helper()
	registry, err := newParticipantReceiveRegistry("CID", callKey, self.String(), peer.String(), nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	return &audioDelivery{registry: registry, call: &Call{}, mixer: newParticipantAudioMixer(), playout: newAudioPlayoutBuffer()}
}

func (d *audioDelivery) receive(t *testing.T, packet []byte) {
	t.Helper()
	audio, ok := d.registry.DecodeAudio(packet)
	if !ok {
		t.Fatal("authenticated packet was rejected")
	}
	deliverParticipantAudio(d.call, audio, d.mixer, d.playout, &d.mu, &d.mixing, zerolog.Nop())
}

// The callback gets every packet with its sender, before and after the switch to mixing,
// late and repeated ones too, each member's voice separate; its PCM stays as it was.
func TestParticipantAudioCallback(t *testing.T) {
	const peerHz, addedHz = 440.0, 1000.0
	callKey := iota32()
	self, peer := mediaTestJID("111111111111111", 14), mediaTestJID("222222222222222", 0)
	added, pending := mediaTestJID("333333333333333", 43), mediaTestJID("444444444444444", 63)
	d := newAudioDelivery(t, callKey, self, peer)
	peerVoice := newParticipantVoice(t, callKey, self, peer, peerHz)
	addedVoice := newParticipantVoice(t, callKey, self, added, addedHz)

	voices := map[types.JID][]ParticipantAudioFrame{}
	var delivered, copies [][]float32
	d.call.OnParticipantAudio(func(f ParticipantAudioFrame) {
		voices[f.Device] = append(voices[f.Device], f)
		delivered, copies = append(delivered, f.PCM), append(copies, slices.Clone(f.PCM))
	})

	// One member, without a PID yet: not mixing.
	for range 5 {
		d.receive(t, peerVoice.packet(t))
	}
	if got := voices[peer]; len(got) != 5 || got[0].HasPID || got[0].Sender != peer.ToNonAD() {
		t.Fatalf("before the roster: %d frames, first %+v", len(got), got[0])
	}

	// The roster names both with PIDs, and the library mixes from here.
	if err := d.registry.ApplyGroupUpdate(mediaTestGroupUpdate(self, peer, added, pending, 16, true)); err != nil {
		t.Fatalf("apply group update: %v", err)
	}
	d.mixing.Store(shouldStartParticipantMixing(d.registry.ActiveParticipantIDs()))
	if !d.mixing.Load() {
		t.Fatal("two active members do not mix")
	}
	var late []byte
	for i := range 20 {
		packet := peerVoice.packet(t)
		if i == 10 {
			late = packet // overtaken by the next ones
		} else {
			d.receive(t, packet)
		}
		d.receive(t, addedVoice.packet(t))
	}
	d.receive(t, late)
	d.receive(t, late)

	for _, m := range []struct {
		jid        types.JID
		pid        uint32
		own, other float64
		frames     int
	}{{peer, 0, peerHz, addedHz, 26}, {added, 2, addedHz, peerHz, 20}} {
		got := voices[m.jid]
		if len(got) != m.frames {
			t.Fatalf("%s: %d frames, want %d", m.jid, len(got), m.frames)
		}
		ssrc, _ := rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(m.jid.String()), 0)
		last := got[19]
		last.PCM = nil
		if last.Sender != m.jid.ToNonAD() || last.PID != m.pid || !last.HasPID || last.SSRC != ssrc ||
			last.ParticipantID != rtp.FormatE2ESrtpParticipantID(m.jid.String()) {
			t.Errorf("identity %+v, want device %s, PID %d, SSRC %d", last, m.jid, m.pid, ssrc)
		}
		if d := got[1].SequenceNumber - got[0].SequenceNumber; d != 1 {
			t.Errorf("%s: sequence step %d, want 1", m.jid, d)
		}
		if d := got[1].RTPTimestamp - got[0].RTPTimestamp; d != FrameSamples {
			t.Errorf("%s: timestamp step %d, want %d", m.jid, d, FrameSamples)
		}
		var pcm []float32
		for _, f := range got[10:14] {
			pcm = append(pcm, f.PCM...)
		}
		if own, foreign := toneLevel(pcm, m.own), toneLevel(pcm, m.other); own < 0.2 || foreign > own/20 {
			t.Errorf("%s: own tone %.4f, the other member's %.4f", m.jid, own, foreign)
		}
	}
	// 5 before the roster, then the 11th of 20 twice, at the end.
	p := voices[peer]
	if p[24].SequenceNumber != p[25].SequenceNumber || p[24].SequenceNumber != p[14].SequenceNumber+1 {
		t.Errorf("late packet's sequence numbers %d, %d after %d", p[24].SequenceNumber, p[25].SequenceNumber, p[14].SequenceNumber)
	}

	if !slices.EqualFunc(delivered, copies, slices.Equal[[]float32]) {
		t.Error("a delivered PCM slice changed after later packets")
	}
}

// The mixer and the direct playout get the same audio with a callback as without one,
// each only in its own mode; without a call nothing fails.
func TestParticipantAudioCallbackIsAdditive(t *testing.T) {
	frame := func(i int) decodedParticipantAudio {
		pcm := make([]float32, FrameSamples)
		for j := range pcm {
			pcm[j] = float32(i+1) / 100
		}
		return decodedParticipantAudio{ParticipantID: "a", Sequence: uint16(i), Timestamp: uint32(i * FrameSamples), PCM: pcm}
	}
	run := func(mixing, callback bool) (sunk, mixed [][]float32) {
		sink := &playoutTestSink{}
		d := &audioDelivery{call: &Call{sink: sink}, mixer: newParticipantAudioMixer(), playout: newAudioPlayoutBuffer()}
		d.mixing.Store(mixing)
		n := 0
		if callback {
			d.call.OnParticipantAudio(func(ParticipantAudioFrame) { n++ })
		}
		for i := range 4 {
			deliverParticipantAudio(d.call, frame(i), d.mixer, d.playout, &d.mu, &d.mixing, zerolog.Nop())
		}
		if callback && n != 4 {
			t.Errorf("mixing %v: %d callbacks for 4 packets", mixing, n)
		}
		for {
			chunk, ok := d.mixer.MixChunk()
			if !ok {
				return sink.frames, mixed
			}
			mixed = append(mixed, chunk)
		}
	}
	equal := func(a, b [][]float32) bool { return slices.EqualFunc(a, b, slices.Equal[[]float32]) }
	for _, mixing := range []bool{false, true} {
		sunk, mixed := run(mixing, false)
		if (len(sunk) > 0) == mixing || (len(mixed) > 0) != mixing {
			t.Fatalf("mixing %v: %d frames to the sink, %d chunks mixed", mixing, len(sunk), len(mixed))
		}
		sunkWith, mixedWith := run(mixing, true)
		if !equal(sunk, sunkWith) || !equal(mixed, mixedWith) {
			t.Errorf("mixing %v: the callback changed the call's own audio", mixing)
		}
	}
	var mu sync.Mutex
	var mixing atomic.Bool
	deliverParticipantAudio(nil, frame(0), newParticipantAudioMixer(), newAudioPlayoutBuffer(), &mu, &mixing, zerolog.Nop())
}

// The callback may be set, replaced and dropped while packets arrive and the call
// switches to mixing (-race).
func TestParticipantAudioCallbackConcurrentSwitch(t *testing.T) {
	d := &audioDelivery{call: &Call{sink: &playoutTestSink{}}, mixer: newParticipantAudioMixer(), playout: newAudioPlayoutBuffer()}
	var n atomic.Int32
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 200 {
			deliverParticipantAudio(d.call, decodedParticipantAudio{ParticipantID: "a", Timestamp: uint32(i * FrameSamples),
				PCM: make([]float32, FrameSamples)}, d.mixer, d.playout, &d.mu, &d.mixing, zerolog.Nop())
		}
	})
	wg.Go(func() {
		for range 50 {
			d.call.OnParticipantAudio(func(ParticipantAudioFrame) { n.Add(1) })
			d.call.OnParticipantAudio(nil)
		}
		d.mu.Lock()
		_ = d.playout.Drain(nil)
		d.mixing.Store(true)
		d.mu.Unlock()
	})
	wg.Wait()
}

// MLow on its own payload type (122) is a member's voice like the shared type's (120).
func TestSeparateMlowPayloadTypeIsHeard(t *testing.T) {
	const hz = 440.0
	callKey := iota32()
	self, peer := mediaTestJID("111111111111111", 14), mediaTestJID("222222222222222", 0)
	d := newAudioDelivery(t, callKey, self, peer)
	voice := newParticipantVoice(t, callKey, self, peer, hz)
	var pcm []float32
	d.call.OnParticipantAudio(func(f ParticipantAudioFrame) { pcm = append(pcm, f.PCM...) })
	for i := range 10 {
		packet := voice.typedPacket(t, rtp.RtpPayloadTypeMlow, uint16(i+1), voice.payload(t))
		if parsed, ok := rtp.ParseRtpHeader(packet); !ok || classifyMediaPayload(parsed) != mediaPayloadAudio {
			t.Fatalf("payload type %d is not audio", parsed.PayloadType)
		}
		d.receive(t, packet)
	}
	if level := toneLevel(pcm[5*FrameSamples:9*FrameSamples], hz); level < 0.2 {
		t.Errorf("tone level %.4f, want the member's voice", level)
	}
}

// A member's stream sounds the same whether its frames come bare (type 120) or in the RED
// layer (type 121), with any number of redundant blocks, and the switch there and back
// leaves no trace but in the log. A malformed RED payload is a silent frame.
func TestRedPayloadTypeIsOneStream(t *testing.T) {
	callKey := iota32()
	self, peer := mediaTestJID("111111111111111", 14), mediaTestJID("222222222222222", 0)
	voice := newParticipantVoice(t, callKey, self, peer, 440)
	var log bytes.Buffer
	registry, err := newParticipantReceiveRegistry("CID", callKey, self.String(), peer.String(), nil,
		WithLogger(zerolog.New(&log).Level(zerolog.DebugLevel)), WithJIDFormatter(func(types.JID) string { return "someone" }))
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	log.Reset()
	seq := uint16(0)
	decode := func(payloadType uint8, payload []byte) []float32 {
		t.Helper()
		seq++
		audio, ok := registry.DecodeAudio(voice.typedPacket(t, payloadType, seq, payload))
		if !ok {
			t.Fatal("authenticated packet was rejected")
		}
		return audio.PCM
	}
	const bare, red = rtp.RtpPayloadTypeOpus, rtp.RtpPayloadTypeMlowRed
	ref := mlow.NewMlowDecoder()
	var frames [][]byte
	for i, blocks := range []int{-1, -1, 0, 1, 2, 3, 2, 0, -1, -1} {
		frame := voice.payload(t)
		payloadType, payload := bare, frame
		if blocks >= 0 {
			payloadType, payload = red, redPayload(frame, frames[max(0, i-blocks):]...)
		}
		frames = append(frames, frame)
		if got, want := decode(payloadType, payload), ref.Decode(frame); len(want) != FrameSamples || !slices.Equal(got, want) {
			t.Fatalf("frame %d with %d redundant blocks: %d samples, unlike the bare frame's", i, blocks, len(got))
		}
	}
	if n := strings.Count(log.String(), "payload type changed"); n != 3 || strings.Count(log.String(), "\n") != n ||
		!strings.Contains(log.String(), `"from":120,"to":121,"first_byte":"00"`) || strings.Contains(log.String(), "222222222222222") {
		t.Errorf("want the type's first value and two changes logged, without a number:\n%s", &log)
	}

	// Several frames in one container (0x92) inside the RED layer.
	a, b := voice.payload(t), voice.payload(t)
	container := slices.Concat([]byte{0x92, 2, byte(len(a))}, a, b)
	want := append(ref.Decode(a), ref.Decode(b)...)
	if got := decode(red, redPayload(container, frames[len(frames)-1])); !slices.Equal(got, want) {
		t.Errorf("container in the RED layer: %d samples, want %d", len(got), len(want))
	}
	for _, payload := range [][]byte{{0x86}, {0x86, 200, 0x00, 0x50, 1, 2}, {0x86, 2, 0x00, 1, 2}} {
		if got := decode(red, payload); !slices.Equal(got, make([]float32, FrameSamples)) {
			t.Errorf("malformed RED payload % x: %d samples, want a silent frame", payload, len(got))
		}
	}
	frame := voice.payload(t)
	if !slices.Equal(decode(red, redPayload(frame)), ref.Decode(frame)) {
		t.Error("malformed payloads changed the stream after them")
	}

	// Malformed payloads are reported once each hundred, with the first byte.
	malformed := regexp.MustCompile(`"level":"warn".*"malformed":\d+,"first_byte":"86"`)
	for range 147 { // 150 with the three above
		decode(red, []byte{0x86, 200, 0x00, 0x50, 1, 2})
	}
	if strings.Count(log.String(), `"level":"warn"`) != 2 || len(malformed.FindAllString(log.String(), -1)) != 2 {
		t.Errorf("want 2 warnings for 150 malformed payloads:\n%s", &log)
	}
}

// Two members who send in the RED layer (a copy of the last frame before the new one, or
// the bare main marker) are both heard, each alone and in the mix.
func TestTwoRedundantSendersAreHeard(t *testing.T) {
	const peerHz, addedHz = 440.0, 1000.0
	callKey := iota32()
	self, peer := mediaTestJID("111111111111111", 14), mediaTestJID("222222222222222", 0)
	added, pending := mediaTestJID("333333333333333", 43), mediaTestJID("444444444444444", 63)
	d := newAudioDelivery(t, callKey, self, peer)
	if err := d.registry.ApplyGroupUpdate(mediaTestGroupUpdate(self, peer, added, pending, 16, true)); err != nil {
		t.Fatalf("apply group update: %v", err)
	}
	d.mixing.Store(shouldStartParticipantMixing(d.registry.ActiveParticipantIDs()))
	heard := map[types.JID][]float32{}
	d.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard[f.Device] = append(heard[f.Device], f.PCM...) })

	peerVoice := newParticipantVoice(t, callKey, self, peer, peerHz)
	addedVoice := newParticipantVoice(t, callKey, self, added, addedHz)
	var mixed []float32
	last := peerVoice.payload(t)
	for seq := range uint16(20) {
		main := peerVoice.payload(t)
		d.receive(t, peerVoice.typedPacket(t, rtp.RtpPayloadTypeMlowRed, seq, redPayload(main, last)))
		last = main
		d.receive(t, addedVoice.typedPacket(t, rtp.RtpPayloadTypeMlowRed, seq, redPayload(addedVoice.payload(t))))
		for {
			chunk, ok := d.mixer.MixChunk()
			if !ok {
				break
			}
			mixed = append(mixed, chunk...)
		}
	}
	for _, m := range []struct {
		jid        types.JID
		own, other float64
	}{{peer, peerHz, addedHz}, {added, addedHz, peerHz}} {
		pcm := heard[m.jid]
		if len(pcm) != 20*FrameSamples {
			t.Errorf("%s: %d samples for 20 packets, want %d", m.jid, len(pcm), 20*FrameSamples)
			continue
		}
		pcm = pcm[10*FrameSamples : 14*FrameSamples]
		if own, foreign := toneLevel(pcm, m.own), toneLevel(pcm, m.other); own < 0.2 || foreign > own/20 {
			t.Errorf("%s: own tone %.4f, the other member's %.4f", m.jid, own, foreign)
		}
	}
	if len(mixed) < 14*FrameSamples {
		t.Fatalf("%d samples mixed", len(mixed))
	}
	mixed = mixed[10*FrameSamples : 14*FrameSamples]
	if a, b := toneLevel(mixed, peerHz), toneLevel(mixed, addedHz); a < 0.1 || b < 0.1 {
		t.Errorf("mix has tones %.4f and %.4f, want both", a, b)
	}
}
