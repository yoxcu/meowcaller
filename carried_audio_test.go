package meowcaller

import (
	"bytes"
	"encoding/binary"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/types"
	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/rs/zerolog"
)

// plainAudio is v's next audio packet as another packet carries it: RTP header and
// payload, neither encrypted nor tagged.
func (v *participantVoice) plainAudio(t *testing.T, seq uint16, ssrc uint32) []byte {
	t.Helper()
	return carriedAudio(rtp.RtpPayloadTypeOpus, seq, ssrc, v.payload(t))
}

func carriedAudio(payloadType uint8, seq uint16, ssrc uint32, payload []byte) []byte {
	header := rtp.RtpHeader{PayloadType: payloadType, SequenceNumber: seq, Timestamp: uint32(seq) * FrameSamples, Ssrc: ssrc}
	return append(rtp.EncodeRtpHeader(&header), payload...)
}

// carrier is one packet of sender's stream in slot with audio behind media.
func carrier(t *testing.T, keys srtp.E2eSrtpKeys, sender types.JID, slot uint32, payloadType uint8, seq uint16, media, audio []byte) []byte {
	t.Helper()
	id := rtp.FormatE2ESrtpParticipantID(sender.String())
	ssrc, err := rtp.DeriveWasmParticipantSsrc("CID", id, slot)
	if err != nil {
		t.Fatalf("derive carrier SSRC: %v", err)
	}
	packet := rtp.EncodeRtpHeader(&rtp.RtpHeader{
		Marker: true, PayloadType: payloadType, SequenceNumber: seq, Ssrc: ssrc,
		VideoExtension: &rtp.VideoRtpExtension{MediaFrameInfo: 0x21},
	})
	binary.BigEndian.PutUint16(packet[14:], binary.BigEndian.Uint16(packet[14:])+1)
	packet = append(packet, 0x71, byte(len(media)>>8), byte(len(media)), 0)
	sealed, err := srtp.CryptPayload(&keys, ssrc, seq, 0, append(slices.Clone(media), audio...))
	if err != nil {
		t.Fatalf("encrypt carrier: %v", err)
	}
	return srtp.AppendWarpMITag(keys.AuthKey[:], append(packet, sealed...), 0, srtp.WarpMITagLen)
}

// A group participant's voice inside a video or an otherwise unread packet is decoded as if
// it had come alone, once, and only in its own sender's packets; the video is without it.
func TestAudioCarriedByOtherPackets(t *testing.T) {
	const fecSlot, fecType = 3, 103
	callKey := iota32()
	self, peer := mediaTestJID("111111111111111", 14), mediaTestJID("222222222222222", 0)
	added, pending := mediaTestJID("333333333333333", 43), mediaTestJID("444444444444444", 63)
	registry, err := newParticipantReceiveRegistry("CID", callKey, self.String(), peer.String(), nil)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	ssrcOf := func(jid types.JID) uint32 {
		ssrc, _ := rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(jid.String()), 0)
		return ssrc
	}
	keysOf := func(jid types.JID) srtp.E2eSrtpKeys {
		keys, err := srtp.DeriveE2eKeys(callKey, rtp.FormatE2ESrtpParticipantID(jid.String()))
		if err != nil {
			t.Fatal(err)
		}
		return keys
	}
	voice := newParticipantVoice(t, callKey, self, added, 1000)
	slice := []byte{0x41, 1, 2, 3}

	// In a 1:1 call the payload stays as it was.
	one := newParticipantVoice(t, callKey, self, peer, 440).plainAudio(t, 7, ssrcOf(peer))
	media, ok := registry.UnprotectVideo(carrier(t, keysOf(peer), peer, rtp.VideoSlotWord, rtp.RtpPayloadTypeH264, 1, slice, one), false)
	if !ok || media.Audio != nil || !bytes.Equal(media.Payload, append(slices.Clone(slice), one...)) {
		t.Fatalf("1:1 video with audio: ok %t, audio %v, %d payload bytes", ok, media.Audio != nil, len(media.Payload))
	}

	if err = registry.ApplyGroupUpdate(mediaTestGroupUpdate(self, peer, added, pending, 16, true)); err != nil {
		t.Fatalf("apply group update: %v", err)
	}
	video := func(seq uint16, audio []byte) unprotectedParticipantMedia {
		t.Helper()
		got, ok := registry.UnprotectVideo(carrier(t, keysOf(added), added, rtp.VideoSlotWord, rtp.RtpPayloadTypeH264, seq, slice, audio), true)
		if !ok || !bytes.Equal(got.Payload, slice) {
			t.Fatalf("video packet %d: ok %t, payload %x, want %x", seq, ok, got.Payload, slice)
		}
		return got
	}
	var pcm []float32
	first := voice.plainAudio(t, 10, ssrcOf(added))
	for i, seq := range []uint16{10, 11, 12, 13} {
		audio := first
		if i > 1 { // in the RED layer
			audio = carriedAudio(rtp.RtpPayloadTypeMlowRed, seq, ssrcOf(added), redPayload(voice.payload(t)))
		} else if i > 0 {
			audio = voice.plainAudio(t, seq, ssrcOf(added))
		}
		var got *decodedParticipantAudio
		if i%2 == 0 {
			got = video(uint16(i+1), audio).Audio
		} else {
			got = registry.UnprotectAuxiliary(carrier(t, keysOf(added), added, fecSlot, fecType, uint16(i+1), slice, audio))
		}
		if got == nil || got.Sequence != seq || got.SSRC != ssrcOf(added) || got.DeviceJID != added || !got.HasPID {
			t.Fatalf("carried audio %d = %+v", seq, got)
		}
		pcm = append(pcm, got.PCM...)
	}
	if len(pcm) != 4*FrameSamples {
		t.Fatalf("%d samples for 4 carried packets", len(pcm))
	}
	if level := toneLevel(pcm[FrameSamples:], 1000); level < 0.2 {
		t.Errorf("carried voice has its tone at %.3f", level)
	}
	if got := video(5, first).Audio; got != nil {
		t.Error("a repeated audio packet was decoded again")
	}
	if got := video(6, voice.plainAudio(t, 20, ssrcOf(peer))).Audio; got != nil {
		t.Error("one member's packet spoke for another")
	}

	// A packet sent alone counts too.
	alone := voice.packet(t)
	audio, ok := registry.DecodeAudio(alone)
	if !ok {
		t.Fatal("audio sent alone was rejected")
	}
	if got := video(7, voice.plainAudio(t, audio.Sequence, ssrcOf(added))).Audio; got != nil {
		t.Error("audio already heard alone was decoded again")
	}
}

// In a running group call the voice inside a member's video and video FEC packets reaches
// OnParticipantAudio, its picture OnParticipantVideoFrame, and a key frame request for the
// member goes to its video stream.
func TestGroupCallReadsCarriedAudio(t *testing.T) {
	mt := newMoveTest(t)
	heard, seen := make(chan ParticipantAudioFrame, 8), make(chan ParticipantVideoFrame, 8)
	mt.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f })
	mt.call.OnParticipantVideoFrame(func(f ParticipantVideoFrame) { seen <- f })
	relayed := mt.start()
	mt.roster(2, true, "")

	id := rtp.FormatE2ESrtpParticipantID(mt.member.String())
	keys, err := srtp.DeriveE2eKeysFromRaw(iota32(), id)
	if err != nil {
		t.Fatal(err)
	}
	ssrc, _ := rtp.DeriveWasmParticipantSsrc("CID", id, 0)
	voice := newParticipantVoice(t, iota32(), mt.self, mt.member, 440)
	idr := []byte{0x65, 1, 2, 3}
	relayed.toUs <- carrier(t, keys, mt.member, rtp.VideoSlotWord, rtp.RtpPayloadTypeH264, 1, idr, voice.plainAudio(t, 1, ssrc))
	relayed.toUs <- carrier(t, keys, mt.member, 3, 103, 1, idr, voice.plainAudio(t, 2, ssrc))
	for seq := uint16(1); seq <= 2; seq++ {
		select {
		case f := <-heard:
			if f.Device != mt.member || f.SequenceNumber != seq {
				t.Fatalf("heard packet %d of %v, want %d", f.SequenceNumber, f.Device, seq)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("carried audio %d was not heard", seq)
		}
	}
	var picture ParticipantVideoFrame
	select {
	case picture = <-seen:
	case <-time.After(5 * time.Second):
		t.Fatal("no picture")
	}
	if want := append([]byte{0, 0, 0, 1}, idr...); !bytes.Equal(picture.AccessUnit, want) || picture.Device != mt.member {
		t.Fatalf("picture %x of %v, want %x", picture.AccessUnit, picture.Device, want)
	}

	if err := mt.call.RequestParticipantKeyframe(picture.SSRC); err != nil {
		t.Fatal(err)
	}
	relayed.toUs <- carrier(t, keys, mt.member, rtp.VideoSlotWord, rtp.RtpPayloadTypeH264, 2, idr, nil)
	member := mt.memberSide()
	for deadline := time.Now().Add(5 * time.Second); ; {
		if time.Now().After(deadline) {
			t.Fatal("no key frame request went to the member")
		}
		p := relayed.next(t)
		if relay.ClassifyRelayPacket(p) != relay.RelayPacketRtcp {
			continue
		}
		from, _ := rtp.ParseRtcpSenderSsrc(p)
		if plain, _, ok := member.UnprotectSRTCP(from, p); ok && rtp.RtcpRequestsKeyframe(plain, picture.SSRC) {
			return
		}
	}
}

// A 1:1 call whose roster names only the peer, with a PID, is still a 1:1 call: the audio in
// its video and FEC packets is not read, its picture stays as it came, and one line says so.
func TestPeerOnlyCallLeavesCarriedAudio(t *testing.T) {
	mt := newMoveTest(t)
	var told atomic.Int32
	mt.eng.c.log = zerolog.New(io.Discard).Hook(zerolog.HookFunc(func(_ *zerolog.Event, _ zerolog.Level, msg string) {
		if msg == "a video packet of a 1:1 call carries audio, which is not read there" {
			told.Add(1)
		}
	}))
	heard, seen := make(chan ParticipantAudioFrame, 8), make(chan ParticipantVideoFrame, 8)
	mt.call.OnParticipantAudio(func(f ParticipantAudioFrame) { heard <- f })
	mt.call.OnParticipantVideoFrame(func(f ParticipantVideoFrame) { seen <- f })
	mt.eng.calls["CID"].peerOnly = true // as a dialled 1:1 call's first roster leaves it
	relayed := mt.start()
	mt.roster(2, true, "")

	id := rtp.FormatE2ESrtpParticipantID(mt.member.String())
	keys, err := srtp.DeriveE2eKeysFromRaw(iota32(), id)
	if err != nil {
		t.Fatal(err)
	}
	ssrc, _ := rtp.DeriveWasmParticipantSsrc("CID", id, 0)
	voice := newParticipantVoice(t, iota32(), mt.self, mt.member, 440)
	idr := []byte{0x65, 1, 2, 3}
	relayed.toUs <- carrier(t, keys, mt.member, 3, 103, 1, idr, voice.plainAudio(t, 1, ssrc))
	for seq := uint16(1); seq <= 2; seq++ {
		audio := voice.plainAudio(t, seq+1, ssrc)
		relayed.toUs <- carrier(t, keys, mt.member, rtp.VideoSlotWord, rtp.RtpPayloadTypeH264, seq, idr, audio)
		select {
		case f := <-seen:
			if want := slices.Concat([]byte{0, 0, 0, 1}, idr, audio); !bytes.Equal(f.AccessUnit, want) || !f.HasPID {
				t.Fatalf("picture %x (PID %t), want %x", f.AccessUnit, f.HasPID, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no picture")
		}
	}
	if len(heard) != 0 {
		t.Error("audio inside a 1:1 call's video or FEC packets was read")
	}
	if n := told.Load(); n != 1 {
		t.Errorf("%d lines about it, want 1", n)
	}
}

// The audio stream's rollover counter follows audio that only other packets carried.
func TestCarriedAudioAdvancesRollover(t *testing.T) {
	callKey := iota32()
	pipe, err := NewMediaPipeline(callKey, "1:1@lid", "2:1@lid", 1, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	for _, seq := range []uint16{65534, 65535, 0, 1} {
		if !pipe.acceptCarried(seq) {
			t.Fatalf("carried %d refused", seq)
		}
	}
	keys, err := srtp.DeriveE2eKeys(callKey, rtp.FormatE2ESrtpParticipantID("2:1@lid"))
	if err != nil {
		t.Fatal(err)
	}
	packet := rtp.EncodeRtpHeader(&rtp.RtpHeader{PayloadType: 120, SequenceNumber: 2, Ssrc: 1})
	sealed, err := srtp.CryptPayload(&keys, 1, 2, 1, []byte{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, got, ok := pipe.UnprotectAudio(srtp.AppendWarpMITag(keys.AuthKey[:], append(packet, sealed...), 1, srtp.WarpMITagLen)); !ok || !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatal("audio sent alone after a wrap of carried audio was not read")
	}
	var fresh MediaPipeline
	fresh.recvRoc.CommitRoc(0, 1)
	if fresh.acceptCarried(65000) {
		t.Error("a packet from before the stream's start was accepted")
	}
}

func TestSequenceWindow(t *testing.T) {
	var w sequenceWindow
	for _, c := range []struct {
		seq uint16
		new bool
	}{{65530, true}, {65530, false}, {65534, true}, {65532, true}, {65532, false}, {3, true}, {65534, false}, {2, true},
		{200, true}, {3, true}, {200, true}, {137, true}, {137, false}} {
		if got := w.take(c.seq); got != c.new {
			t.Fatalf("take(%d) = %t, want %t", c.seq, got, c.new)
		}
	}
}
