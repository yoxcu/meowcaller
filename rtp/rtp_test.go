package rtp

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

type rtpKat struct {
	Inputs struct {
		SSRC    uint32 `json:"ssrc"`
		Payload string `json:"payload"`
	} `json:"inputs"`
	Rtp struct {
		SpeechHeader16       string `json:"speechHeader16"`
		DtxHeader20          string `json:"dtxHeader20"`
		AndroidVideoHeader28 string `json:"androidVideoHeader28"`
		EstimateSpeech12     uint64 `json:"estimateSpeech12"`
		EstimateDtx1         uint64 `json:"estimateDtx1"`
		EstimatePriming2     uint64 `json:"estimatePriming2"`
	} `json:"rtp"`
	Rtcp struct {
		NowMs      uint64 `json:"nowMs"`
		RemoteSsrc uint32 `json:"remoteSsrc"`
		Stats      struct {
			PacketsSent  uint32 `json:"packetsSent"`
			OctetsSent   uint32 `json:"octetsSent"`
			RtpTimestamp uint32 `json:"rtpTimestamp"`
		} `json:"stats"`
		Compact208   string `json:"compact208"`
		Compact209   string `json:"compact209"`
		SenderReport string `json:"senderReport"`
	} `json:"rtcp"`
}

func loadKat(t *testing.T) rtpKat {
	t.Helper()
	raw, err := os.ReadFile("testdata/kats.json")
	if err != nil {
		t.Fatalf("read kats.json: %v", err)
	}
	var k rtpKat
	if err := json.Unmarshal(raw, &k); err != nil {
		t.Fatalf("parse kats.json: %v", err)
	}
	return k
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

func u32ptr(v uint32) *uint32 { return &v }

// TestEncodeHeadersMatchKAT checks the 16-byte speech and 20-byte DTX header encodings.
func TestEncodeHeadersMatchKAT(t *testing.T) {
	k := loadKat(t)
	speech := RtpHeader{Marker: true, PayloadType: 120, SequenceNumber: 1, Timestamp: 0, Ssrc: k.Inputs.SSRC}
	if got := hex.EncodeToString(EncodeRtpHeader(&speech)); got != k.Rtp.SpeechHeader16 {
		t.Errorf("speechHeader16 = %s, want %s", got, k.Rtp.SpeechHeader16)
	}
	dtx := RtpHeader{Marker: false, PayloadType: 120, SequenceNumber: 2, Timestamp: 320, Ssrc: k.Inputs.SSRC, ExtensionWord: u32ptr(0x30010000)}
	if got := hex.EncodeToString(EncodeRtpHeader(&dtx)); got != k.Rtp.DtxHeader20 {
		t.Errorf("dtxHeader20 = %s, want %s", got, k.Rtp.DtxHeader20)
	}
}

// TestParseRoundTripsFixedFields encodes then parses a header and compares the fixed fields.
func TestParseRoundTripsFixedFields(t *testing.T) {
	h := RtpHeader{Marker: true, PayloadType: 120, SequenceNumber: 0x1234, Timestamp: 0xdeadbeef, Ssrc: 0x01020304}
	b := EncodeRtpHeader(&h)
	if n, ok := RtpHeaderByteLength(b); !ok || n != 16 {
		t.Errorf("RtpHeaderByteLength = (%d, %v), want (16, true)", n, ok)
	}
	got, ok := ParseRtpHeader(b)
	if !ok || got != h {
		t.Errorf("ParseRtpHeader = (%+v, %v), want (%+v, true)", got, ok, h)
	}
}

func TestVideoHeaderMatchesAndroidCapture(t *testing.T) {
	k := loadKat(t)
	header := RtpHeader{
		Marker:         true,
		PayloadType:    RtpPayloadTypeH264,
		SequenceNumber: 1,
		Timestamp:      114120,
		Ssrc:           0x49c5fb8c,
		VideoExtension: &VideoRtpExtension{
			MediaFrameInfo:    0x09,
			InitialBandwidth:  0,
			ShortOffset:       29,
			TransportSequence: 0x0c3f,
		},
	}
	if got := hex.EncodeToString(EncodeRtpHeader(&header)); got != k.Rtp.AndroidVideoHeader28 {
		t.Errorf("androidVideoHeader28 = %s, want %s", got, k.Rtp.AndroidVideoHeader28)
	}
	if n, ok := RtpHeaderByteLength(EncodeRtpHeader(&header)); !ok || n != WhatsappVideoRtpHeaderSize {
		t.Errorf("video header length = (%d, %v), want (%d, true)", n, ok, WhatsappVideoRtpHeaderSize)
	}
}

// The fast RR is the element a phone sent, behind the other ones, and changes nothing else.
func TestFastRR(t *testing.T) {
	header := RtpHeader{PayloadType: RtpPayloadTypeH264, VideoExtension: &VideoRtpExtension{
		MediaFrameInfo: 0x20, TransportSequence: 0x0102}}
	without := EncodeRtpHeader(&header)
	header.VideoExtension.FastRR = &FastRR{Rate: 149345, Capacity: 1170511, State: 1}
	with := EncodeRtpHeader(&header)
	if got, want := hex.EncodeToString(without[12:]), "debe00033020510000610000910102"+"00"; got != want {
		t.Errorf("without one: %s, want %s", got, want)
	}
	if got, want := hex.EncodeToString(with[12:]), "debe00063020510000610000910102"+"d8090247610011dc4f01"+"000000"; got != want {
		t.Errorf("with one: %s, want %s", got, want)
	}
	if !bytes.Equal(with[:12], without[:12]) {
		t.Errorf("the fixed header changed: %x, %x", with[:12], without[:12])
	}
	if n, ok := RtpHeaderByteLength(with); !ok || n != len(with) {
		t.Errorf("header length %d, %t, want %d", n, ok, len(with))
	}
	if h, ok := ParseRtpHeader(with); !ok || h.VideoExtension == nil || h.VideoExtension.TransportSequence != 0x0102 {
		t.Errorf("our own header reads as %+v", h.VideoExtension)
	}
	frame := uint16(7)
	header.VideoExtension.FrameNumber = &frame
	header.VideoExtension.FastRR = &FastRR{Rate: 1 << 25}
	if got, want := hex.EncodeToString(EncodeRtpHeader(&header)[12:]), "debe0006"+"32200007510000610000910102"+"d809ffffff0000000000"+"00"; got != want {
		t.Errorf("a rate of more than 24 bits: %s, want %s", got, want)
	}
}

func TestVideoStreamUsesOneTimestampPerAccessUnit(t *testing.T) {
	stream := NewVideoRtpStream(0x11223344, 4500)
	first := stream.NextPacket(false, VideoMediaFrameInfoIDR)
	second := stream.NextPacket(true, VideoMediaFrameInfoIDR)
	third := stream.NextPacket(true, VideoMediaFrameInfoDelta)

	if first.Timestamp != 0 || second.Timestamp != 0 || third.Timestamp != 4500 {
		t.Errorf("timestamps = (%d, %d, %d), want (0, 0, 4500)", first.Timestamp, second.Timestamp, third.Timestamp)
	}
	if first.SequenceNumber != 1 || second.SequenceNumber != 2 || third.SequenceNumber != 3 {
		t.Errorf("sequences = (%d, %d, %d), want (1, 2, 3)", first.SequenceNumber, second.SequenceNumber, third.SequenceNumber)
	}
	if first.Marker || !second.Marker || !third.Marker {
		t.Errorf("markers = (%v, %v, %v), want (false, true, true)", first.Marker, second.Marker, third.Marker)
	}
	if first.VideoExtension == nil || second.VideoExtension == nil || third.VideoExtension == nil {
		t.Fatal("video extension missing")
	}
	if first.VideoExtension.TransportSequence != 0 ||
		second.VideoExtension.TransportSequence != 1 ||
		third.VideoExtension.TransportSequence != 2 {
		t.Errorf("transport sequences = (%d, %d, %d), want (0, 1, 2)",
			first.VideoExtension.TransportSequence,
			second.VideoExtension.TransportSequence,
			third.VideoExtension.TransportSequence)
	}
	if stream.RtpTimestamp() != 4500 {
		t.Errorf("last RTP timestamp = %d, want 4500", stream.RtpTimestamp())
	}
}

// The frame info counts at any length and whatever stands beside it.
func TestFrameOrientation(t *testing.T) {
	for _, test := range []struct {
		name, extension string // from the profile on, "": no extension
		want            int
	}{
		{"delta frame", "debe0002" + "3020" + "510000610000", 0},
		{"every value", "debe0002" + "3021" + "510000610000", 1},
		{"every value", "debe0002" + "3022" + "510000610000", 2},
		{"every value", "debe0002" + "3033" + "510000610000", 3},
		{"key frame", "debe0002" + "300b" + "510000610002", 3},
		{"alone", "debe0001" + "302100" + "00", 1},
		{"two bytes", "debe0001" + "312100" + "00", 1},
		{"three bytes", "debe0001" + "32210001", 1},
		{"six bytes", "debe0002" + "3521aabbccddee" + "00", 1},
		{"behind the others", "debe0003" + "510000" + "710010" + "610000" + "3023" + "00", 3},
		{"before a truncated one", "debe0001" + "3021" + "6f00", 1},
		{"truncated itself", "debe0001" + "0000" + "3f01", -1},
		{"the short form of two", "debe0002" + "32220001" + "3021" + "0000", 1},
		{"no frame info", "debe0001" + "610000" + "00", -1},
		{"RFC 8285's profile", "bede0001" + "3021" + "0000", -1},
		{"no extension", "", -1},
	} {
		first := "90"
		if test.extension == "" {
			first = "80"
		}
		packet := mustHex(t, first+"6100010003e77e0ba3152b"+test.extension)
		if got := FrameOrientation(packet); got != test.want {
			t.Errorf("%s (%s): orientation %d, want %d", test.name, test.extension, got, test.want)
		}
	}
}

func TestParseCapturedVideoOrientationWithoutTransportSequence(t *testing.T) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/2af70f9b5f88de1ab3b9ba5e9ecda8687810f498/datasheets/group-video-reactions.md#L109-L117
	packet := mustHex(t, "906100010003e77e0ba3152bdebe0002300b510000610002")
	header, ok := ParseRtpHeader(packet)
	if !ok {
		t.Fatal("captured RTP header was rejected")
	}
	if header.VideoExtension == nil {
		t.Fatal("captured orientation metadata was discarded")
	}
	if got := FrameOrientation(packet); got != 3 {
		t.Fatalf("captured display orientation = %d, want 3", got)
	}
}

func TestVideoStreamMatchesCapturedWebFrameMetadata(t *testing.T) {
	stream := NewVideoRtpStream(0x11223344, 4500)
	first := EncodeRtpHeader(ptrRtpHeader(stream.NextPacket(false, 0x08)))
	second := EncodeRtpHeader(ptrRtpHeader(stream.NextPacket(true, 0x08)))
	third := EncodeRtpHeader(ptrRtpHeader(stream.NextPacket(true, 0x20)))

	_, firstExtension, ok := RtpExtensionProfileAndData(first)
	if !ok {
		t.Fatal("first packet has no RTP extension")
	}
	_, secondExtension, ok := RtpExtensionProfileAndData(second)
	if !ok {
		t.Fatal("second packet has no RTP extension")
	}
	_, thirdExtension, ok := RtpExtensionProfileAndData(third)
	if !ok {
		t.Fatal("third packet has no RTP extension")
	}

	if got, want := hex.EncodeToString(firstExtension), "32080001510000610000910000000000"; got != want {
		t.Errorf("first extension = %s, want %s", got, want)
	}
	if got, want := hex.EncodeToString(secondExtension), "300851000061000091000100"; got != want {
		t.Errorf("second extension = %s, want %s", got, want)
	}
	if got, want := hex.EncodeToString(thirdExtension), "32200002510000610000910002000000"; got != want {
		t.Errorf("third extension = %s, want %s", got, want)
	}
}

func ptrRtpHeader(header RtpHeader) *RtpHeader {
	return &header
}

// TestEstimateWireBytesMatchKAT checks the on-wire size estimator for speech/DTX/priming.
func TestEstimateWireBytesMatchKAT(t *testing.T) {
	k := loadKat(t)
	payload := mustHex(t, k.Inputs.Payload)
	if got := EstimateSrtpRtpWireBytes(payload); uint64(got) != k.Rtp.EstimateSpeech12 {
		t.Errorf("estimateSpeech12 = %d, want %d", got, k.Rtp.EstimateSpeech12)
	}
	if got := EstimateSrtpRtpWireBytes([]byte{0x10}); uint64(got) != k.Rtp.EstimateDtx1 {
		t.Errorf("estimateDtx1 = %d, want %d", got, k.Rtp.EstimateDtx1)
	}
	if got := EstimateSrtpRtpWireBytes(OpusPrimingFrame2[:]); uint64(got) != k.Rtp.EstimatePriming2 {
		t.Errorf("estimatePriming2 = %d, want %d", got, k.Rtp.EstimatePriming2)
	}
}

// TestClassifiers exercises the DTX/priming/mlow/payload-type classifiers.
func TestClassifiers(t *testing.T) {
	if !IsOpusDtxPayload([]byte{0x10}) || !IsOpusDtxPayload([]byte{0x90}) || IsOpusDtxPayload(nil) {
		t.Error("dtx classification wrong")
	}
	if !IsOpusPrimingPayload(OpusPrimingFrame1[:]) || !IsOpusPrimingPayload(OpusPrimingFrame2[:]) || IsOpusPrimingPayload([]byte{0x12, 0x36}) {
		t.Error("priming classification wrong")
	}
	if !IsOpusMlowSpeechPayload(bytes.Repeat([]byte{0x48}, 20)) || IsOpusMlowSpeechPayload(bytes.Repeat([]byte{0x48}, 4)) {
		t.Error("mlow speech classification wrong")
	}
	if !IsWhatsappOpusRtpPayload(120) || !IsWhatsappOpusRtpPayload(121) || !IsWhatsappOpusRtpPayload(122) ||
		IsWhatsappOpusRtpPayload(96) {
		t.Error("payload-type classification wrong")
	}
}

// TestStreamSequenceAndMarker exercises the sequencer's seq/timestamp/marker latch.
func TestStreamSequenceAndMarker(t *testing.T) {
	s := NewRtpStream(0xabcd, 320, false)
	p0 := s.NextPacket(OpusPrimingFrame2[:], false)
	if p0.SequenceNumber != 1 || p0.Timestamp != 0 || p0.Marker {
		t.Errorf("p0 = (%d, %d, %v), want (1, 0, false)", p0.SequenceNumber, p0.Timestamp, p0.Marker)
	}
	d1 := s.NextPacket([]byte{0x10}, false)
	if d1.SequenceNumber != 2 || d1.Timestamp != 320 || d1.Marker {
		t.Errorf("d1 = (%d, %d, %v), want (2, 320, false)", d1.SequenceNumber, d1.Timestamp, d1.Marker)
	}
	if d1.ExtensionWord == nil || *d1.ExtensionWord != WhatsappRtpExtensionDtxWord {
		t.Errorf("d1 extension word = %v, want %#x", d1.ExtensionWord, WhatsappRtpExtensionDtxWord)
	}
	sp := s.NextPacket(bytes.Repeat([]byte{0x48}, 40), false)
	if sp.SequenceNumber != 3 || sp.Timestamp != 640 || !sp.Marker {
		t.Errorf("sp = (%d, %d, %v), want (3, 640, true)", sp.SequenceNumber, sp.Timestamp, sp.Marker)
	}
	sp2 := s.NextPacket(bytes.Repeat([]byte{0x48}, 40), false)
	if sp2.Marker {
		t.Error("second speech frame must not latch the marker")
	}
}

// TestCompactReportsMatchKAT checks the 208/209 compact RTCP reports.
func TestCompactReportsMatchKAT(t *testing.T) {
	k := loadKat(t)
	r208 := BuildCompactRtcp208(k.Inputs.SSRC, k.Rtcp.RemoteSsrc)
	if got := hex.EncodeToString(r208[:]); got != k.Rtcp.Compact208 {
		t.Errorf("compact208 = %s, want %s", got, k.Rtcp.Compact208)
	}
	r209 := BuildCompactRtcp209(k.Inputs.SSRC)
	if got := hex.EncodeToString(r209[:]); got != k.Rtcp.Compact209 {
		t.Errorf("compact209 = %s, want %s", got, k.Rtcp.Compact209)
	}
}

// TestSenderReportMatchesKAT checks the 28-byte Sender Report.
func TestSenderReportMatchesKAT(t *testing.T) {
	k := loadKat(t)
	stats := RtcpSenderStats{PacketsSent: k.Rtcp.Stats.PacketsSent, OctetsSent: k.Rtcp.Stats.OctetsSent, RtpTimestamp: k.Rtcp.Stats.RtpTimestamp}
	sr := BuildSenderReport(k.Inputs.SSRC, &stats, k.Rtcp.NowMs)
	if got := hex.EncodeToString(sr[:]); got != k.Rtcp.SenderReport {
		t.Errorf("senderReport = %s, want %s", got, k.Rtcp.SenderReport)
	}
}

func TestWhatsappVideoSenderReportCarriesProfileAndSdes(t *testing.T) {
	cname := BuildWhatsappRtcpCname([12]byte{0, 1, 2, 3, 4, 5, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb})
	if string(cname[:]) != "66778@pj899aab.org" {
		t.Fatalf("cname = %q", cname)
	}
	stats := RtcpSenderStats{PacketsSent: 3, OctetsSent: 400, RtpTimestamp: 90000}
	compound := BuildSenderReportWithSdes(0x11112222, &stats, 1700000000000, &cname, true)
	if len(compound) != 60 {
		t.Fatalf("compound length = %d, want 60", len(compound))
	}
	if compound[0] != 0x90 || compound[1] != RtcpPtSr {
		t.Errorf("video SR header = %x, want 90c8", compound[:2])
	}
	if compound[28] != 0x91 || compound[29] != RtcpPtSdes {
		t.Errorf("video SDES header = %x, want 91ca", compound[28:30])
	}
}

func TestWhatsappSenderReportCarriesReceptionState(t *testing.T) {
	cname := BuildWhatsappRtcpCname([12]byte{0, 1, 2, 3, 4, 5, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb})
	stats := RtcpSenderStats{PacketsSent: 3, OctetsSent: 400, RtpTimestamp: 90000}
	report := &RtcpReceptionReport{
		Ssrc: 0x33334444, FractionLost: 5, CumulativeLost: -2,
		ExtendedHighestSequence: 91, Jitter: 7,
		LastSenderReport: 8, DelaySinceLastSenderReport: 9,
		BytesReceived: 0x01020304, ReceiveRateBps: 0x05060708,
	}
	compound := BuildSenderReportWithSdesAndReception(0x11112222, &stats, 1700000000000, &cname, report, true)
	if len(compound) != 108 {
		t.Fatalf("compound length = %d, want 108", len(compound))
	}
	if got := compound[:4]; !bytes.Equal(got, []byte{0x91, RtcpPtSr, 0, 18}) {
		t.Fatalf("SR header = %x, want 91c80012", got)
	}
	if got := binary.BigEndian.Uint32(compound[28:32]); got != report.Ssrc {
		t.Fatalf("reported SSRC = %#x, want %#x", got, report.Ssrc)
	}
	if want := mustHex(t, "010203040000000000000000000000000000000005060708"); !bytes.Equal(compound[52:76], want) {
		t.Fatalf("WhatsApp report extension = %x, want %x", compound[52:76], want)
	}
	if got := compound[76:80]; !bytes.Equal(got, []byte{0x91, RtcpPtSdes, 0, 7}) {
		t.Fatalf("SDES header = %x, want 91ca0007", got)
	}
}

// Who has sent nothing reports with a Receiver Report: the same behind another head.
func TestReceiverReportForms(t *testing.T) {
	cname := BuildWhatsappRtcpCname([12]byte{1, 2, 3})
	report := &RtcpReceptionReport{Ssrc: 0x33334444, FractionLost: 5, BytesReceived: 6, ReceiveRateBps: 7}
	sr := BuildSenderReportWithSdesAndReception(0x11112222, &RtcpSenderStats{}, 0, &cname, report, true)
	rr := BuildSenderReportWithSdesAndReception(0x11112222, nil, 0, &cname, report, true)
	if want := append([]byte{0x91, RtcpPtRr, 0, 13, 0x11, 0x11, 0x22, 0x22}, sr[28:]...); !bytes.Equal(rr, want) {
		t.Errorf("1:1 receiver report = %x, want %x", rr, want)
	}
	sr = BuildGroupSenderReport(0x11112222, &RtcpSenderStats{}, 0, report, RTCPGroupReportExtension{1})
	rr = BuildGroupSenderReport(0x11112222, nil, 0, report, RTCPGroupReportExtension{1})
	if want := append([]byte{0x81, RtcpPtRr, 0, 9, 0x11, 0x11, 0x22, 0x22}, sr[28:]...); !bytes.Equal(rr, want) {
		t.Errorf("group receiver report = %x, want %x", rr, want)
	}
}

func TestGroupSenderReportMatchesAuthenticatedCapturePlaintext(t *testing.T) {
	captured := mustHex(t, "81c8000e59754a60ee0e4948176163a50007d6ca000001310000bbe266fde7f100000000000000310000000000000000000000000000019000004650")
	var sender [28]byte
	copy(sender[:], captured[:28])
	report := &RtcpReceptionReport{
		Ssrc:                    0x66fde7f1,
		ExtendedHighestSequence: 0x31,
	}
	var extension RTCPGroupReportExtension
	copy(extension[:], captured[52:60])

	got := buildGroupSenderReportFromSenderSection(sender[:], report, extension)
	if !bytes.Equal(got, captured) {
		t.Fatalf("group sender report = %x, want authenticated capture %x", got, captured)
	}
}

func TestGroupSenderReportWithZeroStats(t *testing.T) {
	report := &RtcpReceptionReport{Ssrc: 0x66fde7f1}

	got := BuildGroupSenderReport(0x59754a60, &RtcpSenderStats{}, 0, report, RTCPGroupReportExtension{})

	if len(got) != 60 {
		t.Fatalf("group sender report length = %d, want 60", len(got))
	}
	if packets := binary.BigEndian.Uint32(got[20:24]); packets != 0 {
		t.Fatalf("group sender report packets = %d, want 0", packets)
	}
	if octets := binary.BigEndian.Uint32(got[24:28]); octets != 0 {
		t.Fatalf("group sender report octets = %d, want 0", octets)
	}
}

func TestRtcpReceptionStatsTrackLossWrapAndSenderReport(t *testing.T) {
	var reception RtcpReceptionStats
	reception.Observe(0x12345678, 65534, 90000, 1000, 90000)
	reception.Observe(0x12345678, 65535, 95400, 1060, 90000)
	reception.Observe(0x12345678, 1, 106200, 1180, 90000)
	reception.ObserveSenderReport(0x12345678, 0x11223344, 0x55667788, 1200)
	report := reception.Report(1700)
	if report == nil {
		t.Fatal("missing reception report")
	}
	if report.ExtendedHighestSequence != 0x00010001 || report.CumulativeLost != 1 {
		t.Fatalf("sequence/loss = (%#x, %d), want (0x10001, 1)", report.ExtendedHighestSequence, report.CumulativeLost)
	}
	if report.LastSenderReport != 0x33445566 || report.DelaySinceLastSenderReport != 32768 {
		t.Fatalf("LSR/DLSR = (%#x, %d), want (0x33445566, 32768)", report.LastSenderReport, report.DelaySinceLastSenderReport)
	}
}

// The rate is measured over its own window, not the interval of the reports; the byte arrivals
// and rates are WhatsApp Web's (https://github.com/oxidezap/whatsapp-rust/pull/2402).
func TestReceptionReportStatesBytesAndRate(t *testing.T) {
	var reception RtcpReceptionStats
	receive := func(sequence uint16, bytes int, at uint64) {
		reception.Observe(1, sequence, 0, at, 90000)
		reception.CountPayload(1, bytes, at)
	}
	check := func(at uint64, bytes, rate uint32) {
		t.Helper()
		if r := reception.Report(at); r.BytesReceived != bytes || r.ReceiveRateBps != rate {
			t.Errorf("at %d ms: %d bytes, %d bit/s, want %d and %d", at, r.BytesReceived, r.ReceiveRateBps, bytes, rate)
		}
	}
	reception.CountPayload(1, 50, 0) // no such stream yet
	receive(1, 101, 100)
	check(100, 101, 0)
	receive(2, 101, 200)
	reception.CountPayload(2, 50000, 200) // another stream's
	check(1501, 202, 576)
	check(3001, 202, 278)
	receive(3, 101, 7401)
	check(7501, 303, 218)

	receive(4, 1<<32-1-303, 8500)
	receive(5, 125, 9000)
	receive(6, 125, 9600)
	check(9600, 249, 1818) // since 8500: 2^32 is passed on the way

	reception.Observe(2, 1, 0, 9700, 90000)
	reception.CountPayload(2, 10, 9700)
	check(9700, 10, 0)
}

// Neither carried audio nor padding is a stream's own payload.
func TestReceivedPayloadLen(t *testing.T) {
	carrier := []byte{0xb0, 97, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0xbe, 0xde, 0, 1, 0x71, 0, 7, 0}
	for _, tc := range []struct {
		packet, payload []byte
		want            int
	}{
		{carrier, append([]byte{0x41, 1, 2, 3, 0, 0, 3}, make([]byte, 13)...), 4},
		{[]byte{0xa0}, []byte{1, 2, 0, 2}, 2},
		{[]byte{0x80}, []byte{1, 2, 0, 2}, 4},
		{[]byte{0xa0}, nil, 0},
		{[]byte{0xa0}, []byte{9}, 1},
	} {
		if got := ReceivedPayloadLen(tc.packet, tc.payload); got != tc.want {
			t.Errorf("%x with %x: %d bytes, want %d", tc.packet, tc.payload, got, tc.want)
		}
	}
}

func TestVideoFECStream(t *testing.T) {
	// The header of an iPhone's repair packet, as whatsapp-rust's fec.rs has it.
	repair := mustHex(t, "00e100000007fc5601000000010203040009ff00")
	if ssrc, ok := VideoFECStream(repair); !ok || ssrc != 0x01020304 {
		t.Errorf("stream %#x (%t), want 0x1020304", ssrc, ok)
	}
	if _, ok := VideoFECStream(repair[:19]); ok {
		t.Error("a short header was read")
	}
	for i, b := range map[int]byte{0: 0x80, 8: 2} { // a retransmission, two streams
		other := bytes.Clone(repair)
		other[i] = b
		if _, ok := VideoFECStream(other); ok {
			t.Errorf("a header with byte %d = %#x was read", i, b)
		}
	}
}

func TestParseSenderReportTiming(t *testing.T) {
	stats := RtcpSenderStats{}
	sr := BuildSenderReport(0x12345678, &stats, 1700000000123)
	ssrc, sec, frac, ok := ParseSenderReportTiming(sr[:])
	if !ok || ssrc != 0x12345678 || sec == 0 || frac == 0 {
		t.Fatalf("timing = (%#x, %#x, %#x, %v)", ssrc, sec, frac, ok)
	}
}

func TestRtcpRequestsVideoKeyframe(t *testing.T) {
	const localVideo = 0x55556666
	pli := []byte{0x91, RtcpPtPsfb, 0, 2, 0x11, 0x11, 0x22, 0x22, 0x55, 0x55, 0x66, 0x66}
	if !RtcpRequestsKeyframe(pli, localVideo) {
		t.Fatal("PLI for local video SSRC was not recognized")
	}
	if RtcpRequestsKeyframe(pli, 0x99990000) {
		t.Fatal("PLI for another SSRC was accepted")
	}
}

func TestBuildPictureLossIndication(t *testing.T) {
	got := BuildPictureLossIndication(0x11112222, 0x55556666, true)
	want := [12]byte{0x91, RtcpPtPsfb, 0, 2, 0x11, 0x11, 0x22, 0x22, 0x55, 0x55, 0x66, 0x66}
	if got != want {
		t.Fatalf("PLI = %x, want %x", got, want)
	}
	if !RtcpRequestsKeyframe(got[:], 0x55556666) {
		t.Fatal("built PLI does not request its media SSRC")
	}
}

// TestRtcpClassification checks the RTCP/RTP discriminator.
func TestRtcpClassification(t *testing.T) {
	k := loadKat(t)
	sr := mustHex(t, k.Rtcp.SenderReport)
	if !IsRtcpPacket(sr) {
		t.Error("sender report not classified as RTCP")
	}
	if pt, ok := RtcpPayloadType(sr); !ok || pt != 200 {
		t.Errorf("rtcp PT = (%d, %v), want (200, true)", pt, ok)
	}
	rtpHdr := mustHex(t, k.Rtp.SpeechHeader16)
	padded := make([]byte, 40)
	copy(padded, rtpHdr)
	if IsRtcpPacket(padded) {
		t.Error("RTP speech header must not classify as RTCP")
	}
	video := make([]byte, 28+20)
	video[0], video[1] = 0x90, 0xe1
	if IsRtcpPacket(video) {
		t.Error("marker-set H.264 RTP must not classify as RTCP")
	}
}

// carrierHeader is a video header with extra extension words.
func carrierHeader(profile uint16, words ...byte) []byte {
	h := EncodeRtpHeader(&RtpHeader{PayloadType: RtpPayloadTypeH264, VideoExtension: &VideoRtpExtension{}})
	binary.BigEndian.PutUint16(h[12:], profile)
	binary.BigEndian.PutUint16(h[14:], binary.BigEndian.Uint16(h[14:])+uint16(len(words)/4))
	return append(h, words...)
}

func TestSplitCarriedAudio(t *testing.T) {
	padded := carrierHeader(WhatsappRtpExtensionProfile, 0x71, 0, 4, 0)
	padded[0] |= 0x20
	payload := []byte{1, 2, 3, 2, 9, 8, 7}
	for _, c := range []struct {
		name         string
		packet       []byte
		media, audio int // bytes of payload; audio counts from the end
	}{
		{"none", carrierHeader(WhatsappRtpExtensionProfile), 7, 0},
		{"after padding", carrierHeader(WhatsappRtpExtensionProfile, 0, 0x71, 0, 4), 4, 3},
		{"standard profile", carrierHeader(0xbede, 0x71, 0, 4, 0), 4, 3},
		{"another profile", carrierHeader(0x1000, 0x71, 0, 4, 0), 7, 0},
		{"offset zero", carrierHeader(WhatsappRtpExtensionProfile, 0x71, 0, 0, 0), 7, 0},
		{"nothing behind", carrierHeader(WhatsappRtpExtensionProfile, 0x71, 0, 7, 0), 7, 0},
		{"wrong length", carrierHeader(WhatsappRtpExtensionProfile, 0x70, 4, 0, 0), 7, 0},
		{"cut element", carrierHeader(WhatsappRtpExtensionProfile, 0, 0, 0, 0x71), 7, 0},
		{"after the end mark", carrierHeader(WhatsappRtpExtensionProfile, 0xf0, 0x71, 0, 4), 7, 0},
		{"RTP padding", padded, 2, 3},
		{"no extension", []byte{0x80, 97, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, 7, 0},
	} {
		media, audio := SplitCarriedAudio(c.packet, payload)
		if !bytes.Equal(media, payload[:c.media]) || !bytes.Equal(audio, payload[7-c.audio:]) || (c.audio == 0) != (audio == nil) {
			t.Errorf("%s: media %v, audio %v", c.name, media, audio)
		}
	}
}

// A report about a stream is found in each form we know, behind another stream's too, and
// nothing is made up from other packets.
func TestRtcpReceptionReportOn(t *testing.T) {
	const ours, other = 0x55556666, 0x11112222
	want := RtcpReceptionReport{Ssrc: ours, FractionLost: 200, CumulativeLost: -5, ExtendedHighestSequence: 0x1fffe,
		Jitter: 3, LastSenderReport: 4, DelaySinceLastSenderReport: 5}
	stats, cname := &RtcpSenderStats{PacketsSent: ours}, &[WhatsappRtcpCnameLen]byte{}
	group := BuildGroupSenderReport(other, stats, 1, &want, RTCPGroupReportExtension{})
	two := BuildGroupSenderReport(other, nil, 1, &RtcpReceptionReport{Ssrc: other}, RTCPGroupReportExtension{})
	two = append(two, group[28:]...)
	two[0]++
	two[3] += byte(len(group)-28) / 4
	for name, packet := range map[string][]byte{
		"group":        group,
		"1:1":          BuildSenderReportWithSdesAndReception(other, stats, 1, cname, &want, true),
		"1:1 receiver": BuildSenderReportWithSdesAndReception(other, nil, 1, cname, &want, true),
		"second block": two,
		"compound":     append(BuildGroupSenderReport(other, nil, 1, nil, RTCPGroupReportExtension{}), group...),
	} {
		if got, ok := RtcpReceptionReportOn(packet, ours); !ok || got != want {
			t.Errorf("%s: %+v, %v", name, got, ok)
		}
	}
	pli := BuildPictureLossIndication(other, ours, true)
	for name, packet := range map[string][]byte{
		"no block": BuildSenderReportWithSdes(ours, stats, 1, cname, true),
		"PLI":      append(pli[:], make([]byte, 24)...),
		"cut":      group[:len(group)-4],
		"empty":    nil,
	} {
		if got, ok := RtcpReceptionReportOn(packet, ours); ok {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
