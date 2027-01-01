package meowcaller

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/diag"
	"github.com/purpshell/meowcaller/mlow"
	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/purpshell/meowcaller/stun"
	"github.com/rs/zerolog"
)

// The live-relay media loop: connect+allocate to the elected relay, then run the
// per-frame send/recv loop. Outbound pulls frames from the Call's Player (silence when
// idle), encodes via MLow + ProtectAudio, and sends to the relay; inbound classifies
// relay packets, unprotects+decodes RTP, and writes to the Call's sink.

const (
	groupRegistryInstallMaxAttempts = 32
	groupRegistryInstallBackoff     = 5 * time.Millisecond
	videoPLIInterval                = 300 * time.Millisecond
	relayConnectTimeout             = 12 * time.Second
	// audienceSettle is how long after a member joined, or after a new key, our source is
	// asked for a key frame and our state repeated: by then their devices have the key too.
	audienceSettle = 400 * time.Millisecond
)

type videoReceiveState struct {
	cameras     cameraStreams
	orientation int // the last one a delivered picture named, -1: none
	wait        keyframeWait
	extensions  extensionLog
}

// maybeStartMedia launches the media loop for callID once both the callKey and the relay
// endpoint are known, and for an incoming group call once it is answered. It is
// idempotent — the loop starts once per call, and again only after terminateAfterMediaLoss
// let an unanswered call ring on.
func (e *engine) maybeStartMedia(callID string) {
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || m.started {
		e.mu.Unlock()
		return
	}
	if m.unansweredGroupInvite() {
		e.mu.Unlock()
		e.c.log.Debug().Str("call_id", callID).Msg("group media waits for Answer")
		return
	}
	if m.group && (!m.hasGroupEpoch || len(m.groupRawEpoch) != 32 ||
		m.groupUpdate == nil || m.groupUpdate.Relay == nil) {
		e.c.log.Debug().
			Str("call_id", callID).
			Bool("has_group_epoch", m.hasGroupEpoch).
			Int("group_epoch_bytes", len(m.groupRawEpoch)).
			Bool("has_group_update", m.groupUpdate != nil).
			Bool("has_group_relay", m.groupUpdate != nil && m.groupUpdate.Relay != nil).
			Msg("group media prerequisites incomplete")
		e.mu.Unlock()
		return
	}
	if !m.group && m.relay == nil {
		e.mu.Unlock()
		return
	}
	if !m.group && len(m.callKey) == 0 {
		e.mu.Unlock()
		return
	}
	rd := m.relay
	if m.group {
		groupRelay, err := groupRelayData(*m.groupUpdate)
		if err != nil {
			e.mu.Unlock()
			e.c.log.Debug().Err(err).Str("call_id", callID).Msg("group media is waiting for an authoritative relay")
			return
		}
		rd = groupRelay
	}
	if rd == nil {
		e.mu.Unlock()
		return
	}
	m.started = true
	mctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	call := m.call
	var callKey []byte
	if m.group {
		callKey = append([]byte(nil), m.groupRawEpoch...)
	} else {
		callKey = append([]byte(nil), m.callKey...)
	}
	selfLID, peerLID := m.selfLID, m.peerLID
	// The caller of a 1:1 call sends to the relay marked FNA.
	callersRelay := m.direction == CallDirectionIncoming && (!m.group || m.peerOnly)
	group := m.group
	e.mu.Unlock()

	if call != nil {
		call.setPhase(CallPhaseConnecting)
	}
	e.c.log.Info().Str("call_id", callID).Msg("starting media")
	if group {
		e.noteGroupStep(call, GroupStep{Kind: GroupStepMedia})
	}
	go func() {
		defer clear(callKey)
		defer cancel() // what the loop started ends with it
		err := e.runMedia(mctx, callID, call, callKey, selfLID, peerLID, rd, callersRelay)
		if err != nil {
			e.c.log.Warn().Err(err).Str("call_id", callID).Msg("media ended")
		}
		if mctx.Err() == nil {
			e.terminateAfterMediaLoss(callID, m)
		}
	}()
}

// terminateAfterMediaLoss ends a call whose media loop stopped on its own (the
// relay dropped, a send or reconnect failed) rather than through a local end. The
// peer gets a bare <terminate> so it does not sit on "Reconnecting" until its own
// timeout. Nothing is sent once the call has ended or been replaced.
//
// An incoming 1:1 call has media while it still rings. Losing that ends nothing and tells
// nobody: the call rings on, here and on the account's other devices, and Answer or the
// next relay stanza starts the media again.
func (e *engine) terminateAfterMediaLoss(callID string, owner *engineCall) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/src/voip_control/wacore_backend.rs#L436-L452 and https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip_control/registry.rs#L3811-L3825
	if owner.call == nil {
		return
	}
	e.mu.Lock()
	current := e.calls[callID] == owner
	ringsOn := current && owner.unanswered()
	if ringsOn {
		owner.started, owner.cancel = false, nil
	}
	e.mu.Unlock()
	if !current {
		return
	}
	if ringsOn {
		e.c.log.Warn().Str("call_id", callID).Msg("media lost before the answer, the call rings on")
		return
	}
	e.c.log.Warn().Str("call_id", callID).Msg("media lost, ending call and telling the peer")
	if err := e.terminate(owner.call, "media_lost"); err != nil {
		e.c.log.Warn().Err(err).Str("call_id", callID).Msg("send terminate after media loss failed")
	}
}

// dialRelay opens the relay DataChannel to ep.
func (e *engine) dialRelay(ctx context.Context, ep *relayEndpoint) (relayChannel, error) {
	addr := &net.UDPAddr{IP: net.ParseIP(ep.addresses[0].ipv4), Port: int(ep.addresses[0].port)}
	e.c.log.Info().Str("relay_name", ep.relayName).Str("addr", addr.String()).Bool("fna", ep.isFNA).Msg("connecting media transport to relay")
	e.c.diag.Emit("relay", map[string]any{
		"event": "endpoint", "relay_name": ep.relayName,
		"ipv4": ep.addresses[0].ipv4, "port": ep.addresses[0].port, "token_id": ep.tokenID,
	})
	ctx, cancel := context.WithTimeout(ctx, relayConnectTimeout)
	defer cancel()
	ch, err := e.connectRelay(ctx, addr)
	if err != nil {
		return nil, fmt.Errorf("relay connect: %w", err)
	}
	e.c.log.Info().Str("relay_name", ep.relayName).Msg("relay DataChannel open")
	return ch, nil
}

// connectAndAllocate opens the relay DataChannel and sends the STUN allocate, returning
// the channel as a link and the allocate bytes (re-sent by the keepalive). If joinRunning sends
// the first allocates instead, those are nil.
//
// NOT VALIDATED: live-relay only.
func (e *engine) connectAndAllocate(ctx context.Context, rd *relayData, streamSsrcs [9]uint32, callersRelay bool, joinRunning func(relayChannel, *relayEndpoint) (sent bool, err error)) (*relayLink, []byte, error) {
	log := e.c.log
	ep := getMediaRelayEndpoint(rd, callersRelay)
	if ep == nil || len(ep.addresses) == 0 {
		return nil, nil, fmt.Errorf("relay has no usable endpoint")
	}
	ch, err := e.dialRelay(ctx, ep)
	if err != nil {
		return nil, nil, err
	}

	if int(ep.tokenID) >= len(rd.relayTokens) || rd.relayTokens[ep.tokenID] == nil {
		ch.Close()
		return nil, nil, fmt.Errorf("no relay token #%d", ep.tokenID)
	}
	if len(rd.relayKeyASCII) == 0 {
		ch.Close()
		return nil, nil, fmt.Errorf("relay has no <key>")
	}
	e.c.diag.Emit("relay", map[string]any{
		"event": "keying", "token_id": ep.tokenID, "token_count": len(rd.relayTokens),
		"relay_key_bytes": len(rd.relayKeyASCII),
		"token_bytes":     len(rd.relayTokens[ep.tokenID]),
	})
	if sent, err := joinRunning(ch, ep); err != nil {
		ch.Close()
		return nil, nil, fmt.Errorf("group allocate send: %w", err)
	} else if sent {
		return newRelayLink(ch, ep), nil, nil
	}
	endpointXor, ok := stun.EncodeXorRelayEndpoint(ep.addresses[0].ipv4, ep.addresses[0].port, log)
	if !ok {
		ch.Close()
		return nil, nil, fmt.Errorf("bad endpoint XOR")
	}
	var tx [12]byte
	_, _ = rand.Read(tx[:])
	allocate := stun.BuildWasmStunAllocateRequestWithStreamSsrcs(tx, rd.relayTokens[ep.tokenID], endpointXor, streamSsrcs, rd.relayKeyASCII, log)
	if _, err := ch.Send(allocate); err != nil {
		ch.Close()
		return nil, nil, fmt.Errorf("allocate send: %w", err)
	}
	log.Info().Int("bytes", len(allocate)).Msg("sent STUN allocate")
	e.c.diag.Emit("stun", map[string]any{
		"event": "allocate_sent", "bytes": len(allocate),
		"tx_id_hex":    hex.EncodeToString(tx[:]),
		"stream_ssrcs": streamSsrcs,
	})
	return newRelayLink(ch, ep), allocate, nil
}

// sendConsentPing sends the ping (0x0801) that goes out together with a relay's first
// allocate and BEFORE any RTP. The relay won't forward the peer's media until consent
// (ping → pong) is established; RTP sent before the first ping is dropped and the relay
// never bridges.
func (e *engine) sendConsentPing(send func([]byte) (int, error)) error {
	var tx [12]byte
	_, _ = rand.Read(tx[:])
	ping := stun.BuildWhatsappPing(tx, e.c.log)
	_, err := send(ping[:])
	e.c.diag.Emit("stun", map[string]any{
		"event": "consent_ping_sent", "tx_id_hex": hex.EncodeToString(tx[:]),
		"ping_hex": hex.EncodeToString(ping[:]),
	})
	return err
}

// runMedia runs the per-frame media loop over the relay DataChannel: the Player's frames
// (or silence) → MLow → E2E-SRTP protect → DataChannel, and DataChannel → classify →
// unprotect → MLow decode → the Call's sink. A 1 Hz allocate+ping keepalive holds the
// relay's consent freshness; the relay's binding-requests are answered with
// binding-success. The working recipe is preserved exactly: a consent ping (0x0801) goes
// out with the allocate at t+0, BEFORE any RTP; no STUN binding-requests are ever sent.
//
// NOT VALIDATED: live-relay only.
func (e *engine) runMedia(ctx context.Context, callID string, call *Call, callKey []byte, selfLID, peerLID string, rd *relayData, callersRelay bool) error {
	log := e.c.log
	selfParticipantID := rtp.FormatE2ESrtpParticipantID(selfLID)
	ssrc, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, 0, log)
	if err != nil {
		return err
	}
	videoSelfSsrc, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.VideoSlotWord, log)
	if err != nil {
		return err
	}
	appDataSelfSsrc, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.AppDataSlotWord, log)
	if err != nil {
		return err
	}
	hbhFECTXSSRC, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.HBHFECTXSlotWord, log)
	if err != nil {
		return err
	}
	hbhFECRXSSRC, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.HBHFECRXSlotWord, log)
	if err != nil {
		return err
	}
	streamSsrcs, err := rtp.DeriveWasmRelayStreamSsrcs(callID, selfParticipantID, log)
	if err != nil {
		return err
	}
	streamSsrcs, err = prepareWasmRelayStreamSSRCs(streamSsrcs, appDataSelfSsrc, rand.Reader)
	if err != nil {
		return err
	}
	allocateState := newGroupRelayAllocateStateWithHBHFEC([2]uint32{hbhFECTXSSRC, hbhFECRXSSRC})
	relayNudge := make(chan struct{}, 1)
	refreshRelay := func() {
		select {
		case relayNudge <- struct{}{}:
		default: // one is waiting already
		}
	}
	elector := &relayElector{
		e: e, callID: callID, selfID: selfParticipantID, nudge: refreshRelay,
		log: log.With().Str("call_id", callID).Logger(),
	}
	e.mu.Lock()
	if m := e.calls[callID]; m != nil {
		m.relayNudge = relayNudge
	}
	e.mu.Unlock()
	if elected := elector.beforeStart(ctx, relayNudge); elected != nil {
		rd = elected
	}
	if ctx.Err() != nil { // hung up meanwhile
		return ctx.Err()
	}
	joinRunning := func(ch relayChannel, ep *relayEndpoint) (bool, error) {
		roster, follow := e.groupRelayRoster(callID)
		if !follow {
			return false, nil
		}
		pids := connectedRemoteParticipantPIDs(*roster, selfParticipantID)
		if len(pids) < 2 {
			return false, nil
		}
		log.Info().Str("call_id", callID).Uints32("pids", pids).Uint32("transaction_id", roster.Relay.TransactionID).
			Msg("joining a running group call at its relay")
		return true, allocateState.JoinRunning(ctx, ch, ep, roster.Relay, streamSsrcs, appDataSelfSsrc, pids)
	}
	ch, allocate, err := e.connectAndAllocate(ctx, rd, streamSsrcs, callersRelay, joinRunning)
	for err != nil {
		// As in refreshGroupRelay: the roster may name another relay meanwhile, above all
		// after an offer's, which is only a stopgap.
		next := e.relayAfterFailure(ctx, callID, getMediaRelayEndpoint(rd, callersRelay))
		if next == nil {
			return err
		}
		log.Warn().Err(err).Str("call_id", callID).Msg("the group call's relay moved while we could not reach it, trying the new one")
		rd, callersRelay = next, false
		ch, allocate, err = e.connectAndAllocate(ctx, rd, streamSsrcs, callersRelay, joinRunning)
	}
	defer ch.close(nil)
	// A hangup ends the receive loop also on a relay that sends nothing (any more).
	defer context.AfterFunc(ctx, func() { ch.close(ctx.Err()) })()
	defer ch.endMove() // one that an election left open
	elector.started(ch.Endpoint().relayName)
	if allocate != nil {
		allocateState.Started(allocate, rd.relayKeyASCII)
	}

	_ = e.sendConsentPing(ch.Send)

	log.Info().
		Str("self_lid", e.c.names.text(selfLID)).
		Str("peer_lid", e.c.names.text(peerLID)).
		Str("ssrc", fmt.Sprintf("0x%08x", ssrc)).
		Str("video_ssrc", fmt.Sprintf("0x%08x", videoSelfSsrc)).
		Str("app_data_ssrc", fmt.Sprintf("0x%08x", appDataSelfSsrc)).
		Msg("media session")
	e.c.diag.Emit("ssrc", map[string]any{
		"call_id": callID, "ssrc": ssrc, "video_ssrc": videoSelfSsrc, "app_data_ssrc": appDataSelfSsrc,
		"stream_ssrcs": streamSsrcs, "self_lid": selfLID,
		"participant_id": selfParticipantID,
	})

	enc := mlow.NewMlowEncoder(mlow.WithLogger(log))
	e.mu.Lock()
	m := e.calls[callID]
	audioReceivers := (*participantReceiveRegistry)(nil)
	var groupMode atomic.Bool
	if m != nil {
		audioReceivers = m.groupReceivers
		groupMode.Store(m.group)
	}
	e.mu.Unlock()
	if audioReceivers == nil {
		audioReceivers, err = newParticipantReceiveRegistry(
			callID,
			callKey,
			selfLID,
			peerLID,
			func() participantAudioDecoder {
				return mlow.NewMlowDecoder(mlow.WithLogger(log))
			},
			WithLogger(log), WithJIDFormatter(e.c.names),
		)
		if err != nil {
			return err
		}
		unpublishedReceivers := audioReceivers
		defer func() {
			if unpublishedReceivers != nil {
				unpublishedReceivers.clear()
			}
		}()
		if groupMode.Load() {
			installed := false
			for attempt := 0; attempt < groupRegistryInstallMaxAttempts; attempt++ {
				if err = ctx.Err(); err != nil {
					return err
				}
				e.mu.Lock()
				current := e.calls[callID]
				if current == nil || !current.group || current.groupUpdate == nil ||
					!current.hasGroupEpoch || len(current.groupRawEpoch) != 32 {
					e.mu.Unlock()
					return fmt.Errorf("meowcaller: group media prerequisites changed during startup")
				}
				roster := current.groupUpdate
				update := cloneGroupCallUpdate(*roster)
				rawEpoch := append([]byte(nil), current.groupRawEpoch...)
				transactionID := current.groupEpochTxID
				e.mu.Unlock()

				if err = audioReceivers.ApplyGroupUpdate(update); err == nil {
					err = audioReceivers.ApplyGroupRawEpoch(transactionID, rawEpoch)
				}
				clear(rawEpoch)
				if err != nil {
					return fmt.Errorf("initialize group participant media: %w", err)
				}

				e.mu.Lock()
				current = e.calls[callID]
				if current == nil || !current.group {
					e.mu.Unlock()
					return fmt.Errorf("meowcaller: group call ended during media startup")
				}
				if current.groupReceivers != nil {
					discarded := audioReceivers
					audioReceivers = current.groupReceivers
					e.mu.Unlock()
					discarded.clear()
					unpublishedReceivers = nil
					installed = true
					break
				}
				if current.groupUpdate == roster &&
					current.groupEpochTxID <= transactionID {
					current.groupReceivers = audioReceivers
					e.mu.Unlock()
					unpublishedReceivers = nil
					installed = true
					break
				}
				e.mu.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(groupRegistryInstallBackoff):
				}
			}
			if !installed {
				return fmt.Errorf(
					"meowcaller: group media roster changed during %d startup attempts",
					groupRegistryInstallMaxAttempts,
				)
			}
		} else {
			e.mu.Lock()
			current := e.calls[callID]
			if current == nil {
				e.mu.Unlock()
				return fmt.Errorf("meowcaller: direct call ended during media startup")
			}
			if current.groupReceivers == nil {
				current.groupReceivers = audioReceivers
				e.mu.Unlock()
			} else {
				discarded := audioReceivers
				audioReceivers = current.groupReceivers
				e.mu.Unlock()
				discarded.clear()
			}
			unpublishedReceivers = nil
		}
	} else if !groupMode.Load() {
		// A loop before this one left them; the relay may have elected another peer since.
		if err = audioReceivers.RekeyFallback(peerLID); err != nil {
			return fmt.Errorf("rekey media to the current peer: %w", err)
		}
	}
	senders := (*mediaSenders)(nil)
	e.mu.Lock()
	if m = e.calls[callID]; m != nil {
		senders = m.senders
	}
	e.mu.Unlock()
	if senders == nil {
		senders, err = newMediaSenders(callKey, selfLID, peerLID, ssrc, videoSelfSsrc, appDataSelfSsrc,
			audioReceivers, WithLogger(log), WithJIDFormatter(e.c.names))
		if err != nil {
			return err
		}
		e.mu.Lock()
		if m = e.calls[callID]; m != nil {
			m.senders = senders
		}
		e.mu.Unlock()
	}
	audioPlayout := newAudioPlayoutBuffer()
	var audioPlayoutMu sync.Mutex
	var groupMixing atomic.Bool
	defer func() {
		if groupMixing.Load() {
			return
		}
		audioPlayoutMu.Lock()
		defer audioPlayoutMu.Unlock()
		_, sink := callPlayerSink(call)
		_ = audioPlayout.Flush(sink)
	}()
	audioMixer := newParticipantAudioMixer()
	var audioSinkFramer participantAudioSinkFramer
	go func() {
		ticker := time.NewTicker(time.Duration(participantAudioMixChunkSamples) * time.Second / SampleRate)
		defer ticker.Stop()
		playoutStarted := false
		var writeFailures uint64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if !groupMixing.Load() {
				continue
			}
			_, sink := callPlayerSink(call)
			if sink == nil {
				continue
			}
			chunk, ok := audioMixer.MixChunk()
			if !ok {
				continue
			}
			frame, ok := audioSinkFramer.Push(chunk)
			if !ok {
				continue
			}
			if err := sink.WriteFrame(frame); err != nil {
				if writeFailures++; writeFailures == 1 {
					log.Warn().Err(err).Msg("failed to write mixed WhatsApp audio")
				}
				continue
			}
			if !playoutStarted {
				playoutStarted = true
				log.Info().
					Int("prefill_ms", participantAudioMixerPrefillSamples*1000/SampleRate).
					Int("chunk_ms", participantAudioMixChunkSamples*1000/SampleRate).
					Msg("started participant-mixed inbound audio playout")
			}
		}
	}()
	txPipe, audioRtcp := senders.audio, senders.audioRtcp
	// The derived E2E-SRTP keys live inside MediaPipeline; record the derivation INPUTS
	// (callKey + participant-ID info strings) so a reference can re-derive and compare.
	e.c.diag.Emit("srtp", map[string]any{
		"event": "media_keys_input", "call_id": callID, "ssrc": ssrc,
		"self_participant_id": selfParticipantID,
		"peer_participant_id": rtp.FormatE2ESrtpParticipantID(peerLID),
		"call_key_bytes":      len(callKey),
	})
	e.c.diag.Emit("meta", map[string]any{
		"event": "media_start", "call_id": callID, "self_lid": selfLID,
		"peer_lid": peerLID, "ssrc": ssrc,
	})

	// relayRx counts packets received from the relay, so the silence watchdog can warn if
	// the relay never answers our allocate.
	var relayRx atomic.Uint64

	// Inbound calls are torn down by the caller within ~400ms if the relay bind never
	// comes alive; check at 400ms and 900ms and say so explicitly.
	go func() {
		for _, d := range []time.Duration{400 * time.Millisecond, 900 * time.Millisecond} {
			select {
			case <-ctx.Done():
				return
			case <-time.After(d):
			}
			if relayRx.Load() == 0 {
				log.Warn().Dur("after", d).Msg("relay silent after allocate, no bytes back yet (allocate undelivered or rejected)")
			}
		}
	}()

	// Send loop: frame-paced from connect, NOT gated on the Player. WhatsApp starts media
	// on relay connection and the relay learns our SSRC from our FIRST RTP — it won't
	// bridge the peer's media until it sees our stream. So we send silence frames until the
	// Player has real audio (nextFrame() == nil means send silence).
	frameInterval := time.Duration(FrameSamples) * time.Second / SampleRate
	go func() {
		silence := make([]float32, FrameSamples)
		ticker := time.NewTicker(frameInterval)
		defer ticker.Stop()
		var txCount uint64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			frame := silence
			if player, _ := callPlayerSink(call); player != nil {
				if f := player.nextFrame(); f != nil && (call == nil || !call.IsMuted()) {
					frame = f
				}
			}
			payload, err := enc.Encode(frame)
			if err != nil {
				continue
			}
			packet, err := txPipe.ProtectAudio(payload)
			if err != nil {
				continue
			}
			e.c.diag.Emit("media_out", map[string]any{
				"frame": txCount, "frame_samples": len(frame), "pcm_rms": rmsFloat32(frame),
				"payload_len": len(payload), "packet_len": len(packet),
			})
			if call.losesMedia() {
				continue
			}
			if _, err := ch.Send(packet); err != nil {
				return
			}
			if txCount++; txCount == 1 {
				log.Info().Int("bytes", len(packet)).Msg("first RTP sent to relay, outbound media flowing")
				e.c.diag.Emit("meta", map[string]any{"event": "first_rtp_sent", "call_id": callID, "bytes": len(packet)})
				go e.markMediaFlowing(callID, call)
			}
		}
	}()

	// Receive: DataChannel → classify. RTP → unprotect → decode → sink. A non-RTP STUN
	// binding request gets a binding-success reply (ICE consent freshness, RFC 7675);
	// without it the relay drops the binding and the peer's call fails.
	// Video receive uses participant-scoped WARP pipelines keyed on each video SSRC.
	//
	// NOT VALIDATED: no live video-RTP vector; assumes video shares the audio E2E keys and
	// WARP framing, and that the relay bridges the video SSRC.
	rekeyPeer := func(answeringPeer string) error {
		return audioReceivers.RekeyFallback(answeringPeer)
	}
	e.mu.Lock()
	currentPeer := peerLID
	if m := e.calls[callID]; m != nil {
		m.rekeyPeer = rekeyPeer
		currentPeer = m.peerLID
	}
	e.mu.Unlock()
	if currentPeer != "" && currentPeer != peerLID {
		if err := rekeyPeer(currentPeer); err != nil {
			return fmt.Errorf("rekey media to answering device: %w", err)
		}
		peerLID = currentPeer
	}
	defer func() {
		e.mu.Lock()
		if m := e.calls[callID]; m != nil {
			m.rekeyPeer = nil
		}
		e.mu.Unlock()
	}()
	videoReceiveStates := make(map[*participantAudioReceiver]*videoReceiveState)
	appDataReceivers := make(map[*participantAudioReceiver]*appDataReceiver)
	lastVideoPLI := make(map[uint32]time.Time)
	var rosterGeneration uint64
	hasRosterGeneration := false
	var videoWirePacket, videoWireFrame uint64

	// Video send: a second WARP pipeline on our video SSRC, registered on the call so
	// Call.SendVideoFrame can push encoded H.264 to the relay. Cleared when the loop exits.
	txVideoPipe, videoRtcp := senders.video, senders.videoRtcp
	vsender := &videoSender{
		pipe: txVideoPipe, stream: senders.videoStream,
		ch: ch, ssrc: videoSelfSsrc, callID: callID, keyframeRequired: true,
		log: log, diag: e.c.diag, call: call, capacity: linkCapacity{log: log},
	}
	if call != nil {
		vsender.requestIDR = call.requestVideoKeyframe
	}
	appSender := newAppDataSender(senders.appData, appDataSelfSsrc, func(packet []byte) (int, error) {
		if header, ok := rtp.ParseRtpHeader(packet); ok {
			e.c.diag.Emit("app_data", map[string]any{
				"event": "out", "ssrc": header.Ssrc, "seq": header.SequenceNumber,
				"ts": header.Timestamp, "pt": header.PayloadType, "bytes": len(packet),
			})
		}
		return ch.Send(packet)
	})
	e.mu.Lock()
	if m := e.calls[callID]; m != nil {
		vsender.active = m.localVideo
		vsender.sendGated = m.videoGate
		m.videoTx = vsender
		m.appDataTx = appSender
	}
	e.mu.Unlock()
	defer func() {
		appSender.close()
		vsender.mu.Lock()
		vsender.ch = nil
		vsender.mu.Unlock()
		e.mu.Lock()
		if m := e.calls[callID]; m != nil && m.videoTx == vsender { // not the next join's
			m.videoTx = nil
			m.appDataTx = nil
		}
		e.mu.Unlock()
	}()

	// Who is new, or has a new key a moment later than we do, cannot decode our video before
	// its next IDR. The others can, so it goes on until then.
	// They have not heard about our microphone and camera either.
	audienceTimer := time.AfterFunc(audienceSettle, func() {
		if call != nil && ctx.Err() == nil {
			call.requestVideoKeyframe()
			e.repeatOurState(callID, call)
		}
	})
	audienceTimer.Stop()
	defer audienceTimer.Stop()
	audioReceivers.onAudience(func() { audienceTimer.Reset(audienceSettle) })
	defer audioReceivers.onAudience(nil)
	var arrivals atomic.Uint64 // of members the relay was asked for
	uplink := newGroupUplink(refreshRelay, func(ctx context.Context) error {
		if err := e.openUplink(ctx, ch, allocateState); err != nil {
			return err
		}
		// Who gets our media only now cannot decode our camera before its next IDR.
		if call != nil {
			call.requestVideoKeyframe()
		}
		return nil
	}, func() {
		if ch.dropUplink() {
			log.Info().Msg("one other is left: one relay connection again")
		}
	}, log)
	ch.log = log
	uplink.ready = ch.ready
	ch.onUplinkLost(uplink.lost)
	defer uplink.stop()
	audioReceivers.onArrival(func(pid uint32) {
		uplink.heard(time.Now(), pid)
		arrivals.Add(1)
		refreshRelay()
	})
	defer audioReceivers.onArrival(nil)
	audioReceivers.onPacket(ch.heard)
	defer audioReceivers.onPacket(nil)
	allocateGroup := func(endpoint *relayEndpoint, roster *groupCallUpdate, send func([]byte) (int, error)) (bool, error) {
		var tx [12]byte
		if _, err := rand.Read(tx[:]); err != nil {
			return false, fmt.Errorf("generate group relay transaction ID: %w", err)
		}
		return allocateState.ApplyWithSubscriptions(
			endpoint,
			roster.Relay,
			streamSsrcs,
			appDataSelfSsrc,
			connectedRemoteParticipantPIDs(*roster, audioReceivers.selfID),
			arrivals.Load(),
			tx,
			func(packet []byte) error {
				_, err := send(packet)
				return err
			},
		)
	}

	var audioReception rtp.RtcpReceptionStatsSet
	var videoReception rtp.RtcpReceptionStatsSet
	if groupMode.Load() {
		if roster, _ := e.groupRelayRoster(callID); roster == nil {
			return fmt.Errorf("meowcaller: group media started without an authoritative relay snapshot")
		}
		// The relay can have moved while we were still dialling the first one.
		if _, _, err = e.refreshGroupRelay(ctx, callID, ch, elector, allocateGroup); err != nil {
			return fmt.Errorf("send initial group relay allocation: %w", err)
		}
		if roster, follow := e.groupRelayRoster(callID); follow && !elector.leaving {
			uplink.roster(ctx, time.Now(), connectedRemoteParticipantPIDs(*roster, audioReceivers.selfID))
		}
		audioReception.Retain(audioReceivers.ActiveAudioSSRCs())
		videoReception.Retain(audioReceivers.ActiveVideoSSRCs())
		activeParticipantIDs := audioReceivers.ActiveParticipantIDs()
		audioMixer.Retain(activeParticipantIDs)
		groupMixing.Store(shouldStartParticipantMixing(activeParticipantIDs))
	}

	askSilentCameras := func(now time.Time) {
		e.mu.Lock()
		m := e.calls[callID]
		multiParty := m != nil && m.multiParty()
		videoCall := multiParty && m.groupUpdate != nil && m.groupUpdate.Media == "video"
		e.mu.Unlock()
		if !multiParty {
			return
		}
		for _, r := range audioReceivers.silentCameras(now, videoCall) {
			packet, err := videoRtcp.pictureLossIndication(r.ssrc)
			if err == nil {
				_, err = ch.Send(packet)
			}
			log.Info().Err(err).Uint32("pid", r.pid).Uint32("ssrc", r.ssrc).Int("request", r.number).
				Float64("silent_s", r.silence.Seconds()).Msg("nothing comes of a member's camera, asking for a key frame")
		}
	}

	// Keepalive: re-send the Allocate AND a WhatsApp ping (0x0801) ~1 Hz. This matches the
	// working capture exactly — allocate+ping every second, NO STUN binding-requests at
	// all; the relay answers allocate-success + pong and bridges the peer's media.
	// Binding-requests instead flip the relay into ICE-consent mode and the bridge never
	// forms.
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		var tickCount uint64
		arriving := memberPackets{log: log}
		for {
			ticked := false
			var due <-chan time.Time // of the election
			if !elector.due.IsZero() {
				due = time.After(time.Until(elector.due))
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				ticked = true
			case <-relayNudge:
			case <-due:
			}
			var tx [12]byte
			_, _ = rand.Read(tx[:])
			ping := stun.BuildWhatsappPing(tx, log)
			allocateSent := false
			e.mu.Lock()
			currentCall := e.calls[callID]
			if currentCall != nil && currentCall.group {
				groupMode.Store(true)
			}
			e.mu.Unlock()
			if groupMode.Load() {
				sent, moved, err := e.refreshGroupRelay(ctx, callID, ch, elector, allocateGroup)
				if err != nil {
					log.Warn().Err(err).Str("call_id", callID).Msg("failed to refresh group relay allocation")
				}
				if moved {
					vsender.relayReconnected() // what was in flight to the old relay is lost
					// To a relay that was not elected we come after everybody else. To one that was,
					// all come at about the same time, and who is heard first is there.
					uplink.moved(time.Now(), elector.trying)
					if !elector.trying {
						audioReceivers.awaitAll()
					}
				}
				if roster, follow := e.groupRelayRoster(callID); follow {
					pids := connectedRemoteParticipantPIDs(*roster, audioReceivers.selfID)
					ch.retain(pids)
					if !elector.leaving || len(pids) < 2 { // else no relay to connect to; one other needs no uplink
						uplink.roster(ctx, time.Now(), pids)
					}
					if ticked {
						arriving.tick(time.Now(), roster.Relay.TransactionID, ch.Endpoint().relayName, audioReceivers.packetCounts())
					}
				}
				allocateSent = sent
				askSilentCameras(time.Now())
				activeParticipantIDs := audioReceivers.ActiveParticipantIDs()
				audioMixer.Retain(activeParticipantIDs)
				if shouldStartParticipantMixing(activeParticipantIDs) && !groupMixing.Load() {
					audioPlayoutMu.Lock()
					_, sink := callPlayerSink(call)
					if err := audioPlayout.Drain(sink); err != nil {
						log.Warn().Err(err).Msg("failed to drain direct audio before group playout")
					}
					groupMixing.Store(true)
					audioPlayoutMu.Unlock()
				}
			}
			var again []byte
			if !allocateSent {
				again = allocateState.Current()
			}
			if err := ch.KeepAlive(again, ping[:]); err != nil && !allocateSent {
				return
			}
			tickCount++
			e.c.diag.Emit("stun", map[string]any{
				"event": "keepalive", "tick": tickCount,
				"tx_id_hex": hex.EncodeToString(tx[:]), "ping_hex": hex.EncodeToString(ping[:]),
			})
		}
	}()

	// WhatsApp associates the RTP streams with an SRTCP session. Periodic compound
	// SR+SDES packets are required for the caller's video to start flowing to the
	// answerer, and give the peer a target for PLI/FIR recovery feedback.
	go func() {
		ticker := time.NewTicker(1500 * time.Millisecond)
		defer ticker.Stop()
		var sent uint64
		var videoReported uint32 // our video packets as of the last report
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				nowMs := uint64(now.UnixMilli())
				e.mu.Lock()
				current := e.calls[callID]
				if current != nil && current.group {
					groupMode.Store(true)
				}
				multiParty := current != nil && current.multiParty()
				peerCameraOff := current != nil && current.peerCameraOff
				e.mu.Unlock()
				if groupMode.Load() {
					audioReception.Retain(audioReceivers.ActiveAudioSSRCs())
					videoReception.Retain(audioReceivers.ActiveVideoSSRCs())
				}
				audioStats := txPipe.SenderStats()
				audioReports := audioReception.Reports(nowMs)
				_, err := sendMediaSrtcpReceptionReports(
					audioRtcp,
					&audioStats,
					nowMs,
					audioReports,
					groupMode.Load() && audioReceivers.HasCommittedGroupUpdate(),
					func(packet []byte) error {
						_, sendErr := ch.Send(packet)
						return sendErr
					},
				)
				if err != nil {
					return
				}
				videoStats := txVideoPipe.SenderStats()
				// Whoever sends us video gets our reports also while we send none. In a 1:1 call,
				// also once it has a roster, a report is a Sender Report if we sent video since the
				// one before, else a Receiver Report, and there is none on a camera that is off.
				// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/5c6f40166eec139569708e9583bccb90d82011a4/wacore/src/voip/session.rs#L368-L415
				videoReports := videoReception.Reports(nowMs)
				sending := videoStats.PacketsSent > 0
				if !multiParty {
					sending = videoStats.PacketsSent != videoReported
					if peerCameraOff {
						videoReports = nil
					}
					for _, report := range videoReports {
						vsender.capacity.reported(report)
					}
				}
				videoReported = videoStats.PacketsSent
				if call != nil {
					var told *rtp.RtcpReceptionReport
					if !multiParty && len(videoReports) > 0 {
						told = videoReports[0]
					}
					call.videoReport.Store(told)
				}
				if sending || len(videoReports) > 0 {
					sender := &videoStats
					if !sending {
						sender = nil
					}
					_, err = sendMediaSrtcpReceptionReports(
						videoRtcp,
						sender,
						nowMs,
						videoReports,
						multiParty && audioReceivers.HasCommittedGroupUpdate(),
						func(packet []byte) error {
							_, sendErr := ch.Send(packet)
							return sendErr
						},
					)
					if err != nil {
						return
					}
				}
				sent++
				if sent == 1 {
					log.Info().Msg("started periodic SRTCP sender reports")
				}
				e.c.diag.Emit("rtcp", map[string]any{
					"event": "sender_reports", "tick": sent,
					"audio_packets": txPipe.SenderStats().PacketsSent,
					"video_packets": videoStats.PacketsSent,
				})
			}
		}
	}()

	buf := make([]byte, 1500)
	var rtpIn, rtpSeen, unprotectFail, rtpInspect, vidIn, appDataIn, appDataUnprotectFail, videoFrameIn, videoSinkMissing, rtcpIn, rtcpAuthFail, groupForwardingInvalid, carriedIn, lateAudioDropped uint64
	// heardAudio takes one decoded audio packet, sent alone or carried by another packet.
	heardAudio := func(audio decodedParticipantAudio) {
		audioReception.Observe(audio.SSRC, audio.Sequence, audio.Timestamp, uint64(time.Now().UnixMilli()), SampleRate)
		e.c.diag.Emit("rtp", map[string]any{
			"event": "in", "ssrc": audio.SSRC, "seq": audio.Sequence,
			"ts": audio.Timestamp, "pt": audio.PayloadType, "marker": audio.Marker,
			"participant_id": audio.ParticipantID, "pid": audio.PID, "has_pid": audio.HasPID,
		})
		e.c.diag.Emit("srtp", map[string]any{
			"event": "frame_authenticated", "ssrc": audio.SSRC, "seq": audio.Sequence,
			"participant_id": audio.ParticipantID, "pid": audio.PID, "has_pid": audio.HasPID,
		})
		e.c.diag.Emit("media_in", map[string]any{
			"seq": audio.Sequence, "samples": len(audio.PCM),
			"pcm_rms": rmsFloat32(audio.PCM), "participant_id": audio.ParticipantID,
		})
		deliverParticipantAudio(call, audio, audioMixer, audioPlayout, &audioPlayoutMu, &groupMixing, log)
		if rtpIn++; rtpIn == 1 {
			log.Info().Msg("first RTP decoded from relay, inbound audio flowing")
			e.c.diag.Emit("meta", map[string]any{"event": "first_rtp_in", "call_id": callID})
			if call != nil {
				call.setPhase(CallPhaseActive)
				if fn := call.onReadyFn(); fn != nil {
					fn()
				}
			}
		}
	}
	// carriedAudio is the voice inside packets of other streams, which the audio stream then
	// lacks; its first packet is logged.
	carriedAudio := func(audio *decodedParticipantAudio) {
		if audio == nil {
			return
		}
		if carriedIn++; carriedIn == 1 {
			log.Info().Uint32("ssrc", audio.SSRC).Msg("first audio carried inside another stream's packet")
		}
		heardAudio(*audio)
	}
	// unreadable reports a stream whose packets show nothing, once there are a few: a person's
	// camera would otherwise be missing without a word.
	faults := streamFaults{}
	unreadable := func(h rtp.RtpHeader) {
		pid, stream, why := audioReceivers.unreadable(h, e.multiParty(callID))
		if packets, report := faults.add(time.Now(), streamFault{h.Ssrc, h.PayloadType, why}); report {
			log.Warn().Uint32("ssrc", h.Ssrc).Uint8("payload_type", h.PayloadType).Str("why", why).
				Uint32("pid", pid).Int("stream", stream).Int("packets", packets).
				Msg("a stream cannot be read: nothing of it is shown")
		}
	}
	fromRelay := relayFeedback{ours: videoSelfSsrc, log: log}
	fromMembers := memberReception{log: log, ours: []ownStream{
		{"audio", ssrc, txPipe}, {"video", videoSelfSsrc, txVideoPipe},
	}}
	overTheRelay := func() { // something of a member
		if ch.fromHere() {
			elector.packet(ch.Endpoint().relayName)
		}
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, err := ch.Recv(buf)
		if err != nil {
			return fmt.Errorf("relay recv: %w", err)
		}
		arrived := time.Now()
		currentRosterGeneration, activeReceivers := audioReceivers.ActiveReceiverSnapshot()
		if !hasRosterGeneration || currentRosterGeneration != rosterGeneration {
			for receiver, state := range videoReceiveStates {
				if _, active := activeReceivers[receiver]; active {
					continue
				}
				for _, stream := range state.cameras.streams {
					delete(lastVideoPLI, stream.ssrc)
				}
				delete(videoReceiveStates, receiver)
			}
			for receiver := range appDataReceivers {
				if _, active := activeReceivers[receiver]; !active {
					delete(appDataReceivers, receiver)
				}
			}
			fromMembers.retain(time.Now(), audioReceivers.ActivePIDs())
			rosterGeneration = currentRosterGeneration
			hasRosterGeneration = true
		}
		relayRx.Add(1)
		fromRelay.flush(time.Now())
		fromMembers.flush(time.Now())
		rawPkt := buf[:n]
		pkt, groupWrapped, groupValid := relay.UnwrapGroupForwardingPacket(rawPkt)
		if !groupValid {
			if groupForwardingInvalid++; groupForwardingInvalid == 1 {
				log.Warn().Int("packet_bytes", n).Hex("start", rawPkt[:min(n, 24)]).Msg("invalid group-forwarding relay packet")
			}
			continue
		}
		packetKind := relay.ClassifyRelayPacket(pkt)
		isRTP := packetKind == relay.RelayPacketRtp
		e.c.diag.Emit("relay", map[string]any{
			"event": "packet_in", "bytes": n, "is_rtp": isRTP,
			"group_wrapped": groupWrapped, "group_header_bytes": n - len(pkt),
		})
		switch packetKind {
		case relay.RelayPacketRtcp:
			senderSsrc, ok := rtp.ParseRtcpSenderSsrc(pkt)
			if !ok {
				continue
			}
			if senderSsrc == relayFeedbackSSRC {
				var seed []byte
				if roster, _ := e.groupRelayRoster(callID); roster != nil {
					seed = roster.Relay.HBHKey
				}
				if fromRelay.take(time.Now(), seed, pkt) {
					vsender.peerRequestedKeyframe()
				}
				continue
			}
			plain, index, ok := audioReceivers.UnprotectSRTCP(senderSsrc, pkt)
			if !ok {
				if rtcpAuthFail++; rtcpAuthFail == 1 {
					log.Warn().Uint32("ssrc", senderSsrc).Msg("peer SRTCP failed authentication")
				}
				e.c.diag.Emit("rtcp", map[string]any{
					"event": "auth_failed", "ssrc": senderSsrc, "bytes": n,
				})
				continue
			}
			overTheRelay()
			if rtcpIn++; rtcpIn == 1 {
				log.Info().Uint32("ssrc", senderSsrc).Uint32("index", index).Msg("first authenticated peer SRTCP received")
			}
			pid, _ := audioReceivers.streamOwner(senderSsrc)
			fromMembers.take(pid, plain)
			keyframe := rtp.RtcpRequestsKeyframe(plain, videoSelfSsrc)
			if keyframe {
				// Our video goes on until the IDR: the others can still decode it.
				vsender.peerRequestedKeyframe()
				log.Debug().Uint32("video_ssrc", videoSelfSsrc).Uint32("ssrc", senderSsrc).Uint32("pid", pid).
					Msg("peer requested a video keyframe")
			}
			if reportSsrc, ntpSeconds, ntpFraction, ok := rtp.ParseSenderReportTiming(plain); ok {
				nowMs := uint64(time.Now().UnixMilli())
				audioReception.ObserveSenderReport(reportSsrc, ntpSeconds, ntpFraction, nowMs)
				videoReception.ObserveSenderReport(reportSsrc, ntpSeconds, ntpFraction, nowMs)
			}
			e.c.diag.Emit("rtcp", map[string]any{
				"event": "in", "ssrc": senderSsrc, "index": index,
				"plain_bytes": len(plain), "requests_keyframe": keyframe,
			})
			continue
		case relay.RelayPacketStun:
			if answer, pids, news := allocateState.Answered(pkt); news {
				if answer.messageType == stun.MsgAllocateSuccess {
					elector.accepted()
					log.Info().Int("pids", pids).Msg("the relay accepted our allocate")
				} else {
					log.Warn().Uint16("code", answer.code).Int("pids", pids).Msg("the relay refused our allocate")
				}
			}
			mt, isStun := stun.StunMessageType(pkt)
			if isStun && mt == stun.MsgBindingRequest {
				resp, answered, err := allocateState.SendBindingSuccess(pkt, func(packet []byte) error {
					_, sendErr := ch.Reply(packet)
					return sendErr
				})
				if err != nil {
					return fmt.Errorf("relay send binding-success: %w", err)
				}
				if answered {
					e.c.diag.Emit("stun", map[string]any{
						"event": "binding_request_answered", "response_bytes": len(resp),
					})
				}
			}
			continue
		case relay.RelayPacketOther:
			continue
		}
		overTheRelay()
		if rtpSeen++; rtpSeen == 1 {
			log.Info().Int("bytes", n).Msg("first RTP-classified packet from relay, relay is bridging the peer's media")
		}
		vh, vok := rtp.ParseRtpHeader(pkt)
		if vok {
			if rtpInspect < 20 || vh.PayloadType == rtp.RtpPayloadTypeH264 || vh.PayloadType == rtp.RtpPayloadTypeAppData {
				log.Debug().
					Uint8("payload_type", vh.PayloadType).
					Uint32("ssrc", vh.Ssrc).
					Uint16("seq", vh.SequenceNumber).
					Uint32("timestamp", vh.Timestamp).
					Bool("marker", vh.Marker).
					Int("bytes", n).
					Msg("relay RTP packet summary")
			}
			rtpInspect++
		}
		if !vok {
			continue
		}
		kind := classifyMediaPayload(vh)
		if kind == mediaPayloadAppData {
			media, ok := audioReceivers.UnprotectAppData(pkt)
			if !ok {
				if appDataUnprotectFail++; appDataUnprotectFail == 1 {
					log.Warn().Uint32("ssrc", vh.Ssrc).Uint16("seq", vh.SequenceNumber).Msg("app-data RTP arrived but failed to unprotect")
				}
				e.c.diag.Emit("app_data", map[string]any{"event": "unprotect_failed", "ssrc": vh.Ssrc, "seq": vh.SequenceNumber})
				continue
			}
			receiver := appDataReceivers[media.receiver]
			if receiver == nil {
				receiver = &appDataReceiver{}
				appDataReceivers[media.receiver] = receiver
			}
			handled, err := handleGroupAppDataReaction(call, receiver, media)
			if err != nil {
				log.Warn().Err(err).Uint32("ssrc", media.Header.Ssrc).Uint16("seq", media.Header.SequenceNumber).Msg("invalid RTC app-data payload")
				e.c.diag.Emit("app_data", map[string]any{
					"event": "decode_failed", "ssrc": media.Header.Ssrc, "seq": media.Header.SequenceNumber,
					"error": err.Error(),
				})
				continue
			}
			e.c.diag.Emit("app_data", map[string]any{
				"event": "in", "ssrc": media.Header.Ssrc, "seq": media.Header.SequenceNumber,
				"ts": media.Header.Timestamp, "handled": handled,
				"participant_id": media.ParticipantID,
			})
			if handled {
				if appDataIn++; appDataIn == 1 {
					log.Info().Uint32("ssrc", media.Header.Ssrc).Msg("first RTC call reaction received")
				}
			}
			continue
		}
		// Demux H.264 (PT 97) to video and emit Annex-B access units on the marker bit.
		// Source of truth: https://github.com/JotaDev66/WaCalls/blob/2d6a1f666426049a89ef9541414e771acdcf8a16/internal/voip/call/callmanager_video.go#L86-L126
		if kind == mediaPayloadVideo {
			multiParty := e.multiParty(callID)
			media, vunok := audioReceivers.UnprotectVideo(pkt, multiParty)
			if !vunok {
				unreadable(vh)
				e.c.diag.Emit("video", map[string]any{"event": "unprotect_failed", "ssrc": vh.Ssrc, "seq": vh.SequenceNumber})
				continue
			}
			carriedAudio(media.Audio)
			vh = media.Header
			videoState := videoReceiveStates[media.receiver]
			if videoState == nil {
				videoState = &videoReceiveState{orientation: -1}
				videoReceiveStates[media.receiver] = videoState
			}
			arrivalMs := uint64(time.Now().UnixMilli())
			videoReception.Observe(vh.Ssrc, vh.SequenceNumber, vh.Timestamp, arrivalMs, 90000)
			videoReception.CountPayload(vh.Ssrc, media.Received, arrivalMs)
			if multiParty {
				if requests, silence := media.receiver.camera.packet(time.Now(), vh.Ssrc); requests > 0 {
					log.Info().Uint32("pid", media.PID).Uint32("ssrc", vh.Ssrc).Int("key_requests", requests).
						Float64("silent_s", silence.Seconds()).Msg("a silent camera sends again")
				}
				videoState.extensions.packet(log, media, pkt, len(activeReceivers))
			} else {
				vsender.capacity.packet(arrived, vh, len(pkt))
			}
			if videoWirePacket < videoWirePacketLimit {
				headerLen, _ := rtp.RtpHeaderByteLength(pkt)
				_, extension, _ := rtp.RtpExtensionProfileAndData(pkt)
				e.c.diag.Emit("video_wire", map[string]any{
					"event": "packet", "direction": "in", "call_id": callID,
					"packet": videoWirePacket, "frame": videoWireFrame,
					"ssrc": vh.Ssrc, "seq": vh.SequenceNumber, "rtp_ts": vh.Timestamp,
					"marker": vh.Marker, "header_hex": hex.EncodeToString(pkt[:headerLen]),
					"extension_hex": hex.EncodeToString(extension),
					"payload_bytes": len(media.Payload), "protected_bytes": len(pkt),
					"participant_id": media.ParticipantID,
				})
			}
			videoWirePacket++
			shown := videoState.cameras.shown
			units, recoveryNeeded, use := videoState.cameras.push(time.Now(), vh, rtp.FrameOrientation(pkt), media.Payload)
			if !use {
				continue
			}
			if now := videoState.cameras.shown; shown != nil && now != shown {
				log.Info().Uint32("pid", media.PID).Uint32("from", shown.ssrc).Uint32("ssrc", now.ssrc).
					Msg("a camera goes on in another stream")
			}
			asked := takeVideoPLI(call, recoveryNeeded, lastVideoPLI, vh.Ssrc, time.Now())
			if still, requests, report := videoState.wait.after(time.Now(), recoveryNeeded, asked); report {
				log.Warn().Uint32("ssrc", vh.Ssrc).Uint32("pid", media.PID).Bool("over", !recoveryNeeded).
					Float64("still_s", still.Seconds()).Int("key_requests", requests).
					Msg("a camera's picture stands still: it lost packets and waits for a key frame")
			}
			if asked {
				packet, feedbackErr := videoRtcp.pictureLossIndication(vh.Ssrc)
				if feedbackErr == nil {
					_, feedbackErr = ch.Send(packet)
				}
				if feedbackErr != nil {
					log.Warn().Err(feedbackErr).Uint32("ssrc", vh.Ssrc).Msg("failed to request video keyframe after RTP loss")
				}
			}
			for _, unit := range units {
				frame := unit.Data
				if unit.Orientation >= 0 && unit.Orientation != videoState.orientation {
					videoState.orientation = unit.Orientation
					if sink, ok := callVideoSink(call).(VideoOrientationSink); ok {
						sink.SetOrientation(unit.Orientation)
					}
					log.Debug().
						Int("orientation", unit.Orientation).
						Msg("updated peer video orientation from RTP")
					e.c.diag.Emit("video", map[string]any{
						"event": "orientation", "orientation": unit.Orientation,
					})
				}
				if videoWireFrame < videoWireFrameLimit {
					e.c.diag.Emit("video_wire", map[string]any{
						"event": "access_unit", "direction": "in", "call_id": callID,
						"frame": videoWireFrame, "ssrc": vh.Ssrc, "rtp_ts": unit.RTPTimestamp,
						"idr": rtp.AUHasIDR(frame), "bytes": len(frame),
					})
				}
				videoWireFrame++
				e.c.diag.Emit("video", map[string]any{"event": "frame", "ssrc": vh.Ssrc, "bytes": len(frame)})
				deliveredParticipantFrame := false
				if call != nil {
					deliveredParticipantFrame = call.dispatchParticipantVideoFrame(
						participantVideoFrame(media, unit))
				}
				if sink := callVideoSink(call); sink != nil {
					if err := sink.WriteVideo(frame); err != nil {
						log.Warn().Err(err).Uint32("ssrc", vh.Ssrc).Int("bytes", len(frame)).Msg("failed to write WhatsApp video frame to sink")
					} else {
						if videoFrameIn == 0 {
							log.Info().Uint32("ssrc", vh.Ssrc).Int("bytes", len(frame)).Msg("first WhatsApp video frame written to sink")
						}
						videoFrameIn++
					}
				} else if !deliveredParticipantFrame {
					if videoSinkMissing == 0 {
						log.Warn().Uint32("ssrc", vh.Ssrc).Int("bytes", len(frame)).Msg("WhatsApp video frame arrived with no sink attached")
					}
					videoSinkMissing++
				}
			}
			if vidIn++; vidIn == 1 {
				log.Info().Uint32("ssrc", vh.Ssrc).Msg("first video RTP demuxed from relay (NOT VALIDATED)")
				e.c.diag.Emit("meta", map[string]any{"event": "first_video_rtp_in", "call_id": callID, "ssrc": vh.Ssrc})
			}
			continue
		}
		if kind != mediaPayloadAudio {
			if e.multiParty(callID) {
				carriedAudio(audioReceivers.UnprotectAuxiliary(pkt))
			} else if vh.PayloadType == rtp.RtpPayloadTypeVideoFEC {
				if ssrc, received, ok := audioReceivers.VideoRepair(pkt); ok {
					videoReception.CountPayload(ssrc, received, uint64(time.Now().UnixMilli()))
				}
			}
			if vh.PayloadType != rtp.RtpPayloadTypeVideoFEC { // repairs nothing here, every camera has it
				unreadable(vh)
			}
			log.Debug().Uint8("payload_type", vh.PayloadType).Uint32("ssrc", vh.Ssrc).Msg("dropping unknown RTP payload")
			e.c.diag.Emit("rtp", map[string]any{
				"event": "unknown_payload", "pt": vh.PayloadType, "ssrc": vh.Ssrc,
				"seq": vh.SequenceNumber, "ts": vh.Timestamp,
			})
			continue
		}
		if audioReceivers.lateAudio(vh) {
			if lateAudioDropped++; lateAudioDropped == 1 {
				log.Debug().Uint32("ssrc", vh.Ssrc).Uint16("seq", vh.SequenceNumber).Msg("dropping late or duplicate audio RTP")
			}
			e.c.diag.Emit("rtp", map[string]any{"event": "late_dropped", "ssrc": vh.Ssrc, "seq": vh.SequenceNumber})
			continue
		}
		audio, ok := audioReceivers.DecodeAudio(pkt)
		if !ok {
			if unprotectFail++; unprotectFail == 1 {
				log.Warn().Uint32("ssrc", vh.Ssrc).Int("bytes", n).Msg("audio RTP did not match an authenticated active participant")
			}
			e.c.diag.Emit("srtp", map[string]any{"event": "unprotect_failed", "ssrc": vh.Ssrc, "bytes": n})
			continue
		}
		heardAudio(audio)
	}
}

// deliverParticipantAudio hands one decoded packet on: to the call's OnParticipantAudio
// callback, then to the mixer once several participants are active (groupMixing), else to
// the timestamped playout of the call's sink. The callback comes before that choice, so
// the switch to mixing does not show in it.
func deliverParticipantAudio(
	call *Call,
	audio decodedParticipantAudio,
	mixer *participantAudioMixer,
	playout *audioPlayoutBuffer,
	playoutMu *sync.Mutex,
	groupMixing *atomic.Bool,
	log zerolog.Logger,
) {
	if call != nil {
		call.dispatchParticipantAudio(audio)
	}
	// The switch to mixing drains the playout under this lock.
	playoutMu.Lock()
	defer playoutMu.Unlock()
	if groupMixing.Load() {
		mixer.Add(audio.ParticipantID, audio.PCM)
		return
	}
	_, sink := callPlayerSink(call)
	started, err := playout.Push(audio.Timestamp, audio.PCM, sink)
	if err != nil {
		log.Warn().Err(err).Msg("failed to write timestamp-aligned WhatsApp audio")
	}
	if started {
		log.Info().Int("prefill_ms", audioPlayoutPrefillSamples*1000/SampleRate).Msg("started timestamp-aligned inbound audio playout")
	}
}

func prepareWasmRelayStreamSSRCs(
	streamSSRCs [9]uint32,
	appDataSSRC uint32,
	random io.Reader,
) ([9]uint32, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/0911f20e97b858506a55ee6aa4f6a1ad73f19798/datasheets/group-video-reactions.md#L51-L65
	if random == nil {
		return [9]uint32{}, fmt.Errorf("meowcaller: relay stream SSRC random source is nil")
	}
	used := make(map[uint32]struct{}, len(streamSSRCs)+1)
	for _, ssrc := range streamSSRCs[:6] {
		if ssrc != 0 {
			used[ssrc] = struct{}{}
		}
	}
	if appDataSSRC != 0 {
		used[appDataSSRC] = struct{}{}
	}
	for i := 6; i < len(streamSSRCs); i++ {
		var selected bool
		for range 64 {
			var encoded [4]byte
			if _, err := io.ReadFull(random, encoded[:]); err != nil {
				return [9]uint32{}, fmt.Errorf("meowcaller: generate auxiliary video SSRC: %w", err)
			}
			candidate := binary.LittleEndian.Uint32(encoded[:])
			if candidate == 0 {
				continue
			}
			if _, exists := used[candidate]; exists {
				continue
			}
			streamSSRCs[i] = candidate
			used[candidate] = struct{}{}
			selected = true
			break
		}
		if !selected {
			return [9]uint32{}, fmt.Errorf("meowcaller: generate unique auxiliary video SSRC")
		}
	}
	return streamSSRCs, nil
}

// sendMediaSrtcpReceptionReports sends reports through send, as Sender Reports with stats or
// without them, when this stream sends nothing, as Receiver Reports.
func sendMediaSrtcpReceptionReports(
	sender *mediaSrtcpSender,
	stats *rtp.RtcpSenderStats,
	nowMs uint64,
	reports []*rtp.RtcpReceptionReport,
	groupMedia bool,
	send func([]byte) error,
) (int, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/bab582d4e799292478ccba2f8a86f2164d4737c3/datasheets/group-media-rtcp-feedback.md#L148-L156
	if sender == nil || send == nil {
		return 0, fmt.Errorf("meowcaller: SRTCP sender or send callback is nil")
	}
	if !groupMedia || len(reports) == 0 {
		var report *rtp.RtcpReceptionReport
		if len(reports) > 0 {
			report = reports[0]
		}
		packet, err := sender.senderReport(stats, nowMs, report)
		if err != nil {
			return 0, err
		}
		return 1, send(packet)
	}
	sent := 0
	for _, report := range reports {
		packet, err := sender.groupSenderReport(stats, nowMs, report)
		if err != nil {
			return sent, err
		}
		if err = send(packet); err != nil {
			return sent, err
		}
		sent++
	}
	return sent, nil
}

func handleGroupAppDataReaction(
	call *Call,
	receiver *appDataReceiver,
	media unprotectedParticipantMedia,
) (bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L10-L19
	reaction, ok, err := receiver.receive(media.Payload)
	if err != nil || !ok || call == nil {
		return false, err
	}
	if fn := call.onReactionFn(); fn != nil {
		fn(CallReaction{
			Emoji: reaction.emoji, ParticipantID: media.ParticipantID,
			Sender: media.UserJID, Device: media.DeviceJID,
			PID: media.PID, HasPID: media.HasPID,
			Removed: reaction.emoji == "",
		})
	}
	return true, nil
}

// callPlayerSink returns a Call's current Player and sink, tolerating a nil Call (an
// outbound call may never have had one attached).
func callPlayerSink(call *Call) (*Player, AudioSink) {
	if call == nil {
		return nil, nil
	}
	return call.playerAndSink()
}

// callVideoSink returns a Call's inbound-video sink, tolerating a nil Call.
func callVideoSink(call *Call) VideoSink {
	if call == nil {
		return nil
	}
	return call.videoSinkRef()
}

const defaultVideoRtpStepSamples = 90000 / 30

const (
	videoWirePacketLimit = 120
	videoWireFrameLimit  = 30
)

func videoRtpDurationSamples(duration time.Duration) uint32 {
	if duration <= 0 {
		return defaultVideoRtpStepSamples
	}
	samples := uint32((duration.Nanoseconds()*90000 + int64(time.Second)/2) / int64(time.Second))
	if samples == 0 {
		return defaultVideoRtpStepSamples
	}
	return samples
}

// mediaSenders are the keyed senders of our streams with their sequence numbers and
// counters. A call keeps them for a media loop after the first: the keys and SSRCs are the
// same, so numbers that began anew would repeat an SRTP keystream, and whoever heard the
// first loop would drop the packets as old.
type mediaSenders struct {
	audio, video, appData *MediaPipeline
	audioRtcp, videoRtcp  *mediaSrtcpSender
	videoStream           *rtp.VideoRtpStream
}

// newMediaSenders builds the senders and attaches them to receivers, which rekeys them.
func newMediaSenders(callKey []byte, selfLID, peerLID string, audioSSRC, videoSSRC, appDataSSRC uint32, receivers *participantReceiveRegistry, opts ...Option) (*mediaSenders, error) {
	s := &mediaSenders{videoStream: rtp.NewVideoRtpStream(videoSSRC, defaultVideoRtpStepSamples)}
	for _, p := range []struct {
		name string
		pipe **MediaPipeline
		ssrc uint32
	}{{"audio", &s.audio, audioSSRC}, {"video", &s.video, videoSSRC}, {"app-data", &s.appData, appDataSSRC}} {
		pipe, err := NewMediaPipeline(callKey, selfLID, peerLID, p.ssrc, FrameSamples, opts...)
		if err != nil {
			return nil, err
		}
		if err = receivers.attachSendPipeline(pipe); err != nil {
			return nil, fmt.Errorf("attach %s RTP sender: %w", p.name, err)
		}
		*p.pipe = pipe
	}
	for _, r := range []struct {
		name    string
		sender  **mediaSrtcpSender
		ssrc    uint32
		profile bool
	}{{"audio", &s.audioRtcp, audioSSRC, false}, {"video", &s.videoRtcp, videoSSRC, true}} {
		sender, err := newMediaSrtcpSender(callKey, selfLID, r.ssrc, r.profile)
		if err != nil {
			return nil, err
		}
		if err = receivers.attachSRTCPSender(sender); err != nil {
			return nil, fmt.Errorf("attach %s SRTCP sender: %w", r.name, err)
		}
		*r.sender = sender
	}
	return s, nil
}

// videoSender packetizes encoded H.264 access units (Annex-B) into PT-97 RTP, E2E-SRTP
// protects them with the video pipeline, and sends them to the relay. The send path is
// fed encoded H.264 (e.g. from the VideoBridge / WebCodecs), not raw frames.
//
// NOT VALIDATED: the video send media path is unproven.
type videoSender struct {
	mu               sync.Mutex
	call             *Call // for SetMediaPaused
	pipe             *MediaPipeline
	stream           *rtp.VideoRtpStream
	ch               videoPacketSender
	ssrc             uint32
	callID           string
	frame            uint64
	logged           bool
	active           bool
	sendGated        bool
	keyframeRequired bool
	requestIDR       func()
	congestionAsked  time.Time   // the last key frame request for a congestion drop
	congestionAsk    *time.Timer // the next one, held back by videoPLIInterval; nil: none
	capacity         linkCapacity
	log              zerolog.Logger
	diag             *diag.Recorder
}

// videoPacketSender is the relay channel as the video sender uses it.
type videoPacketSender interface {
	Send(packet []byte) (int, error)
	Backlog() (bytes uint64, wait time.Duration)
}

// The transport is congested, and an access unit not yet started is dropped whole, while its
// backlog exceeds both limits. The bytes are WhatsApp's own
// voip_settings.vid_rc.sctp_buffer_high_threshold_bytes, meant for a buffer without the
// bytes in flight; the relay channel's has them, hence the wait: a key frame of 25 kB needs
// four round trips on an SCTP association that has not sent as much yet, 600 ms at an RTT of
// 150 ms.
const (
	videoCongestionBufferedBytes = 15000
	videoCongestionWait          = 800 * time.Millisecond
)

type mediaSrtcpSender struct {
	mu      sync.Mutex
	keys    srtp.E2eSrtpKeys
	ssrc    uint32
	cname   [rtp.WhatsappRtcpCnameLen]byte
	profile bool
	index   uint32
}

type mediaSrtcpReceiver struct {
	mu   sync.Mutex
	keys srtp.E2eSrtpKeys
}

func newMediaSrtcpReceiver(callKey []byte, peerLID string) (*mediaSrtcpReceiver, error) {
	keys, err := srtp.DeriveE2eSrtcpKeys(callKey, rtp.FormatE2ESrtpParticipantID(peerLID))
	if err != nil {
		return nil, err
	}
	return &mediaSrtcpReceiver{keys: keys}, nil
}

func (r *mediaSrtcpReceiver) rekey(callKey []byte, peerLID string) error {
	keys, err := srtp.DeriveE2eSrtcpKeys(callKey, rtp.FormatE2ESrtpParticipantID(peerLID))
	if err != nil {
		return err
	}
	r.installKeys(keys)
	return nil
}

func (r *mediaSrtcpReceiver) installKeys(keys srtp.E2eSrtpKeys) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	r.mu.Lock()
	r.keys = keys
	r.mu.Unlock()
}

func (r *mediaSrtcpReceiver) unprotect(senderSSRC uint32, packet []byte) ([]byte, uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return srtp.UnprotectSrtcp(&r.keys, senderSSRC, packet)
}

func newMediaSrtcpSender(callKey []byte, selfLID string, ssrc uint32, profile bool) (*mediaSrtcpSender, error) {
	keys, err := srtp.DeriveE2eSrtcpKeys(callKey, rtp.FormatE2ESrtpParticipantID(selfLID))
	if err != nil {
		return nil, err
	}
	var entropy [12]byte
	_, _ = rand.Read(entropy[:])
	return &mediaSrtcpSender{
		keys: keys, ssrc: ssrc, cname: rtp.BuildWhatsappRtcpCname(entropy),
		profile: profile, index: 1,
	}, nil
}

func (s *mediaSrtcpSender) installKeys(keys srtp.E2eSrtpKeys) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	s.mu.Lock()
	s.keys = keys
	s.mu.Unlock()
}

func (s *mediaSrtcpSender) senderReport(stats *rtp.RtcpSenderStats, nowMs uint64, report *rtp.RtcpReceptionReport) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	plain := rtp.BuildSenderReportWithSdesAndReception(s.ssrc, stats, nowMs, &s.cname, report, s.profile)
	packet, err := srtp.ProtectSrtcp(&s.keys, s.ssrc, s.index, plain)
	if err == nil {
		s.index++
	}
	return packet, err
}

func (s *mediaSrtcpSender) groupSenderReport(stats *rtp.RtcpSenderStats, nowMs uint64, report *rtp.RtcpReceptionReport) ([]byte, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/6e202a6d6ec5a9384bae6ccbe621966edeee6592/datasheets/group-media-rtcp-feedback.md#L53-L75
	s.mu.Lock()
	defer s.mu.Unlock()
	plain := rtp.BuildGroupSenderReport(s.ssrc, stats, nowMs, report, rtp.RTCPGroupReportExtension{})
	packet, err := srtp.ProtectSrtcp(&s.keys, s.ssrc, s.index, plain)
	if err == nil {
		s.index++
	}
	return packet, err
}

// participantVideoFrame is the frame handed to Call.OnParticipantVideoFrame for one
// complete access unit; media is the packet of the same camera that completed or released it.
func participantVideoFrame(media unprotectedParticipantMedia, unit rtp.VideoAccessUnit) ParticipantVideoFrame {
	return ParticipantVideoFrame{
		ParticipantID: media.ParticipantID,
		Sender:        media.UserJID,
		Device:        media.DeviceJID,
		PID:           media.PID,
		HasPID:        media.HasPID,
		SSRC:          media.Header.Ssrc,
		Orientation:   unit.Orientation,
		RTPTimestamp:  unit.RTPTimestamp,
		AccessUnit:    unit.Data,
	}
}

// takeVideoPLI reports whether this video packet should send a PLI to its sender: as long as
// a loss withholds the sender's pictures (one PLI can get lost as well), or when the application asked with Call.RequestPeerKeyframe or, for this
// sender, Call.RequestParticipantKeyframe. The request is
// cleared only when a PLI actually goes out, so one that meets the throttle stays pending
// for the next packet instead of being lost.
func takeVideoPLI(call *Call, recoveryNeeded bool, lastSent map[uint32]time.Time, mediaSSRC uint32, now time.Time) bool {
	want := recoveryNeeded || (call != nil && call.keyframeWanted(mediaSSRC))
	if !want || !shouldSendVideoPLI(lastSent, mediaSSRC, now) {
		return false
	}
	if call != nil {
		call.keyframeRequested(mediaSSRC)
	}
	return true
}

func shouldSendVideoPLI(lastSent map[uint32]time.Time, mediaSSRC uint32, now time.Time) bool {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	if lastSent == nil {
		return false
	}
	if previous, ok := lastSent[mediaSSRC]; ok && now.Sub(previous) < videoPLIInterval {
		return false
	}
	lastSent[mediaSSRC] = now
	return true
}

func (s *mediaSrtcpSender) pictureLossIndication(mediaSSRC uint32) ([]byte, error) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	s.mu.Lock()
	defer s.mu.Unlock()
	plain := rtp.BuildPictureLossIndication(s.ssrc, mediaSSRC, s.profile)
	packet, err := srtp.ProtectSrtcp(&s.keys, s.ssrc, s.index, plain[:])
	if err == nil {
		s.index++
	}
	return packet, err
}

func (vs *videoSender) protectAccessUnit(au []byte, duration time.Duration) [][]byte {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return vs.protectAccessUnitLocked(au, duration)
}

func (vs *videoSender) protectAccessUnitLocked(au []byte, duration time.Duration) [][]byte {
	if !vs.active || vs.sendGated {
		return nil
	}
	idr := rtp.AUHasIDR(au)
	if vs.keyframeRequired && !idr {
		return nil
	}
	nalus := rtp.SplitAnnexB(au)
	var packedAccessUnit []byte
	for _, n := range nalus {
		if len(n) == 0 || n[0]&0x1f == 9 {
			continue
		}
		if len(packedAccessUnit) > 0 {
			packedAccessUnit = append(packedAccessUnit, 0, 0, 0, 1)
		}
		packedAccessUnit = append(packedAccessUnit, n...)
	}
	if len(packedAccessUnit) == 0 {
		return nil
	}
	// WhatsApp fragments the complete Annex-B access unit as one RTP NAL unit.
	payloads := rtp.PackageH264NALU(packedAccessUnit)
	captureWire := vs.frame < videoWireFrameLimit
	if captureWire {
		vs.diag.Emit("video_wire", map[string]any{
			"event": "access_unit", "direction": "out", "call_id": vs.callID,
			"frame": vs.frame, "ssrc": vs.ssrc, "idr": idr, "bytes": len(au),
			"duration_ms": duration.Milliseconds(),
		})
	}
	vs.stream.SetTimestampStride(videoRtpDurationSamples(duration))
	mediaFrameInfo := rtp.VideoMediaFrameInfoDelta
	if idr {
		mediaFrameInfo = rtp.VideoMediaFrameInfoIDR
	}
	packets := make([][]byte, 0, len(payloads))
	for i, payload := range payloads {
		header := vs.stream.NextPacket(i == len(payloads)-1, mediaFrameInfo)
		header.VideoExtension.FastRR = vs.capacity.fastRR(time.Now())
		packet, err := vs.pipe.ProtectRTP(&header, payload)
		if err == nil {
			packets = append(packets, packet)
			if captureWire {
				headerBytes := rtp.EncodeRtpHeader(&header)
				_, extension, _ := rtp.RtpExtensionProfileAndData(headerBytes)
				vs.diag.Emit("video_wire", map[string]any{
					"event": "packet", "direction": "out", "call_id": vs.callID,
					"frame": vs.frame, "packet": i, "ssrc": header.Ssrc,
					"seq": header.SequenceNumber, "rtp_ts": header.Timestamp, "marker": header.Marker,
					"header_hex":    hex.EncodeToString(headerBytes),
					"extension_hex": hex.EncodeToString(extension),
					"payload_bytes": len(payload), "protected_bytes": len(packet),
				})
			}
		}
	}
	if len(packets) > 0 && idr {
		vs.keyframeRequired = false
	}
	return packets
}

// relayReconnected holds video for a fresh IDR after the relay channel was
// replaced, and asks the source for one.
func (vs *videoSender) relayReconnected() {
	if vs == nil {
		return
	}
	vs.mu.Lock()
	vs.keyframeRequired = true
	live := vs.active && !vs.sendGated
	vs.mu.Unlock()
	if live && vs.requestIDR != nil {
		vs.requestIDR()
	}
}

func (vs *videoSender) enable(sendGated bool) {
	vs.mu.Lock()
	needsRecovery := !vs.active || (vs.sendGated && !sendGated)
	vs.active = true
	vs.sendGated = sendGated
	vs.keyframeRequired = vs.keyframeRequired || needsRecovery
	vs.mu.Unlock()
}

func (vs *videoSender) disable() {
	vs.mu.Lock()
	vs.active = false
	vs.sendGated = false
	vs.keyframeRequired = true
	vs.mu.Unlock()
}

// peerRequestedKeyframe passes a peer's PLI/FIR on to the source without gating
// our own stream on it.
func (vs *videoSender) peerRequestedKeyframe() {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip/engine.rs#L2205-L2215
	if vs != nil && vs.requestIDR != nil {
		vs.requestIDR()
	}
}

// waitsForKeyframe reports whether an open sender drops everything until an IDR.
func (vs *videoSender) waitsForKeyframe() bool {
	if vs == nil {
		return false
	}
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return vs.ch != nil && vs.active && !vs.sendGated && vs.keyframeRequired
}

// dropsUntilIDR reports whether the sender takes nothing but an IDR next, also while it is
// closed; without a sender there is no media yet, and none before an IDR.
func (vs *videoSender) dropsUntilIDR() bool {
	if vs == nil {
		return true
	}
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return vs.keyframeRequired
}

// send fragments one Annex-B access unit into PT-97 RTP packets (marker on the last) and
// sends them to the relay. While the relay channel is congested the access unit is
// dropped whole and video waits for the next IDR, which the source is asked for, at most
// once per videoPLIInterval: the IDR may meet the same congestion.
func (vs *videoSender) send(au []byte, duration time.Duration) {
	if vs == nil || len(au) == 0 {
		return
	}
	if vs.sendLocked(au, duration) {
		vs.log.Debug().
			Uint32("ssrc", vs.ssrc).
			Int("access_unit_bytes", len(au)).
			Msg("relay channel congested, dropped video access unit and asked for an IDR")
		vs.askAfterCongestion()
	}
}

// askAfterCongestion asks the source for the IDR a congestion drop costs, now or once
// videoPLIInterval is over since the last such request.
func (vs *videoSender) askAfterCongestion() {
	if vs.requestIDR == nil {
		return
	}
	vs.mu.Lock()
	if vs.congestionAsk != nil {
		vs.mu.Unlock()
		return
	}
	if early := videoPLIInterval - time.Since(vs.congestionAsked); early > 0 {
		vs.congestionAsk = time.AfterFunc(early, func() {
			vs.mu.Lock()
			vs.congestionAsk = nil
			vs.mu.Unlock()
			if vs.waitsForKeyframe() {
				vs.askAfterCongestion()
			}
		})
		vs.mu.Unlock()
		return
	}
	vs.congestionAsked = time.Now()
	vs.mu.Unlock()
	vs.requestIDR()
}

// sendLocked sends one access unit and reports whether a congestion drop needs a
// fresh IDR from the source.
func (vs *videoSender) sendLocked(au []byte, duration time.Duration) (askIDR bool) {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if vs.ch == nil {
		return false
	}
	if vs.call.losesMedia() {
		vs.keyframeRequired = true // the frames after this one refer to it
		return false
	}
	if backlog, wait := vs.ch.Backlog(); backlog > videoCongestionBufferedBytes && wait > videoCongestionWait {
		// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip/driver.rs#L586-L604
		if !vs.active || vs.sendGated {
			return false
		}
		askIDR = !vs.keyframeRequired || rtp.AUHasIDR(au)
		vs.keyframeRequired = true
		return askIDR
	}
	packets := vs.protectAccessUnitLocked(au, duration)
	if len(packets) == 0 {
		return false
	}
	sent := 0
	wireBytes := 0
	for _, pkt := range packets {
		if _, err := vs.ch.Send(pkt); err != nil {
			return false
		}
		sent++
		wireBytes += len(pkt)
	}
	frame := vs.frame
	if sent > 0 {
		vs.frame++
		if frame < 10 || frame%30 == 0 {
			vs.diag.Emit("video_out", map[string]any{
				"event": "frame", "call_id": vs.callID, "frame": frame,
				"ssrc": vs.ssrc, "rtp_ts": vs.pipe.SenderStats().RtpTimestamp,
				"packets": sent, "access_unit_bytes": len(au),
				"wire_bytes": wireBytes, "duration_ms": duration.Milliseconds(),
				"duration_samples": videoRtpDurationSamples(duration),
			})
		}
	}
	if sent > 0 && !vs.logged {
		vs.logged = true
		vs.log.Info().
			Int("packets", sent).
			Uint32("ssrc", vs.ssrc).
			Msg("first video RTP sent to relay, outbound video flowing")
	}
	return false
}

// rmsFloat32 returns the root-mean-square level of a PCM frame, a cheap loudness
// metric for the media diagnostic streams (avoids inlining raw float32 PCM).
func rmsFloat32(f []float32) float64 {
	if len(f) == 0 {
		return 0
	}
	var sum float64
	for _, s := range f {
		sum += float64(s) * float64(s)
	}
	return math.Sqrt(sum / float64(len(f)))
}
