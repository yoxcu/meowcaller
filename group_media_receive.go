package meowcaller

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/mlow"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
)

type participantAudioDecoder interface {
	Decode([]byte) []float32
}

type decodedParticipantAudio struct {
	ParticipantID string
	UserJID       types.JID
	DeviceJID     types.JID
	PID           uint32
	HasPID        bool
	SSRC          uint32
	PayloadType   uint8
	Sequence      uint16
	Timestamp     uint32
	Marker        bool
	PCM           []float32
}

type unprotectedParticipantMedia struct {
	ParticipantID string
	UserJID       types.JID
	DeviceJID     types.JID
	PID           uint32
	HasPID        bool
	Header        rtp.RtpHeader
	Payload       []byte
	// Received is rtp.ReceivedPayloadLen of a video packet.
	Received int
	// Audio is the voice packet of the same participant this packet carried, if any; Payload
	// is without it.
	Audio    *decodedParticipantAudio
	receiver *participantAudioReceiver
}

type participantAudioReceiver struct {
	mu            sync.Mutex
	userJID       types.JID
	deviceJID     types.JID
	participantID string
	pid           uint32
	hasPID        bool
	ssrc          uint32
	streamSSRCs   [9]uint32
	videoSSRC     uint32
	appDataSSRC   uint32
	pipe          *MediaPipeline
	videoPipe     *MediaPipeline
	appDataPipe   *MediaPipeline
	srtcp         *mediaSrtcpReceiver
	decoder       participantAudioDecoder
	// auxiliaryROC is the ROC state of the streams without a pipeline of their own.
	auxiliaryROC map[uint32]*srtp.RecvRocTracker
	adopted      []uint32         // its streams in participantReceiveRegistry.adopted, oldest first
	arrived      *lateAudioFilter // of the audio stream, sent alone or carried
	log          zerolog.Logger
	// audioType is the payload type of the last audio packet, 0 before the first;
	// typeChanges counts its changes.
	audioType    uint8
	typeChanges  int
	malformedRED uint32 // audio payloads whose RED layer did not parse
	videoStanzas atomic.Uint32
	camera       silentCamera
	awaited      atomic.Bool   // its PID is new: no packet of its has authenticated since
	packets      atomic.Uint64 // authenticated
}

type installedGroupRawEpoch struct {
	transactionID uint32
	rawKey        []byte
}

type participantReceiverMetadata struct {
	receiver  *participantAudioReceiver
	userJID   types.JID
	deviceJID types.JID
	pid       uint32
}

type preparedGroupRawEpoch struct {
	sendKeys        srtp.E2eSrtpKeys
	sendRTCPKeys    srtp.E2eSrtpKeys
	receiveKeys     map[*participantAudioReceiver]srtp.E2eSrtpKeys
	receiveRTCPKeys map[*participantAudioReceiver]srtp.E2eSrtpKeys
}

type preparedParticipantReceiveUpdate struct {
	transactionID               uint32
	byDeviceID                  map[string]*participantAudioReceiver
	byPID                       map[uint32]*participantAudioReceiver
	bySSRC                      map[uint32]*participantAudioReceiver
	byVideoSSRC                 map[uint32]*participantAudioReceiver
	byAppDataSSRC               map[uint32]*participantAudioReceiver
	bySRTCPSSRC                 map[uint32]*participantAudioReceiver
	metadata                    []participantReceiverMetadata
	newReceivers                []*participantAudioReceiver
	consumedPendingTransactions []uint32
	epoch                       *preparedGroupRawEpoch
	epochTransactionID          uint32
	epochRawKey                 []byte
	replaceInstalledEpoch       bool
}

type participantReceiveRegistry struct {
	mu               sync.RWMutex
	callID           string
	callKey          []byte
	selfLID          string
	selfID           string
	fallbackID       string
	transactionID    uint32
	rosterGeneration uint64
	hasGroupUpdate   bool
	decoderFactory   func() participantAudioDecoder
	byDeviceID       map[string]*participantAudioReceiver
	byPID            map[uint32]*participantAudioReceiver
	bySSRC           map[uint32]*participantAudioReceiver
	byVideoSSRC      map[uint32]*participantAudioReceiver
	byAppDataSSRC    map[uint32]*participantAudioReceiver
	bySRTCPSSRC      map[uint32]*participantAudioReceiver
	adoptMu          sync.Mutex                           // the next two; taken with mu held
	adopted          map[uint32]*participantAudioReceiver // streams whose SSRC says nothing (adopt)
	strangers        map[uint32]int                       // tries of those nobody's key opens
	sendPipes        []*MediaPipeline
	srtcpSenders     []*mediaSrtcpSender
	pendingEpochs    map[uint32][]byte
	installedEpoch   installedGroupRawEpoch
	hasEpoch         bool
	log              zerolog.Logger
	names            jidNames
	carriedUnread    sync.Once
	audience         func()           // onAudience's; nil: none
	arrival          func(pid uint32) // onArrival's; nil: none
	packet           func(pid uint32) // onPacket's
}

func newParticipantReceiveRegistry(
	callID string,
	callKey []byte,
	selfLID string,
	peerLID string,
	decoderFactory func() participantAudioDecoder,
	opts ...Option,
) (*participantReceiveRegistry, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L24-L44
	if decoderFactory == nil {
		decoderFactory = func() participantAudioDecoder {
			return mlow.NewMlowDecoder()
		}
	}
	cfg := resolveConfig(opts)
	r := &participantReceiveRegistry{
		callID:         callID,
		callKey:        append([]byte(nil), callKey...),
		selfLID:        selfLID,
		selfID:         rtp.FormatE2ESrtpParticipantID(selfLID),
		decoderFactory: decoderFactory,
		byDeviceID:     make(map[string]*participantAudioReceiver),
		byPID:          make(map[uint32]*participantAudioReceiver),
		bySSRC:         make(map[uint32]*participantAudioReceiver),
		byVideoSSRC:    make(map[uint32]*participantAudioReceiver),
		byAppDataSSRC:  make(map[uint32]*participantAudioReceiver),
		bySRTCPSSRC:    make(map[uint32]*participantAudioReceiver),
		pendingEpochs:  make(map[uint32][]byte),
		adopted:        make(map[uint32]*participantAudioReceiver),
		strangers:      make(map[uint32]int),
		log:            cfg.log,
		names:          cfg.names,
	}
	peerJID, err := types.ParseJID(peerLID)
	if err != nil {
		return nil, fmt.Errorf("meowcaller: parse initial media peer: %w", err)
	}
	receiver, err := r.newReceiver(peerJID.ToNonAD(), peerJID, 0, false)
	if err != nil {
		return nil, err
	}
	r.fallbackID = receiver.participantID
	r.byDeviceID[receiver.participantID] = receiver
	r.bySSRC[receiver.ssrc] = receiver
	r.byVideoSSRC[receiver.videoSSRC] = receiver
	r.byAppDataSSRC[receiver.appDataSSRC] = receiver
	for _, streamSSRC := range receiver.streamSSRCs {
		r.bySRTCPSSRC[streamSSRC] = receiver
	}
	return r, nil
}

// peerLog is the logger rtp and srtp get for a derivation from a peer's participant ID.
// They print that ID raw, and a peer is not always named by its LID: the initial media
// peer is the 1:1 peer or an incoming group call's creator, and RekeyFallback's is an
// <accept>'s from, a phone-number device whenever the stanza names one. With a
// formatter set they get none (their Trace lines about a peer are dropped) and
// newReceiver writes their one Debug line itself.
func (r *participantReceiveRegistry) peerLog() zerolog.Logger {
	if r.names != nil {
		return zerolog.Nop()
	}
	return r.log
}

func (r *participantReceiveRegistry) newReceiver(userJID, deviceJID types.JID, pid uint32, hasPID bool) (*participantAudioReceiver, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L37-L44
	participantID := rtp.FormatE2ESrtpParticipantID(deviceJID.String())
	streamSSRCs, err := rtp.DeriveWasmRelayStreamSsrcs(r.callID, participantID, r.peerLog())
	if err != nil {
		return nil, fmt.Errorf("meowcaller: derive participant stream SSRCs: %w", err)
	}
	if r.names != nil {
		// rtp's own line, with the participant named by the formatter.
		r.log.Debug().
			Str("call_id", r.callID).
			Str("lid", r.names.text(participantID)).
			Int("stream_count", len(streamSSRCs)).
			Msg("derived relay stream ssrcs")
	}
	ssrc := streamSSRCs[0]
	videoSSRC, err := rtp.DeriveWasmParticipantSsrc(r.callID, participantID, rtp.VideoSlotWord, r.peerLog())
	if err != nil {
		return nil, fmt.Errorf("meowcaller: derive participant video SSRC: %w", err)
	}
	appDataSSRC, err := rtp.DeriveWasmParticipantSsrc(r.callID, participantID, rtp.AppDataSlotWord, r.peerLog())
	if err != nil {
		return nil, fmt.Errorf("meowcaller: derive participant app-data SSRC: %w", err)
	}
	pipe, err := NewMediaPipeline(r.callKey, r.selfLID, deviceJID.String(), ssrc, FrameSamples, WithLogger(r.log), WithJIDFormatter(r.names))
	if err != nil {
		return nil, fmt.Errorf("meowcaller: create participant receive pipeline: %w", err)
	}
	videoPipe, err := NewMediaPipeline(r.callKey, r.selfLID, deviceJID.String(), videoSSRC, FrameSamples, WithLogger(r.log), WithJIDFormatter(r.names))
	if err != nil {
		return nil, fmt.Errorf("meowcaller: create participant video receive pipeline: %w", err)
	}
	appDataPipe, err := NewMediaPipeline(r.callKey, r.selfLID, deviceJID.String(), appDataSSRC, FrameSamples, WithLogger(r.log), WithJIDFormatter(r.names))
	if err != nil {
		return nil, fmt.Errorf("meowcaller: create participant app-data receive pipeline: %w", err)
	}
	srtcpReceiver, err := newMediaSrtcpReceiver(r.callKey, deviceJID.String())
	if err != nil {
		return nil, fmt.Errorf("meowcaller: create participant SRTCP receiver: %w", err)
	}
	receiver := &participantAudioReceiver{
		userJID: userJID, deviceJID: deviceJID, participantID: participantID,
		pid: pid, hasPID: hasPID, ssrc: ssrc, streamSSRCs: streamSSRCs,
		videoSSRC: videoSSRC, appDataSSRC: appDataSSRC,
		pipe: pipe, videoPipe: videoPipe, appDataPipe: appDataPipe,
		srtcp: srtcpReceiver, decoder: r.decoderFactory(), arrived: newLateAudioFilter(),
		log: r.log.With().Str("participant_id", r.names.text(participantID)).Logger(),
	}
	receiver.awaited.Store(hasPID)
	return receiver, nil
}

func (r *participantReceiveRegistry) ApplyGroupUpdateTransaction(
	update groupCallUpdate,
	apply func(commit func()) error,
) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L100-L141
	if apply == nil {
		return fmt.Errorf("meowcaller: group update apply callback is nil")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// The same transaction again completes the roster (mergeGroupUpdate).
	if r.hasGroupUpdate && update.TransactionID < r.transactionID {
		return nil
	}
	prepared, err := r.prepareGroupUpdateLocked(update)
	if err != nil {
		return err
	}
	committed := false
	commitCalls := 0
	defer func() {
		prepared.clear(!committed)
	}()
	commit := func() {
		commitCalls++
		if committed {
			return
		}
		r.commitGroupUpdateLocked(prepared)
		committed = true
	}
	if err = apply(commit); err != nil {
		if committed {
			r.log.Error().
				Err(err).
				Str("call_id", r.callID).
				Uint32("transaction_id", update.TransactionID).
				Msg("group update apply failed after commit")
			return nil
		}
		return err
	}
	if commitCalls > 1 {
		r.log.Error().
			Str("call_id", r.callID).
			Uint32("transaction_id", update.TransactionID).
			Int("commit_calls", commitCalls).
			Msg("group update apply invoked commit more than once")
	}
	if !committed {
		return fmt.Errorf("meowcaller: group update apply completed without commit")
	}
	return nil
}

func (r *participantReceiveRegistry) ApplyGroupUpdate(update groupCallUpdate) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L83-L100
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L139-L141
	return r.ApplyGroupUpdateTransaction(update, func(commit func()) error {
		commit()
		return nil
	})
}

func (r *participantReceiveRegistry) prepareGroupUpdateLocked(
	update groupCallUpdate,
) (*preparedParticipantReceiveUpdate, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L110-L120
	prepared := &preparedParticipantReceiveUpdate{
		transactionID: update.TransactionID,
		byDeviceID:    make(map[string]*participantAudioReceiver),
		byPID:         make(map[uint32]*participantAudioReceiver),
		bySSRC:        make(map[uint32]*participantAudioReceiver),
		byVideoSSRC:   make(map[uint32]*participantAudioReceiver),
		byAppDataSSRC: make(map[uint32]*participantAudioReceiver),
		bySRTCPSSRC:   make(map[uint32]*participantAudioReceiver),
	}
	hasConnectedRemotePID := false
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if !device.HasPID {
				continue
			}
			// Source of truth: https://github.com/purpshell/meowcaller/blob/e34f414e423e6e45863d19dcfdd7e658f5f1314a/datasheets/group-media-receive.md#L24-L42
			participantID := rtp.FormatE2ESrtpParticipantID(device.JID.String())
			if participantID == r.selfID {
				continue
			}
			hasConnectedRemotePID = true
			if _, exists := prepared.byDeviceID[participantID]; exists {
				prepared.clear(true)
				return nil, fmt.Errorf("meowcaller: duplicate group participant device %s", r.names.text(participantID))
			}
			receiver := r.byDeviceID[participantID]
			if receiver == nil {
				var err error
				receiver, err = r.newReceiver(participant.JID, device.JID, device.PID, true)
				if err != nil {
					prepared.clear(true)
					return nil, err
				}
				prepared.newReceivers = append(prepared.newReceivers, receiver)
			}
			if _, exists := prepared.byPID[device.PID]; exists {
				prepared.clear(true)
				return nil, fmt.Errorf("meowcaller: duplicate group participant PID %d", device.PID)
			}
			if _, exists := prepared.bySSRC[receiver.ssrc]; exists {
				prepared.clear(true)
				return nil, fmt.Errorf("meowcaller: duplicate group participant SSRC %d", receiver.ssrc)
			}
			if _, exists := prepared.byVideoSSRC[receiver.videoSSRC]; exists {
				prepared.clear(true)
				return nil, fmt.Errorf("meowcaller: duplicate group participant video SSRC %d", receiver.videoSSRC)
			}
			if _, exists := prepared.byAppDataSSRC[receiver.appDataSSRC]; exists {
				prepared.clear(true)
				return nil, fmt.Errorf("meowcaller: duplicate group participant app-data SSRC %d", receiver.appDataSSRC)
			}
			for _, streamSSRC := range receiver.streamSSRCs {
				if _, exists := prepared.bySRTCPSSRC[streamSSRC]; exists {
					prepared.clear(true)
					return nil, fmt.Errorf("meowcaller: duplicate group participant stream SSRC %d", streamSSRC)
				}
				prepared.bySRTCPSSRC[streamSSRC] = receiver
			}
			prepared.byDeviceID[participantID] = receiver
			prepared.byPID[device.PID] = receiver
			prepared.bySSRC[receiver.ssrc] = receiver
			prepared.byVideoSSRC[receiver.videoSSRC] = receiver
			prepared.byAppDataSSRC[receiver.appDataSSRC] = receiver
			prepared.metadata = append(prepared.metadata, participantReceiverMetadata{
				receiver: receiver, userJID: participant.JID,
				deviceJID: device.JID, pid: device.PID,
			})
		}
	}
	if !hasConnectedRemotePID {
		fallback := r.byDeviceID[r.fallbackID]
		if fallback != nil {
			prepared.byDeviceID[r.fallbackID] = fallback
			prepared.bySSRC[fallback.ssrc] = fallback
			prepared.byVideoSSRC[fallback.videoSSRC] = fallback
			prepared.byAppDataSSRC[fallback.appDataSSRC] = fallback
			for _, streamSSRC := range fallback.streamSSRCs {
				prepared.bySRTCPSSRC[streamSSRC] = fallback
			}
		}
	}

	var newestPending installedGroupRawEpoch
	defer func() {
		clear(newestPending.rawKey)
	}()
	hasNewestPending := false
	for transactionID, rawKey := range r.pendingEpochs {
		if transactionID > update.TransactionID {
			continue
		}
		prepared.consumedPendingTransactions = append(prepared.consumedPendingTransactions, transactionID)
		if !hasNewestPending || transactionID > newestPending.transactionID {
			clear(newestPending.rawKey)
			newestPending = installedGroupRawEpoch{
				transactionID: transactionID,
				rawKey:        bytes.Clone(rawKey),
			}
			hasNewestPending = true
		}
	}
	selectedEpoch := r.installedEpoch
	hasSelectedEpoch := r.hasEpoch
	if hasNewestPending {
		switch {
		case !hasSelectedEpoch || newestPending.transactionID > selectedEpoch.transactionID:
			selectedEpoch = newestPending
			hasSelectedEpoch = true
			prepared.replaceInstalledEpoch = true
		case newestPending.transactionID == selectedEpoch.transactionID &&
			!bytes.Equal(newestPending.rawKey, selectedEpoch.rawKey):
			prepared.clear(true)
			return nil, fmt.Errorf(
				"meowcaller: conflicting group raw epoch for transaction %d",
				newestPending.transactionID,
			)
		}
	}
	if hasSelectedEpoch {
		epoch, err := r.prepareGroupRawEpochLocked(selectedEpoch.rawKey, prepared.byDeviceID)
		if err != nil {
			prepared.clear(true)
			return nil, err
		}
		prepared.epoch = epoch
		prepared.epochTransactionID = selectedEpoch.transactionID
		prepared.epochRawKey = bytes.Clone(selectedEpoch.rawKey)
	}
	return prepared, nil
}

func (r *participantReceiveRegistry) commitGroupUpdateLocked(prepared *preparedParticipantReceiveUpdate) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L122-L137
	for participantID, receiver := range r.byDeviceID {
		if prepared.byDeviceID[participantID] != receiver {
			clearParticipantReceiverKeys(receiver)
		}
	}
	for _, next := range prepared.metadata {
		next.receiver.mu.Lock()
		if !next.receiver.hasPID || next.receiver.pid != next.pid {
			next.receiver.awaited.Store(true)
		}
		next.receiver.userJID = next.userJID
		next.receiver.deviceJID = next.deviceJID
		next.receiver.pid = next.pid
		next.receiver.hasPID = true
		next.receiver.mu.Unlock()
	}
	r.byDeviceID = prepared.byDeviceID
	r.byPID = prepared.byPID
	r.bySSRC = prepared.bySSRC
	r.byVideoSSRC = prepared.byVideoSSRC
	r.byAppDataSSRC = prepared.byAppDataSSRC
	r.bySRTCPSSRC = prepared.bySRTCPSSRC
	r.transactionID = prepared.transactionID
	r.rosterGeneration++
	r.hasGroupUpdate = true
	r.retainAdopted()
	if prepared.epoch != nil {
		r.installPreparedGroupRawEpochLocked(prepared.epoch)
		if prepared.replaceInstalledEpoch {
			clear(r.installedEpoch.rawKey)
			r.installedEpoch = installedGroupRawEpoch{
				transactionID: prepared.epochTransactionID,
				rawKey:        bytes.Clone(prepared.epochRawKey),
			}
			r.hasEpoch = true
		}
	}
	if len(prepared.newReceivers) > 0 || prepared.replaceInstalledEpoch {
		r.audienceChangedLocked()
	}
	for _, transactionID := range prepared.consumedPendingTransactions {
		clear(r.pendingEpochs[transactionID])
		delete(r.pendingEpochs, transactionID)
	}
	r.log.Info().
		Str("call_id", r.callID).
		Uint32("transaction_id", prepared.transactionID).
		Int("remote_participants", len(prepared.byPID)).
		Msg("applied group media receive roster")
}

func (p *preparedParticipantReceiveUpdate) clear(rollback bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L117-L128
	if p == nil {
		return
	}
	if p.epoch != nil {
		p.epoch.clear()
	}
	clear(p.epochRawKey)
	if rollback {
		for _, receiver := range p.newReceivers {
			clearParticipantReceiverKeys(receiver)
		}
	}
}

func clearParticipantReceiverKeys(receiver *participantAudioReceiver) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L117-L120
	if receiver == nil {
		return
	}
	receiver.pipe.installSendKeys(srtp.E2eSrtpKeys{})
	receiver.pipe.installRecvKeys(srtp.E2eSrtpKeys{})
	receiver.videoPipe.installSendKeys(srtp.E2eSrtpKeys{})
	receiver.videoPipe.installRecvKeys(srtp.E2eSrtpKeys{})
	receiver.appDataPipe.installSendKeys(srtp.E2eSrtpKeys{})
	receiver.appDataPipe.installRecvKeys(srtp.E2eSrtpKeys{})
	receiver.srtcp.installKeys(srtp.E2eSrtpKeys{})
}

func (r *participantReceiveRegistry) clear() {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L117-L128
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.callKey)
	clear(r.installedEpoch.rawKey)
	for transactionID, rawKey := range r.pendingEpochs {
		clear(rawKey)
		delete(r.pendingEpochs, transactionID)
	}
	for _, receiver := range r.byDeviceID {
		clearParticipantReceiverKeys(receiver)
	}
	for _, sendPipe := range r.sendPipes {
		sendPipe.installSendKeys(srtp.E2eSrtpKeys{})
		sendPipe.installRecvKeys(srtp.E2eSrtpKeys{})
	}
	for _, sender := range r.srtcpSenders {
		sender.installKeys(srtp.E2eSrtpKeys{})
	}
	r.callKey = nil
	r.installedEpoch = installedGroupRawEpoch{}
	r.hasEpoch = false
	r.byDeviceID = nil
	r.byPID = nil
	r.bySSRC = nil
	r.byVideoSSRC = nil
	r.byAppDataSSRC = nil
	r.bySRTCPSSRC = nil
	r.retainAdopted()
	r.sendPipes = nil
	r.srtcpSenders = nil
}

// HasCommittedGroupUpdate reports whether one authoritative group roster has
// crossed the media transaction commit boundary.
func (r *participantReceiveRegistry) HasCommittedGroupUpdate() bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L117-L140
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hasGroupUpdate
}

func (r *participantReceiveRegistry) attachSendPipeline(sendPipe *MediaPipeline) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L78-L86
	if sendPipe == nil {
		return fmt.Errorf("meowcaller: nil media send pipeline")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hasEpoch {
		keys, err := srtp.DeriveE2eKeysFromRaw(r.installedEpoch.rawKey, r.selfID, r.log)
		if err != nil {
			return fmt.Errorf("meowcaller: derive late group send epoch: %w", err)
		}
		sendPipe.installSendKeys(keys)
	}
	r.sendPipes = append(r.sendPipes, sendPipe)
	return nil
}

func (r *participantReceiveRegistry) attachSRTCPSender(sender *mediaSrtcpSender) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L78-L120
	if sender == nil {
		return fmt.Errorf("meowcaller: nil SRTCP sender")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hasEpoch {
		keys, err := srtp.DeriveE2eSRTCPKeysFromRaw(r.installedEpoch.rawKey, r.selfID, r.log)
		if err != nil {
			return fmt.Errorf("meowcaller: derive late group SRTCP send epoch: %w", err)
		}
		sender.installKeys(keys)
	}
	r.srtcpSenders = append(r.srtcpSenders, sender)
	return nil
}

// ApplyGroupRawEpoch installs or buffers one shared keygen-v2 media epoch
// according to the authoritative group roster transaction.
func (r *participantReceiveRegistry) ApplyGroupRawEpoch(transactionID uint32, rawKey []byte) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L88-L120
	if len(rawKey) != 32 {
		return fmt.Errorf("meowcaller: group raw epoch has %d bytes, want 32", len(rawKey))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.hasGroupUpdate || transactionID > r.transactionID {
		if existing, ok := r.pendingEpochs[transactionID]; ok {
			if bytes.Equal(existing, rawKey) {
				return nil
			}
			return fmt.Errorf("meowcaller: conflicting group raw epoch for transaction %d", transactionID)
		}
		r.pendingEpochs[transactionID] = bytes.Clone(rawKey)
		return nil
	}
	return r.applyGroupRawEpochLocked(transactionID, rawKey)
}

func (r *participantReceiveRegistry) applyGroupRawEpochLocked(transactionID uint32, rawKey []byte) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L101-L120
	if r.hasEpoch {
		if transactionID < r.installedEpoch.transactionID {
			return nil
		}
		if transactionID == r.installedEpoch.transactionID {
			if bytes.Equal(r.installedEpoch.rawKey, rawKey) {
				return nil
			}
			return fmt.Errorf("meowcaller: conflicting group raw epoch for transaction %d", transactionID)
		}
	}
	if err := r.installGroupRawEpochLocked(rawKey); err != nil {
		return err
	}
	clear(r.installedEpoch.rawKey)
	r.installedEpoch = installedGroupRawEpoch{
		transactionID: transactionID,
		rawKey:        bytes.Clone(rawKey),
	}
	r.hasEpoch = true
	r.audienceChangedLocked()
	return nil
}

// onAudience makes changed run whenever a participant joins or a new key is installed, nil:
// no more. It is called under the registry's lock.
func (r *participantReceiveRegistry) onAudience(changed func()) {
	r.mu.Lock()
	r.audience = changed
	r.mu.Unlock()
}

func (r *participantReceiveRegistry) audienceChangedLocked() {
	now := time.Now()
	for _, receiver := range r.byDeviceID {
		receiver.camera.restart(now)
	}
	if r.audience != nil {
		r.audience()
	}
}

// onArrival makes arrived run at the first authenticated packet, of any stream, under each PID
// a roster brings, nil: no more. It is called under the registry's lock.
func (r *participantReceiveRegistry) onArrival(arrived func(pid uint32)) {
	r.mu.Lock()
	r.arrival = arrived
	r.mu.Unlock()
}

// onPacket makes packet run at each authenticated packet of a member with a PID, nil: no more. It
// is called under the registry's lock.
func (r *participantReceiveRegistry) onPacket(packet func(pid uint32)) {
	r.mu.Lock()
	r.packet = packet
	r.mu.Unlock()
}

// awaitAll has onArrival's function run again at the next packet of everybody.
func (r *participantReceiveRegistry) awaitAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, receiver := range r.byDeviceID {
		receiver.awaited.Store(receiver.hasPID)
	}
}

// packetCounts are the authenticated packets of each member so far, by PID.
func (r *participantReceiveRegistry) packetCounts() map[uint32]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := make(map[uint32]uint64, len(r.byDeviceID))
	for _, receiver := range r.byDeviceID {
		if receiver.hasPID {
			counts[receiver.pid] = receiver.packets.Load()
		}
	}
	return counts
}

// heardLocked is told of each authenticated packet of receiver.
func (r *participantReceiveRegistry) heardLocked(receiver *participantAudioReceiver) {
	receiver.packets.Add(1)
	if r.packet != nil && receiver.hasPID {
		r.packet(receiver.pid)
	}
	if receiver.awaited.CompareAndSwap(true, false) && r.arrival != nil {
		r.arrival(receiver.pid)
	}
}

func (r *participantReceiveRegistry) installGroupRawEpochLocked(rawKey []byte) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L104-L136
	prepared, err := r.prepareGroupRawEpochLocked(rawKey, r.byDeviceID)
	if err != nil {
		return err
	}
	defer prepared.clear()
	r.installPreparedGroupRawEpochLocked(prepared)
	return nil
}

func (r *participantReceiveRegistry) prepareGroupRawEpochLocked(
	rawKey []byte,
	receivers map[string]*participantAudioReceiver,
) (*preparedGroupRawEpoch, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L110-L126
	sendKeys, err := srtp.DeriveE2eKeysFromRaw(rawKey, r.selfID)
	if err != nil {
		return nil, fmt.Errorf("meowcaller: derive group send epoch: %w", err)
	}
	sendRTCPKeys, err := srtp.DeriveE2eSRTCPKeysFromRaw(rawKey, r.selfID, r.log)
	if err != nil {
		return nil, fmt.Errorf("meowcaller: derive group SRTCP send epoch: %w", err)
	}
	prepared := &preparedGroupRawEpoch{
		sendKeys:        sendKeys,
		sendRTCPKeys:    sendRTCPKeys,
		receiveKeys:     make(map[*participantAudioReceiver]srtp.E2eSrtpKeys, len(receivers)),
		receiveRTCPKeys: make(map[*participantAudioReceiver]srtp.E2eSrtpKeys, len(receivers)),
	}
	for _, receiver := range receivers {
		keys, deriveErr := srtp.DeriveE2eKeysFromRaw(rawKey, receiver.participantID)
		if deriveErr != nil {
			prepared.clear()
			return nil, fmt.Errorf("meowcaller: derive group receive epoch: %w", deriveErr)
		}
		prepared.receiveKeys[receiver] = keys
		srtcpKeys, deriveErr := srtp.DeriveE2eSRTCPKeysFromRaw(rawKey, receiver.participantID, r.peerLog())
		if deriveErr != nil {
			prepared.clear()
			return nil, fmt.Errorf("meowcaller: derive group SRTCP receive epoch: %w", deriveErr)
		}
		prepared.receiveRTCPKeys[receiver] = srtcpKeys
	}
	return prepared, nil
}

func (r *participantReceiveRegistry) installPreparedGroupRawEpochLocked(prepared *preparedGroupRawEpoch) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L122-L137
	for _, sendPipe := range r.sendPipes {
		sendPipe.installSendKeys(prepared.sendKeys)
	}
	for _, sender := range r.srtcpSenders {
		sender.installKeys(prepared.sendRTCPKeys)
	}
	for receiver, keys := range prepared.receiveKeys {
		receiver.pipe.installRecvKeysPreservingROC(keys)
		receiver.videoPipe.installRecvKeysPreservingROC(keys)
		receiver.appDataPipe.installRecvKeysPreservingROC(keys)
		receiver.srtcp.installKeys(prepared.receiveRTCPKeys[receiver])
	}
	r.adoptMu.Lock()
	clear(r.strangers) // the new key may open them
	r.adoptMu.Unlock()
	r.log.Info().
		Str("call_id", r.callID).
		Int("remote_participants", len(prepared.receiveKeys)).
		Msg("installed shared group media key epoch")
}

func (p *preparedGroupRawEpoch) clear() {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/65b1dbf33f365db7392e438c3e3bf3651decb6cf/datasheets/group-media-receive.md#L117-L128
	if p == nil {
		return
	}
	p.sendKeys = srtp.E2eSrtpKeys{}
	p.sendRTCPKeys = srtp.E2eSrtpKeys{}
	for receiver := range p.receiveKeys {
		p.receiveKeys[receiver] = srtp.E2eSrtpKeys{}
	}
	for receiver := range p.receiveRTCPKeys {
		p.receiveRTCPKeys[receiver] = srtp.E2eSrtpKeys{}
	}
}

func (r *participantReceiveRegistry) RekeyFallback(peerLID string) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L89-L100
	peerJID, err := types.ParseJID(peerLID)
	if err != nil {
		return fmt.Errorf("meowcaller: parse answering media peer: %w", err)
	}
	participantID := rtp.FormatE2ESrtpParticipantID(peerJID.String())
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hasGroupUpdate {
		if _, ok := r.byDeviceID[participantID]; ok {
			r.fallbackID = participantID
			return nil
		}
		return fmt.Errorf("meowcaller: answering media peer is not active in group roster")
	}
	receiver, err := r.newReceiver(peerJID.ToNonAD(), peerJID, 0, false)
	if err != nil {
		return err
	}
	r.byDeviceID = map[string]*participantAudioReceiver{participantID: receiver}
	r.bySSRC = map[uint32]*participantAudioReceiver{receiver.ssrc: receiver}
	r.byVideoSSRC = map[uint32]*participantAudioReceiver{receiver.videoSSRC: receiver}
	r.byAppDataSSRC = map[uint32]*participantAudioReceiver{receiver.appDataSSRC: receiver}
	r.bySRTCPSSRC = make(map[uint32]*participantAudioReceiver, len(receiver.streamSSRCs))
	for _, streamSSRC := range receiver.streamSSRCs {
		r.bySRTCPSSRC[streamSSRC] = receiver
	}
	r.byPID = make(map[uint32]*participantAudioReceiver)
	r.fallbackID = participantID
	r.retainAdopted()
	r.rosterGeneration++
	return nil
}

// UnprotectVideo decrypts a packet of a participant's camera, in a call of several on whatever
// stream it comes. Audio it carries is split off
// and decoded only if multiParty (engineCall.multiParty): a 1:1 call's payload stays as it
// always was, whatever its rosters name, and the first such packet is logged.
func (r *participantReceiveRegistry) UnprotectVideo(packet []byte, multiParty bool) (unprotectedParticipantMedia, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L104-L136
	header, ok := rtp.ParseRtpHeader(packet)
	if !ok {
		return unprotectedParticipantMedia{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	receiver := r.byVideoSSRC[header.Ssrc]
	first := receiver != nil // the camera's first stream has a pipeline of its own
	if !first && multiParty {
		receiver = r.streamReceiver(header.Ssrc, packet)
	}
	if receiver == nil {
		return unprotectedParticipantMedia{}, false
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	var authenticatedHeader rtp.RtpHeader
	var payload []byte
	if first {
		authenticatedHeader, payload, ok = receiver.videoPipe.UnprotectAudio(packet)
	} else {
		authenticatedHeader, payload, ok = receiver.unprotectAuxiliary(header.Ssrc, packet)
	}
	if !ok {
		return unprotectedParticipantMedia{}, false
	}
	r.heardLocked(receiver)
	received := rtp.ReceivedPayloadLen(packet, payload)
	var audio *decodedParticipantAudio
	if rest, carried := rtp.SplitCarriedAudio(packet, payload); carried != nil && !multiParty {
		r.carriedUnread.Do(func() {
			r.log.Warn().Msg("a video packet of a 1:1 call carries audio, which is not read there")
		})
	} else if carried != nil {
		payload, audio = rest, receiver.decodeCarried(carried)
	}
	media := receiver.unprotectedMedia(authenticatedHeader, payload)
	media.Audio, media.Received = audio, received
	return media, true
}

const (
	strangerTries = 5  // packets of an unknown stream that are tried with everybody's key
	strangersMax  = 64 // unknown streams counted at a time
	adoptedMax    = 8  // streams adopted per member
)

// streamReceiver is whose stream ssrc is, nil if nobody's. It may take packet to find out.
func (r *participantReceiveRegistry) streamReceiver(ssrc uint32, packet []byte) *participantAudioReceiver {
	if receiver := r.bySRTCPSSRC[ssrc]; receiver != nil {
		return receiver
	}
	r.adoptMu.Lock()
	defer r.adoptMu.Unlock()
	if receiver := r.adopted[ssrc]; receiver != nil {
		return receiver
	}
	return r.adopt(ssrc, packet)
}

// adopt finds the owner of a stream whose SSRC is not derived from anybody's ID, as those of a
// second camera stream are not (datasheets/group-video-reactions.md): whose key authenticates
// packet. The stream stays theirs while they are in the call, also under a later key. After
// strangerTries packets it is left alone until the roster or the key changes. r.mu and
// r.adoptMu are held.
func (r *participantReceiveRegistry) adopt(ssrc uint32, packet []byte) *participantAudioReceiver {
	tries, known := r.strangers[ssrc]
	if tries >= strangerTries || !known && len(r.strangers) >= strangersMax {
		return nil
	}
	for _, receiver := range r.byPID {
		receiver.mu.Lock()
		_, _, ok := receiver.pipe.unprotect(packet, &srtp.RecvRocTracker{})
		receiver.mu.Unlock()
		if !ok {
			continue
		}
		delete(r.strangers, ssrc)
		if len(receiver.adopted) == adoptedMax {
			delete(r.adopted, receiver.adopted[0])
			receiver.adopted = receiver.adopted[1:]
		}
		receiver.adopted = append(receiver.adopted, ssrc)
		r.adopted[ssrc] = receiver
		r.log.Info().Uint32("ssrc", ssrc).Uint32("pid", receiver.pid).Msg("a member sends on another stream")
		return receiver
	}
	r.strangers[ssrc] = tries + 1
	return nil
}

// retainAdopted forgets the streams of whoever is gone, and that others were nobody's. r.mu is
// held for writing.
func (r *participantReceiveRegistry) retainAdopted() {
	r.adoptMu.Lock()
	defer r.adoptMu.Unlock()
	maps.DeleteFunc(r.adopted, func(_ uint32, receiver *participantAudioReceiver) bool {
		return r.byDeviceID[receiver.participantID] != receiver
	})
	clear(r.strangers)
}

// adoptedReceiver is the member who sends on ssrc, nil if it is not adopted.
func (r *participantReceiveRegistry) adoptedReceiver(ssrc uint32) *participantAudioReceiver {
	r.adoptMu.Lock()
	defer r.adoptMu.Unlock()
	return r.adopted[ssrc]
}

// streamOwner is whose stream ssrc is: pid is their number in the relay, 0 if it is nobody's
// we know, and stream its index in rtp.WasmRelayStreamSlotWords, -1 if it is none of those.
func (r *participantReceiveRegistry) streamOwner(ssrc uint32) (pid uint32, stream int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.streamOwnerLocked(ssrc)
}

func (r *participantReceiveRegistry) streamOwnerLocked(ssrc uint32) (pid uint32, stream int) {
	receiver := r.bySRTCPSSRC[ssrc]
	if receiver == nil {
		receiver = r.adoptedReceiver(ssrc)
	}
	if receiver == nil {
		return 0, -1
	}
	return receiver.pid, slices.Index(receiver.streamSSRCs[:], ssrc)
}

// noteVideoStanza takes the state in a <video> stanza of device.
func (r *participantReceiveRegistry) noteVideoStanza(device types.JID, state int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if receiver := r.byDeviceID[rtp.FormatE2ESrtpParticipantID(device.String())]; receiver != nil {
		receiver.videoStanzas.Add(1)
		receiver.camera.stanza(time.Now(), state)
	}
}

// unreadable says why nothing can be read from the packets of header's stream, and whose it
// is (streamOwner). multiParty is UnprotectVideo's.
func (r *participantReceiveRegistry) unreadable(header rtp.RtpHeader, multiParty bool) (pid uint32, stream int, why string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	pid, stream = r.streamOwnerLocked(header.Ssrc)
	switch {
	case classifyMediaPayload(header) != mediaPayloadVideo:
		why = "unknown payload type"
	case stream < 0 && pid == 0:
		why = "unknown stream"
	case !multiParty && r.byVideoSSRC[header.Ssrc] == nil:
		why = "not the camera's first stream"
	default:
		why = "authentication failed"
	}
	return pid, stream, why
}

// UnprotectAuxiliary returns the audio carried by a packet of a participant's stream that
// is read for nothing else, such as video FEC. Not for a 1:1 call, as UnprotectVideo.
func (r *participantReceiveRegistry) UnprotectAuxiliary(packet []byte) (audio *decodedParticipantAudio) {
	r.auxiliary(packet, true, func(receiver *participantAudioReceiver, payload []byte) {
		if _, carried := rtp.SplitCarriedAudio(packet, payload); carried != nil {
			audio = receiver.decodeCarried(carried)
		}
	})
	return audio
}

// VideoRepair returns what a video FEC packet adds to the received bytes of the stream it
// protects, ssrc; ok is false if it is none we can authenticate. Nothing is repaired.
func (r *participantReceiveRegistry) VideoRepair(packet []byte) (ssrc uint32, received int, ok bool) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/5c6f40166eec139569708e9583bccb90d82011a4/wacore/src/voip/engine.rs#L3838-L3916
	r.auxiliary(packet, false, func(_ *participantAudioReceiver, payload []byte) {
		ssrc, ok = rtp.VideoFECStream(payload)
		received = rtp.ReceivedPayloadLen(packet, payload)
	})
	return ssrc, received, ok
}

// auxiliary calls read, under the locks, with the decrypted payload of an authenticated packet
// of a participant's stream other than those with a pipeline of their own. adopt: also of one
// whose SSRC says nothing (streamReceiver).
func (r *participantReceiveRegistry) auxiliary(packet []byte, adopt bool, read func(receiver *participantAudioReceiver, payload []byte)) {
	header, ok := rtp.ParseRtpHeader(packet)
	if !ok {
		return
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	receiver := r.bySRTCPSSRC[header.Ssrc]
	if receiver == nil && adopt {
		receiver = r.streamReceiver(header.Ssrc, packet)
	}
	if receiver == nil {
		return
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	_, payload, ok := receiver.unprotectAuxiliary(header.Ssrc, packet)
	if !ok {
		return
	}
	r.heardLocked(receiver)
	read(receiver, payload)
}

// unprotectAuxiliary decrypts a packet of r's stream ssrc, one without a pipeline of its own.
// r.mu must be held.
func (r *participantAudioReceiver) unprotectAuxiliary(ssrc uint32, packet []byte) (rtp.RtpHeader, []byte, bool) {
	roc := r.auxiliaryROC[ssrc]
	if roc == nil {
		roc = &srtp.RecvRocTracker{}
	}
	header, payload, ok := r.pipe.unprotect(packet, roc)
	if ok {
		if r.auxiliaryROC == nil {
			r.auxiliaryROC = make(map[uint32]*srtp.RecvRocTracker)
		}
		r.auxiliaryROC[ssrc] = roc
	}
	return header, payload, ok
}

// decodeCarried decodes the audio packet carried by an authenticated packet of r's other
// streams, nil if it is refused: another participant's, or a late or repeated one. r.mu must be
// held.
func (r *participantAudioReceiver) decodeCarried(carried []byte) *decodedParticipantAudio {
	header, ok := rtp.ParseRtpHeader(carried)
	size, sized := rtp.RtpHeaderByteLength(carried)
	if !ok || !sized || size >= len(carried) || header.Ssrc != r.ssrc ||
		!rtp.IsWhatsappOpusRtpPayload(header.PayloadType) || r.arrived.late(r.ssrc, header.SequenceNumber) ||
		!r.pipe.acceptCarried(header.SequenceNumber) {
		return nil
	}
	r.arrived.accept(r.ssrc, header.SequenceNumber)
	audio := r.decodeAudio(header, carried[size:])
	return &audio
}

func (r *participantReceiveRegistry) UnprotectAppData(packet []byte) (unprotectedParticipantMedia, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L104-L136
	header, ok := rtp.ParseRtpHeader(packet)
	if !ok {
		return unprotectedParticipantMedia{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	receiver := r.byAppDataSSRC[header.Ssrc]
	if receiver == nil {
		r.log.Debug().Uint32("ssrc", header.Ssrc).Msg("dropping app-data from inactive participant SSRC")
		return unprotectedParticipantMedia{}, false
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	authenticatedHeader, payload, ok := receiver.appDataPipe.UnprotectAudio(packet)
	if !ok {
		return unprotectedParticipantMedia{}, false
	}
	r.heardLocked(receiver)
	return receiver.unprotectedMedia(authenticatedHeader, payload), true
}

func (r *participantAudioReceiver) unprotectedMedia(header rtp.RtpHeader, payload []byte) unprotectedParticipantMedia {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L104-L136
	return unprotectedParticipantMedia{
		ParticipantID: r.participantID,
		UserJID:       r.userJID,
		DeviceJID:     r.deviceJID,
		PID:           r.pid,
		HasPID:        r.hasPID,
		Header:        header,
		Payload:       payload,
		receiver:      r,
	}
}

func (r *participantReceiveRegistry) UnprotectSRTCP(senderSSRC uint32, packet []byte) ([]byte, uint32, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/cbe1446dabb5842362b1a4362d4100ec15d8254f/datasheets/group-media-key-epoch.md#L104-L136
	r.mu.RLock()
	defer r.mu.RUnlock()
	receiver := r.bySRTCPSSRC[senderSSRC]
	if receiver == nil {
		receiver = r.adoptedReceiver(senderSSRC)
	}
	if receiver == nil {
		r.log.Debug().Uint32("ssrc", senderSSRC).Msg("dropping SRTCP from inactive participant SSRC")
		return nil, 0, false
	}
	plain, index, ok := receiver.srtcp.unprotect(senderSSRC, packet)
	if ok {
		r.heardLocked(receiver)
	}
	return plain, index, ok
}

func (r *participantReceiveRegistry) ActiveParticipantIDs() []string {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L89-L100
	r.mu.RLock()
	defer r.mu.RUnlock()
	participantIDs := make([]string, 0, len(r.byDeviceID))
	for participantID := range r.byDeviceID {
		participantIDs = append(participantIDs, participantID)
	}
	slices.Sort(participantIDs)
	return participantIDs
}

func (r *participantReceiveRegistry) ActiveReceiverSnapshot() (uint64, map[*participantAudioReceiver]struct{}) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L89-L100
	r.mu.RLock()
	defer r.mu.RUnlock()
	active := make(map[*participantAudioReceiver]struct{}, len(r.byDeviceID))
	for _, receiver := range r.byDeviceID {
		active[receiver] = struct{}{}
	}
	return r.rosterGeneration, active
}

// ActivePIDs are the PIDs of the connected members' devices.
func (r *participantReceiveRegistry) ActivePIDs() []uint32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Collect(maps.Keys(r.byPID))
}

func (r *participantReceiveRegistry) ActiveAudioSSRCs() []uint32 {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/6e202a6d6ec5a9384bae6ccbe621966edeee6592/datasheets/group-media-rtcp-feedback.md#L133-L135
	r.mu.RLock()
	defer r.mu.RUnlock()
	ssrcs := make([]uint32, 0, len(r.bySSRC))
	for ssrc := range r.bySSRC {
		ssrcs = append(ssrcs, ssrc)
	}
	slices.Sort(ssrcs)
	return ssrcs
}

func (r *participantReceiveRegistry) ActiveVideoSSRCs() []uint32 {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/6e202a6d6ec5a9384bae6ccbe621966edeee6592/datasheets/group-media-rtcp-feedback.md#L133-L135
	r.mu.RLock()
	defer r.mu.RUnlock()
	ssrcs := make([]uint32, 0, len(r.byVideoSSRC))
	for ssrc := range r.byVideoSSRC {
		ssrcs = append(ssrcs, ssrc)
	}
	r.adoptMu.Lock()
	for ssrc := range r.adopted {
		ssrcs = append(ssrcs, ssrc)
	}
	r.adoptMu.Unlock()
	slices.Sort(ssrcs)
	return ssrcs
}

// lateAudio reports whether the audio packet with this header comes after a newer one of its
// stream, or repeats one; such a packet must not reach DecodeAudio.
func (r *participantReceiveRegistry) lateAudio(header rtp.RtpHeader) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	receiver := r.bySSRC[header.Ssrc]
	if receiver == nil {
		return false
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	return receiver.arrived.late(header.Ssrc, header.SequenceNumber)
}

func (r *participantReceiveRegistry) DecodeAudio(packet []byte) (decodedParticipantAudio, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L37-L44
	header, ok := rtp.ParseRtpHeader(packet)
	if !ok {
		return decodedParticipantAudio{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	receiver := r.bySSRC[header.Ssrc]
	if receiver == nil {
		r.log.Debug().Uint32("ssrc", header.Ssrc).Msg("dropping audio from inactive participant SSRC")
		return decodedParticipantAudio{}, false
	}

	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	authenticatedHeader, payload, ok := receiver.pipe.UnprotectAudio(packet)
	if !ok {
		r.log.Debug().
			Uint32("ssrc", header.Ssrc).
			Str("participant_id", r.names.text(receiver.participantID)).
			Msg("participant audio failed authentication")
		return decodedParticipantAudio{}, false
	}
	r.heardLocked(receiver)
	receiver.arrived.accept(receiver.ssrc, authenticatedHeader.SequenceNumber)
	return receiver.decodeAudio(authenticatedHeader, payload), true
}

// decodeAudio decodes one authenticated audio packet, sent alone or carried by another.
func (r *participantAudioReceiver) decodeAudio(header rtp.RtpHeader, payload []byte) decodedParticipantAudio {
	return decodedParticipantAudio{
		ParticipantID: r.participantID,
		UserJID:       r.userJID, DeviceJID: r.deviceJID,
		PID: r.pid, HasPID: r.hasPID, SSRC: header.Ssrc, PayloadType: header.PayloadType,
		Sequence: header.SequenceNumber, Timestamp: header.Timestamp, Marker: header.Marker,
		PCM: r.decoder.Decode(r.mlowPayload(header.PayloadType, payload)),
	}
}

// mlowPayload is payload without the RED layer, which its payload type alone announces: a
// phone may switch the type within a call, on one continuous stream. A malformed RED
// payload is nil, a lost frame to the decoder. The first changes of the type are logged, and
// the first and every hundredth malformed payload.
func (r *participantAudioReceiver) mlowPayload(payloadType uint8, payload []byte) []byte {
	if payloadType != r.audioType {
		if r.typeChanges++; r.typeChanges <= 20 {
			r.log.Debug().Uint8("from", r.audioType).Uint8("to", payloadType).
				Hex("first_byte", payload[:min(1, len(payload))]).Int("payload_bytes", len(payload)).
				Msg("participant audio payload type changed")
		}
		r.audioType = payloadType
	}
	if payloadType != rtp.RtpPayloadTypeMlowRed {
		return payload
	}
	main, err := mlow.SplitRedMain(payload)
	if err != nil {
		if r.malformedRED++; r.malformedRED%100 == 1 {
			r.log.Warn().Err(err).Uint32("malformed", r.malformedRED).
				Hex("first_byte", payload[:min(1, len(payload))]).Int("payload_bytes", len(payload)).
				Msg("malformed RED audio payload, emitting silence")
		}
	}
	return main
}
