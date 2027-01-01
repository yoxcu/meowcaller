// SPDX-License-Identifier: MIT

package sctp

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/transport/v4/test"
	"github.com/stretchr/testify/assert"
)

// Without retransmissions a FORWARD TSN for every SACK, which the peer answers with a SACK, never
// ends (pion/sctp#505). The setup is the one of the test in pion/sctp#524.
func TestForwardTSNIsPaced(t *testing.T) {
	lim := test.TimeOut(10 * time.Second)
	defer lim.Stop()
	br := test.NewBridge()
	a0, a1, err := createNewAssociationPair(br, ackModeNoDelay, 0)
	assert.NoError(t, err)
	s0, s1, err := establishSessionPair(br, a0, a1, 1)
	assert.NoError(t, err)
	defer closeAssociationPair(br, a0, a1)
	s0.SetReliabilityParams(true, ReliabilityTypeRexmit, 0)

	var forwards, got atomic.Int32
	br.Filter(0, func(raw []byte) bool {
		p := &packet{}
		if p.unmarshal(true, raw) == nil {
			for _, c := range p.chunks {
				switch c.(type) {
				case *chunkForwardTSN, *chunkIForwardTSN:
					forwards.Add(1)
				}
			}
		}
		return true
	})
	go func() {
		buf := make([]byte, 2000)
		for {
			if _, _, err := s1.ReadSCTP(buf); err != nil {
				return
			}
			got.Add(1)
		}
	}()
	start := time.Now()
	for range 50 {
		_, err = s0.WriteSCTP(make([]byte, 1000), PayloadTypeWebRTCBinary)
		assert.NoError(t, err)
		br.Process()
	}
	for got.Load() < 50 && time.Since(start) < 5*time.Second {
		br.Process()
		time.Sleep(time.Millisecond)
	}
	assert.Equal(t, int32(50), got.Load())
	assert.LessOrEqual(t, int(forwards.Load()), int(time.Since(start)/forwardTSNInterval)+1)
}
