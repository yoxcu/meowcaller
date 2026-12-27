package meowcaller

import (
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
	waBinary "go.mau.fi/whatsmeow/binary"
)

// A camera's header extension is logged once per layout, and once more at the next key frame
// after a <video> stanza of its device.
func TestVideoExtensionIsLogged(t *testing.T) {
	gt := newGroupVideoTest(t)
	lines := func(what string, want int, parts ...string) {
		t.Helper()
		var n int
		for range 200 {
			if n = gt.log.count(append(parts, "video RTP extension", `"pid":2,`)...); n >= want {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if n != want {
			t.Errorf("%s: %d lines, want %d", what, n, want)
		}
	}
	gt.receive(gt.a.picture(97, true)...)
	lines("an empty extension", 1, `"why":"layout"`, `"profile":"debe","data":""`, `"key":true`, `"remotes":2`)
	gt.a.extension = &rtp.VideoRtpExtension{MediaFrameInfo: 0x23}
	gt.receive(gt.a.picture(97, false)...)
	lines("a layout", 1, `"why":"layout"`, `"data":"302351000061000091000000"`, `"key":false`)
	gt.eng.onVideoStanza(&waBinary.Node{Tag: "video", Attrs: waBinary.Attrs{
		"call-id": "CID", "state": "1", "device_orientation": "1"}}, gt.a.device)
	gt.receive(gt.a.picture(97, false)...)
	gt.receive(gt.a.picture(97, true)...)
	lines("after a stanza", 1, `"why":"stanza"`, `"key":true`)
	gt.receive(gt.b.picture(97, true)...)
	for range 2 {
		gt.receive(gt.a.picture(97, true)...)
	}
	gt.sent(50 * time.Millisecond)
	lines("in all", 3)
}

func TestStartsKeyFrame(t *testing.T) {
	for _, test := range []struct {
		payload []byte
		want    bool
	}{
		{nil, false}, {[]byte{0x65}, true}, {[]byte{0x67, 1}, true}, {[]byte{0x41, 1}, false},
		{[]byte{0x7c}, false}, {[]byte{0x7c, 0x85}, true}, {[]byte{0x7c, 0x87}, true},
		{[]byte{0x7c, 0x05}, false}, {[]byte{0x7c, 0x45}, false}, {[]byte{0x7c, 0x81}, false},
		{[]byte{0x78, 0, 9, 0x67}, true}, {[]byte{0x78, 0, 9}, false},
	} {
		if got := startsKeyFrame(test.payload); got != test.want {
			t.Errorf("payload %x: %t, want %t", test.payload, got, test.want)
		}
	}
}
