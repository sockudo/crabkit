package e2e

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"
)

// Opus frames for the RED publisher: distinct per packet, so a subscriber can
// tell which frame (and which encapsulation) reached it.
func redTestFrame(n uint16) []byte {
	return []byte{0xf8, 0xff, 0xfe, byte(n >> 8), byte(n)}
}

// RFC 2198 payload as libwebrtc sends it: the previous frame as one redundant
// block, then the primary (block PT = the publisher's Opus PT).
func redTestPayload(opusPT uint8, n uint16) []byte {
	prev, cur := redTestFrame(n-1), redTestFrame(n)
	b := []byte{0x80 | opusPT, 0x03, 0xc0 /* ts offset 960 */, byte(len(prev))}
	b = append(b, opusPT)
	b = append(b, prev...)
	return append(b, cur...)
}

type redSink struct {
	mu       sync.Mutex
	mime     string
	payloads [][]byte
}

func (s *redSink) onTrack(tr *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
	go func() {
		for {
			pkt, _, err := tr.ReadRTP()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.mime = tr.Codec().MimeType
			s.payloads = append(s.payloads, append([]byte(nil), pkt.Payload...))
			s.mu.Unlock()
		}
	}()
}

func (s *redSink) snapshot() (string, [][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mime, append([][]byte(nil), s.payloads...)
}

// A publisher that sends Opus in RED (as libwebrtc does with RED enabled):
// every subscriber must get audio it can decode. One that negotiated RED gets
// the RED packets under its RED payload type; one that did not gets the
// primary Opus frame under its Opus payload type (LiveKit's
// RedPrimaryReceiver), never the RED payload labelled as Opus.
func TestRedAudioReachesOpusAndRedSubscribers(t *testing.T) {
	room := "red-" + time.Now().Format("150405.000")
	withRed := lksdk.WithCodecs([]livekit.Codec{{Mime: webrtc.MimeTypeOpus}, {Mime: "audio/red"}})

	plain, red := &redSink{}, &redSink{}
	joinRoom(t, room, "plain", &lksdk.RoomCallback{ParticipantCallback: lksdk.ParticipantCallback{OnTrackSubscribed: plain.onTrack}})
	rr, err := lksdk.ConnectToRoom(wsHost, lksdk.ConnectInfo{
		APIKey: apiKey, APISecret: apiSecret, RoomName: room, ParticipantIdentity: "red",
	}, &lksdk.RoomCallback{ParticipantCallback: lksdk.ParticipantCallback{OnTrackSubscribed: red.onTrack}}, withRed)
	require.NoError(t, err)
	t.Cleanup(rr.Disconnect)

	pub, err := lksdk.ConnectToRoom(wsHost, lksdk.ConnectInfo{
		APIKey: apiKey, APISecret: apiSecret, RoomName: room, ParticipantIdentity: "pub",
	}, &lksdk.RoomCallback{}, withRed)
	require.NoError(t, err)
	t.Cleanup(pub.Disconnect)
	track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{
		MimeType: "audio/red", ClockRate: 48000, Channels: 2, SDPFmtpLine: "111/111",
	}, "mic", "pub-mic")
	require.NoError(t, err)
	_, err = pub.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{Name: "mic", Source: livekit.TrackSource_MICROPHONE})
	require.NoError(t, err)

	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		seq, ts := uint16(1000), uint32(48000)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			seq++
			ts += 960
			_ = track.WriteRTP(&rtp.Packet{
				Header:  rtp.Header{Version: 2, SequenceNumber: seq, Timestamp: ts},
				Payload: redTestPayload(111, seq),
			})
		}
	}()

	// a payload the publisher could have sent: its primary frame (Opus) or the
	// whole RED payload (RED)
	isFrame := func(p []byte) bool {
		return len(p) == 5 && bytes.Equal(p[:3], []byte{0xf8, 0xff, 0xfe})
	}
	isRed := func(p []byte) bool {
		return len(p) == 5+5+5 && p[0] == 0x80|111 && p[4] == 111 && isFrame(p[5:10]) && isFrame(p[10:])
	}
	check := func(name string, s *redSink, wantRed bool) {
		waitUntil(t, 10*time.Second, name+" receives audio", func() bool {
			_, ps := s.snapshot()
			return len(ps) >= 25
		})
		mime, ps := s.snapshot()
		if wantRed {
			require.True(t, strings.EqualFold(mime, "audio/red"), "%s negotiated RED but got %s", name, mime)
		} else {
			require.True(t, strings.EqualFold(mime, webrtc.MimeTypeOpus), "%s has no RED but got %s", name, mime)
		}
		for i, p := range ps {
			if wantRed {
				require.True(t, isRed(p), "%s packet %d: not the publisher's RED payload: %x", name, i, p)
			} else {
				require.True(t, isFrame(p), "%s packet %d: not a primary Opus frame: %x", name, i, p)
			}
		}
	}
	check("plain", plain, false)
	check("red", red, true)
}
