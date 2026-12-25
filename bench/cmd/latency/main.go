// Forwarding-latency probe.
//
// One publisher sends VP8-framed RTP whose payload carries the send time; N
// subscribers in the same room read it and record one-way latency through
// the SFU (same host clock, so no skew). Reports p50/p90/p99/max, received
// packet counts, and loss.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

func main() {
	url := flag.String("url", "ws://localhost:7880", "server url")
	subs := flag.Int("subscribers", 50, "subscribers")
	fps := flag.Int("fps", 30, "frames per second")
	pktsPerFrame := flag.Int("packets-per-frame", 8, "RTP packets per frame (1200 B each)")
	dur := flag.Duration("duration", 20*time.Second, "measurement duration")
	warmup := flag.Duration("warmup", 3*time.Second, "warmup before measuring")
	room := flag.String("room", fmt.Sprintf("lat-%d", rand.Intn(1e6)), "room")
	flag.Parse()

	info := func(id string) lksdk.ConnectInfo {
		return lksdk.ConnectInfo{APIKey: "devkey", APISecret: "secret", RoomName: *room, ParticipantIdentity: id}
	}

	var (
		mu        sync.Mutex
		samples   []time.Duration
		measuring atomic.Bool
		readers   sync.WaitGroup
		ready     sync.WaitGroup
	)
	ready.Add(*subs)
	readers.Add(*subs)
	subRooms := make([]*lksdk.Room, 0, *subs)
	for i := 0; i < *subs; i++ {
		var once sync.Once
		cb := &lksdk.RoomCallback{ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
				once.Do(func() {
					ready.Done()
					go func() {
						defer readers.Done()
						seen := make(map[uint64]bool)
						local := make([]time.Duration, 0, 1<<16)
						defer func() { mu.Lock(); samples = append(samples, local...); mu.Unlock() }()
						for {
							pkt, _, err := track.ReadRTP()
							if err != nil {
								return
							}
							if len(pkt.Payload) < 18 {
								continue
							}
							sent := int64(binary.BigEndian.Uint64(pkt.Payload[2:10]))
							// Count only marked packets, including those still in flight at stop.
							id := binary.BigEndian.Uint64(pkt.Payload[10:18])
							if id != 0 && !seen[id] {
								seen[id] = true
								local = append(local, time.Duration(time.Now().UnixNano()-sent))
							}
						}
					}()
				})
			},
		}}
		r, err := lksdk.ConnectToRoom(*url, info(fmt.Sprintf("sub-%d", i)), cb, lksdk.WithAutoSubscribe(true))
		if err != nil {
			log.Fatalf("subscriber %d: %v", i, err)
		}
		subRooms = append(subRooms, r)
	}

	pub, err := lksdk.ConnectToRoom(*url, info("publisher"), &lksdk.RoomCallback{})
	if err != nil {
		log.Fatal(err)
	}
	track, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := pub.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{Name: "lat"}); err != nil {
		log.Fatal(err)
	}

	var sent int64
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		payload := make([]byte, 1200)
		payload[0] = 0x10 // VP8: S=1, PID=0
		payload[1] = 0x00 // P=0 → keyframe (every packet decodes as a frame start)
		tick := time.NewTicker(time.Second / time.Duration(*fps))
		defer tick.Stop()
		var seq uint16
		var ts uint32
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			ts += 90000 / uint32(*fps)
			for i := 0; i < *pktsPerFrame; i++ {
				count := measuring.Load()
				if count {
					binary.BigEndian.PutUint64(payload[10:18], uint64(sent+1))
				} else {
					binary.BigEndian.PutUint64(payload[10:18], 0)
				}
				binary.BigEndian.PutUint64(payload[2:10], uint64(time.Now().UnixNano()))
				seq++
				p := &rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: seq, Timestamp: ts, Marker: i == *pktsPerFrame-1}, Payload: payload}
				if err := track.WriteRTP(p, nil); err == nil && count {
					sent++
				}
			}
		}
	}()

	waitCh := make(chan struct{})
	go func() { ready.Wait(); close(waitCh) }()
	select {
	case <-waitCh:
	case <-time.After(60 * time.Second):
		log.Fatal("subscribers did not all receive the track")
	}
	time.Sleep(*warmup)
	measuring.Store(true)
	time.Sleep(*dur)
	measuring.Store(false)
	close(stop)
	<-done
	time.Sleep(500 * time.Millisecond)
	for _, r := range subRooms {
		r.Disconnect()
	}
	pub.Disconnect()
	readers.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(samples) == 0 {
		log.Fatal("no samples")
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	q := func(p float64) time.Duration { return samples[int(float64(len(samples)-1)*p)] }
	expected := sent * int64(*subs)
	loss := 0.0
	if expected > 0 {
		loss = 100 * (1 - float64(len(samples))/float64(expected))
	}
	fmt.Printf("subscribers=%d rate=%d pkt/s/sub samples=%d loss=%.3f%%\n", *subs, *fps**pktsPerFrame, len(samples), loss)
	fmt.Printf("latency p50=%v p90=%v p99=%v p99.9=%v max=%v\n", q(0.5), q(0.9), q(0.99), q(0.999), samples[len(samples)-1])
}
