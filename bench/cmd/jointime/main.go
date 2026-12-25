// Sequential join latency: time ConnectToRoom for N participants.
package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

func main() {
	url := flag.String("url", "ws://localhost:7880", "server url")
	n := flag.Int("n", 20, "participants")
	room := flag.String("room", fmt.Sprintf("join-%d", time.Now().UnixNano()), "room")
	flag.Parse()
	var ds []time.Duration
	var rooms []*lksdk.Room
	for i := 0; i < *n; i++ {
		t := time.Now()
		r, err := lksdk.ConnectToRoom(*url, lksdk.ConnectInfo{APIKey: "devkey", APISecret: "secret", RoomName: *room, ParticipantIdentity: fmt.Sprint("p", i)}, &lksdk.RoomCallback{})
		if err != nil {
			log.Fatal(err)
		}
		ds = append(ds, time.Since(t))
		rooms = append(rooms, r)
	}
	for _, r := range rooms {
		r.Disconnect()
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	fmt.Printf("join n=%d min=%v p50=%v max=%v\n", *n, ds[0], ds[len(ds)/2], ds[len(ds)-1])
}
