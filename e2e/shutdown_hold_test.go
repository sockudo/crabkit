package e2e

import (
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/stretchr/testify/require"
)

// One SIGTERM drains: the server keeps running while a participant stays
// connected and exits once it leaves (see e2e/run-shutdown.sh, which starts
// a fresh server for each run; select this test with -run).
func TestShutdownSingleSignalHolds(t *testing.T) {
	pid, _ := strconv.Atoi(os.Getenv("SERVER_PID"))
	if pid == 0 {
		t.Skip("SERVER_PID not set")
	}
	proc, err := os.FindProcess(pid)
	require.NoError(t, err)

	disconnected := make(chan struct{}, 1)
	room := "shutdown-hold-" + time.Now().Format("150405.000")
	r, err := lksdk.ConnectToRoom(wsHost, lksdk.ConnectInfo{
		APIKey: apiKey, APISecret: apiSecret, RoomName: room, ParticipantIdentity: "holder",
	}, &lksdk.RoomCallback{
		OnDisconnected: func() {
			select {
			case disconnected <- struct{}{}:
			default:
			}
		},
	})
	require.NoError(t, err)
	left := false
	defer func() {
		if !left {
			r.Disconnect()
		}
	}()

	require.NoError(t, proc.Signal(syscall.SIGTERM))
	select {
	case <-disconnected:
		t.Fatal("participant disconnected by a single SIGTERM (should drain)")
	case <-time.After(3 * time.Second):
	}
	require.NoError(t, proc.Signal(syscall.Signal(0)), "server exited after one SIGTERM with a participant connected")

	r.Disconnect()
	left = true
	deadline := time.Now().Add(3 * time.Second)
	for proc.Signal(syscall.Signal(0)) == nil {
		require.True(t, time.Now().Before(deadline), "server still running 3 s after the last participant left")
		time.Sleep(50 * time.Millisecond)
	}
}
