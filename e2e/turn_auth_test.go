package e2e

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/pion/stun/v4"
	"github.com/stretchr/testify/require"
)

// the embedded TURN server's UDP listener (turn.udp_port in e2e/run-turn.sh)
const turnUDPAddr = "127.0.0.1:3478"

// A TURN Allocate with a wrong password is refused with 401 Unauthorized and
// creates no allocation: the same 5-tuple can still allocate with the right
// password afterwards, where an existing allocation would answer 437
// Allocation Mismatch (RFC 8656 section 7.2). See e2e/run-turn.sh.
func TestTURNBadCredentials(t *testing.T) {
	if os.Getenv("TURN_E2E") == "" {
		t.Skip("TURN_E2E not set")
	}
	expiry := time.Now().Add(5 * time.Minute).Unix()
	identity := "bad-credentials-probe"
	username := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf("%s|%s|%d", apiKey, identity, expiry)))
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d", apiSecret, identity, expiry)))
	password := base64.RawURLEncoding.EncodeToString(sum[:])

	conn, err := net.Dial("udp", turnUDPAddr)
	require.NoError(t, err)
	defer conn.Close()

	roundTrip := func(setters ...stun.Setter) *stun.Message {
		t.Helper()
		req, err := stun.Build(append([]stun.Setter{stun.TransactionID}, setters...)...)
		require.NoError(t, err)
		require.NoError(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
		_, err = conn.Write(req.Raw)
		require.NoError(t, err)
		buf := make([]byte, 1500)
		for {
			n, err := conn.Read(buf)
			require.NoError(t, err, "no TURN response")
			res := &stun.Message{Raw: append([]byte(nil), buf[:n]...)}
			require.NoError(t, res.Decode())
			if res.TransactionID == req.TransactionID {
				return res
			}
		}
	}
	errorCode := func(m *stun.Message) stun.ErrorCode {
		t.Helper()
		require.Equal(t, stun.ClassErrorResponse, m.Type.Class, "expected an error response, got %s", m.Type)
		var ec stun.ErrorCodeAttribute
		require.NoError(t, ec.GetFrom(m))
		return ec.Code
	}
	allocate := stun.NewType(stun.MethodAllocate, stun.ClassRequest)
	udp := stun.RawAttribute{Type: stun.AttrRequestedTransport, Value: []byte{17, 0, 0, 0}}

	// unauthenticated: 401 with the realm and nonce to use
	challenge := roundTrip(allocate, udp, stun.Fingerprint)
	require.Equal(t, stun.CodeUnauthorized, errorCode(challenge))
	var realm stun.Realm
	var nonce stun.Nonce
	require.NoError(t, realm.GetFrom(challenge))
	require.NoError(t, nonce.GetFrom(challenge))

	// wrong password: 401 and no relayed address
	bad := roundTrip(allocate, udp, stun.NewUsername(username), realm, nonce,
		stun.NewLongTermIntegrity(username, realm.String(), "wrong"), stun.Fingerprint)
	require.Equal(t, stun.CodeUnauthorized, errorCode(bad), "wrong password not answered with 401")
	require.False(t, bad.Contains(stun.AttrXORRelayedAddress), "relayed address in a rejected allocate")

	// no allocation exists for this 5-tuple: the right password allocates
	if err := nonce.GetFrom(bad); err != nil {
		require.NoError(t, nonce.GetFrom(challenge))
	}
	good := roundTrip(allocate, udp, stun.NewUsername(username), realm, nonce,
		stun.NewLongTermIntegrity(username, realm.String(), password), stun.Fingerprint)
	require.Equal(t, stun.ClassSuccessResponse, good.Type.Class,
		"allocate with the right password after a rejected one failed (437 means the rejected one allocated): %s", good.Type)
	require.True(t, good.Contains(stun.AttrXORRelayedAddress))
}
