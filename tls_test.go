package ch

import (
	"crypto/tls"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/e2e"
)

// TestTLSKeyExchange checks that a TLS connection with the default TLS
// settings uses TLS 1.3 and the hybrid post-quantum group X25519MLKEM768.
// Go 1.24 and later offer this group by default, and ch-go sets no groups.
// The Cloud tests run this test (CH_HOST and CH_TLS=true). It fails when the
// server does not select the hybrid group.
func TestTLSKeyExchange(t *testing.T) {
	t.Parallel()
	if r, ok := e2e.GetRemote(t); !ok || r.TLS == nil {
		t.Skip("Needs a server with TLS: set CH_HOST and CH_TLS=true, as the Cloud tests do")
	}

	conn, ok := Conn(t).conn.(*tls.Conn)
	require.True(t, ok, "not a TLS connection")
	state := conn.ConnectionState()
	require.Equal(t, "TLS 1.3", tls.VersionName(state.Version), "TLS version")
	require.Equal(t, tls.X25519MLKEM768.String(), state.CurveID.String(), "key exchange group")
}
