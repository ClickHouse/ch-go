package ch

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/proto"
)

// closeSpyDialer is a Dialer that records the connections that it opened and
// whether they were closed.
type closeSpyDialer struct {
	conns []*closeSpyConn
}

func (d *closeSpyDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	c, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	spy := &closeSpyConn{Conn: c}
	d.conns = append(d.conns, spy)
	return spy, nil
}

type closeSpyConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *closeSpyConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// When the handshake fails, Dial returns no Client, so the caller cannot close
// the connection. Dial must close it.
func TestDial_HandshakeFailureClosesConn(t *testing.T) {
	t.Run("Server closes connection", func(t *testing.T) {
		// A server that accepts the connection and closes it, so the
		// handshake fails with an I/O error. No TLS: this is a plain
		// listener, not the test ClickHouse server.
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				_ = c.Close()
			}
		}()

		d := &closeSpyDialer{}
		client, err := Dial(context.Background(), Options{
			Address:          ln.Addr().String(),
			Dialer:           d,
			HandshakeTimeout: 10 * time.Second,
		})
		require.Error(t, err)
		require.Nil(t, client)
		require.Len(t, d.conns, 1)
		require.True(t, d.conns[0].closed.Load(), "connection must be closed")
	})
	t.Run("Authentication failed", func(t *testing.T) {
		opt := withServer(Options{Password: "invalid_password"}, testServer(t))
		if opt.TLS != nil {
			// Dial requires *net.Dialer when TLS is set, so a spy dialer
			// cannot wrap the connection. Same constraint as
			// TestClientCancelQueryPacket.
			t.Skip("cannot wrap the TLS dialer with a spy")
		}
		d := &closeSpyDialer{}
		opt.Dialer = d
		client, err := Dial(context.Background(), opt)
		require.Nil(t, client)
		require.Truef(t, IsErr(err, proto.ErrAuthenticationFailed, proto.ErrRequiredPassword), "got %v", err)
		require.Len(t, d.conns, 1)
		require.True(t, d.conns[0].closed.Load(), "connection must be closed")
	})
	t.Run("Ok", func(t *testing.T) {
		// A successful Dial keeps the connection open for the Client.
		opt := withServer(Options{}, testServer(t))
		if opt.TLS != nil {
			t.Skip("cannot wrap the TLS dialer with a spy")
		}
		d := &closeSpyDialer{}
		opt.Dialer = d
		client, err := Dial(context.Background(), opt)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		require.Len(t, d.conns, 1)
		require.False(t, d.conns[0].closed.Load(), "connection must stay open")
	})
}
