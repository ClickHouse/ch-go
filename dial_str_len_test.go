package ch

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/proto"
)

// A peer can send a string length that is far larger than the data it sends.
// Dial must fail with an error and must not allocate the length.
func TestDial_HandshakeStringLengthLargerThanData(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				// A Hello packet where the server name is 2^41 bytes long, but
				// the data stops after 4 bytes.
				var b proto.Buffer
				b.PutUVarInt(uint64(proto.ServerCodeHello))
				b.PutUVarInt(1 << 41)
				b.Buf = append(b.Buf, "ClickHouse"[:4]...)
				_, _ = c.Write(b.Buf)
			}()
		}
	}()

	client, err := Dial(context.Background(), Options{
		Address:          ln.Addr().String(),
		HandshakeTimeout: 2 * time.Second,
	})
	require.Error(t, err)
	require.Nil(t, client)
}
