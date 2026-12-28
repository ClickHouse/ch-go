package cht

import (
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestLog(t *testing.T) {
	t.Run("Cut", func(t *testing.T) {
		for _, tc := range []struct {
			Input  string
			Left   byte
			Right  byte
			Output string
		}{
			{},
			{
				Input: "123214] [12345]][]",
				Left:  '[', Right: ']',
				Output: "12345",
			},
			{
				Input: "[ 591781 ] {} <Debug> TCP-Session: b75e863b-c0c0-4b7b-b75e-863bc",
				Left:  '{', Right: '}',
				Output: "",
			},
			{
				Input: "[ 591781 ] {} <Debug> TCP-Session: b75e863b-c0c0-4b7b-b75e-863bc",
				Left:  '<', Right: '>',
				Output: "Debug",
			},
			{
				Input: "2022.01.19 16:58:24.256488 [ 591781 ] {} <Trace> ContextAccess (default): List of all grants including implicit",
				Left:  '>', Right: ':',
				Output: "ContextAccess (default)",
			},
			{
				Input: "{f9464441-7023-4df5-89e5-8d16ea6aa2dd} <Information> executeQuery: Read 2 rows, 204.00 B in 0.000814392 sec., 2455 rows/sec., 244.62 KiB/sec.",
				Left:  '{', Right: '}',
				Output: "f9464441-7023-4df5-89e5-8d16ea6aa2dd",
			},
			{
				Input: "[ 591781 ] {} <Debug> TCP-Session: b75e863b-c0c0-4b7b-b75e-863bc",
				Left:  '[', Right: ']',
				Output: "591781",
			},
		} {
			if s := cut(tc.Input, tc.Left, tc.Right); s != tc.Output {
				t.Errorf("cut(%s, %c, %c) %s != %s (expected)",
					tc.Input, tc.Left, tc.Right, s, tc.Output,
				)
			}
		}
	})
	t.Run("Parse", func(t *testing.T) {
		for _, tc := range []struct {
			Input string
			Entry LogEntry
		}{
			{},
			{
				Input: "2022.01.19 16:58:24.257025 [ 591781 ] {f9464441-7023-4df5-89e5-8d16ea6aa2dd} <Information> executeQuery: Read 2 rows, 204.00 B in 0.000814392 sec., 2455 rows/sec., 244.62 KiB/sec.",
				Entry: LogEntry{
					QueryID:  "f9464441-7023-4df5-89e5-8d16ea6aa2dd",
					Name:     "executeQuery",
					Message:  "Read 2 rows, 204.00 B in 0.000814392 sec., 2455 rows/sec., 244.62 KiB/sec.",
					Severity: "Information",
					ThreadID: 591781,
				},
			},
			{
				Input: "2022.01.19 16:58:24.256479 [ 591781 ] {} <Trace> ContextAccess (default): Settings: readonly=0, allow_ddl=true, allow_introspection_functions=false",
				Entry: LogEntry{
					Name:     "ContextAccess (default)",
					Message:  "Settings: readonly=0, allow_ddl=true, allow_introspection_functions=false",
					Severity: "Trace",
					ThreadID: 591781,
				},
			},
		} {
			assert.Equal(t, tc.Entry, parseLog(tc.Input), "input: %q", tc.Input)
		}
	})
}

func TestLogProxyContinuesAfterLongLines(t *testing.T) {
	core, entries := observer.New(zap.InfoLevel)
	events := make(chan logInfo, 3)
	writer := logProxy(zap.New(core), func(info logInfo) { events <- info }).(io.WriteCloser)
	t.Cleanup(func() { _ = writer.Close() })

	const prefix = "2026.01.01 00:00:00.000000 [ 1 ] {} <Information> Application: "
	done := make(chan error, 1)
	go func() {
		// A marker in the tail of a discarded line must not be parsed.
		_, err := io.WriteString(writer, prefix+strings.Repeat("x", 100<<10)+"Ready for connections\n"+
			prefix+"Listening for TCP: 127.0.0.1:9000\n"+
			prefix+"Ready for connections")
		_ = writer.Close()
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("log writer stopped draining after the long line")
	}
	for _, expected := range []logInfo{{Addr: "127.0.0.1:9000"}, {Ready: true}} {
		select {
		case event := <-events:
			require.Equal(t, expected, event)
		case <-time.After(2 * time.Second):
			t.Fatalf("missing callback: %+v", expected)
		}
	}
	require.Equal(t, 2, entries.Len())
}
