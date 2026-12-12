package cht

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
)

// accept closes the connections of ln until ln is closed.
func accept(t *testing.T, ln net.Listener) {
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
}

// listen holds a new port, as another listener on port 0 can.
func listen(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	accept(t, ln)
	return ln.Addr().(*net.TCPAddr).Port
}

// allocate allocates n ports for each attempt, as ManyWithPorts does.
func allocate(t *testing.T, n int) func() []int {
	return func() []int { return Ports(t, n) }
}

// fatalTB records the Fatal calls and stops the goroutine, as testing.T does.
type fatalTB struct {
	testing.TB
	fatal []string
}

func (f *fatalTB) Helper() {}

func (f *fatalTB) Fatal(args ...any) {
	f.fatal = append(f.fatal, fmt.Sprint(args...))
	runtime.Goexit()
}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.fatal = append(f.fatal, fmt.Sprintf(format, args...))
	runtime.Goexit()
}

// withID gives the server a macro that identifies it.
func withID(id string) Option {
	return WithMacros(Map{"cht_id": id})
}

// runs reports whether the server with id answers at addr.
func runs(addr, id string) bool {
	ctx := context.Background()
	client, err := ch.Dial(ctx, ch.Options{Address: addr, DialTimeout: time.Second})
	if err != nil {
		return false
	}
	defer func() { _ = client.Close() }()
	var data proto.ColStr
	err = client.Do(ctx, ch.Query{
		Body:   "SELECT getMacro('cht_id') AS id",
		Result: proto.Results{{Name: "id", Data: &data}},
	})
	return err == nil && data.Rows() == 1 && data.Row(0) == id
}

func TestMany(t *testing.T) {
	BinOrSkip(t)
	t.Parallel()

	servers := Many(t, withID("a"), withID("b"))
	require.True(t, runs(servers[0].TCP, "a"))
	require.True(t, runs(servers[1].TCP, "b"))
}

func TestManyFatal(t *testing.T) {
	BinOrSkip(t)
	t.Parallel()

	port := listen(t)

	tb := &fatalTB{TB: t}
	returned := make(chan []Server, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		returned <- Many(tb, WithTCP(port))
	}()
	<-done

	require.Len(t, returned, 0, "Many returned after a server did not start")
	require.Len(t, tb.fatal, 1)
	require.Contains(t, tb.fatal[0], "Address already in use")
}

func TestManyPortTaken(t *testing.T) {
	bin := BinOrSkip(t)
	t.Parallel()

	port := listen(t)

	core, logs := observer.New(zap.DebugLevel)
	id := t.Name()
	servers, err := many(t, bin, []Option{With(WithLog(zap.New(core)), withID(id)), WithTCP(port)})
	require.ErrorContains(t, err, "server 1")
	require.ErrorContains(t, err, "Address already in use")
	require.True(t, portTaken(err))
	require.Nil(t, servers)

	// Server 0 started on port 0, and many stopped it. Another server can
	// get its port.
	listening := logs.FilterMessageSnippet("native protocol (tcp)").All()
	require.NotEmpty(t, listening)
	fields := strings.Fields(listening[0].Message)
	addr := fields[len(fields)-1]
	require.False(t, runs(addr, id))
}

func TestManyPortTakenFirst(t *testing.T) {
	bin := BinOrSkip(t)
	t.Parallel()

	ports := Ports(t, 2)
	held := listen(t)

	// Server 0 fails for another reason.
	_, err := many(t, bin, []Option{
		WithKeeper(KeeperConfig{
			ServerID:            2,
			TCPPort:             ports[0],
			LogStoragePath:      t.TempDir(),
			SnapshotStoragePath: t.TempDir(),
			Raft: RaftConfig{Servers: []RaftServer{
				{ID: 1, Hostname: "127.0.0.1", Port: ports[1]},
			}},
		}),
		WithTCP(held),
	})
	require.ErrorContains(t, err, "server 1")
	require.True(t, portTaken(err))
}

func TestManyWithPorts(t *testing.T) {
	bin := BinOrSkip(t)
	t.Parallel()

	var attempts [][]int
	servers, err := manyWithPorts(t, bin, allocate(t, 2), func(ports []int) []Option {
		attempts = append(attempts, ports)
		if len(attempts) == 1 {
			return []Option{WithTCP(listen(t))}
		}
		return []Option{With(WithTCP(ports[0]), WithHTTP(ports[1]))}
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(attempts), 2)
	last := attempts[len(attempts)-1]
	require.Len(t, servers, 1)
	require.Equal(t, fmt.Sprintf("127.0.0.1:%d", last[0]), servers[0].TCP)
	require.Equal(t, fmt.Sprintf("http://127.0.0.1:%d", last[1]), servers[0].HTTP)

	ctx := context.Background()
	client, err := ch.Dial(ctx, ch.Options{Address: servers[0].TCP})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	require.NoError(t, client.Ping(ctx))
}

func TestManyWithPortsLimit(t *testing.T) {
	bin := BinOrSkip(t)
	t.Parallel()

	attempts := 0
	_, err := manyWithPorts(t, bin, allocate(t, 1), func(ports []int) []Option {
		attempts++
		return []Option{WithTCP(listen(t))}
	})
	require.ErrorContains(t, err, "Address already in use")
	require.Equal(t, portAttempts, attempts)
}

// script writes a shell script that stands in for the clickhouse binary.
//
// Call it before t.Parallel: an exec of the script fails with "text file
// busy" when another goroutine forks while the script is open for writing.
func script(t *testing.T, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Needs a POSIX shell")
	}
	p := filepath.Join(t.TempDir(), "clickhouse")
	require.NoError(t, os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o700))
	return p
}

// pid reads a process ID that a script wrote.
func pid(t *testing.T, name string) int {
	t.Helper()
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	v, err := strconv.Atoi(strings.TrimSpace(string(data)))
	require.NoError(t, err)
	return v
}

func TestPortInUse(t *testing.T) {
	if runtime.GOOS == "windows" {
		// cht starts ClickHouse only on Unix systems, and Windows has another
		// error for a port in use.
		t.Skip("Unix only")
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	t.Cleanup(func() { _ = ln.Close() })
	require.True(t, portInUse([]int{port}))
	require.True(t, portInUse([]int{0, port}))
	// A listen on port 0 always gets a free port.
	require.False(t, portInUse([]int{0}))
	require.False(t, portInUse(nil))
}

func TestManyWithPortsTimeout(t *testing.T) {
	BinOrSkip(t)
	bin := script(t, "exec sleep 60")
	t.Parallel()

	// The server is killed before it reports the lost port. The port of the
	// first attempt is held, the second attempt has no ports.
	held := listen(t)
	attempts := 0
	allocated := func() []int {
		if attempts == 0 {
			return []int{held}
		}
		return nil
	}
	_, err := manyWithPorts(t, bin, allocated, func(ports []int) []Option {
		attempts++
		return []Option{func(o *options) { o.startTimeout = time.Second }}
	})
	require.ErrorContains(t, err, "clickhouse timed out to start")
	require.Equal(t, 2, attempts)
}

func TestManyWithPortsOtherError(t *testing.T) {
	bin := BinOrSkip(t)
	dir := t.TempDir()
	mainPID := filepath.Join(dir, "main.pid")
	childPID := filepath.Join(dir, "child.pid")
	exitBin := script(t, "exit 0")
	// A child process keeps the output open after the binary is killed.
	timeoutBin := script(t, fmt.Sprintf("echo $$ > '%s'\nsleep 60 &\necho $! > '%s'\nexec sleep 60", mainPID, childPID))
	t.Parallel()

	t.Cleanup(func() {
		if data, err := os.ReadFile(childPID); err == nil {
			if v, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
				if p, err := os.FindProcess(v); err == nil {
					_ = p.Kill()
				}
			}
		}
	})

	for _, tc := range []struct {
		Name   string
		Binary string
		Ports  int
		Opts   func(ports []int) []Option
		Error  string
		Check  func(t *testing.T)
	}{
		{
			Name:   "Config",
			Binary: bin,
			Ports:  2,
			Opts: func(ports []int) []Option {
				// The Raft config does not have the server ID.
				return []Option{WithKeeper(KeeperConfig{
					ServerID:            2,
					TCPPort:             ports[0],
					LogStoragePath:      t.TempDir(),
					SnapshotStoragePath: t.TempDir(),
					Raft: RaftConfig{Servers: []RaftServer{
						{ID: 1, Hostname: "127.0.0.1", Port: ports[1]},
					}},
				})}
			},
			Error: "not found in raft_configuration",
		},
		{
			Name:   "NoBinary",
			Binary: filepath.Join(dir, "missing"),
			Ports:  1,
			Error:  "no such file or directory",
		},
		{
			Name:   "ExitBeforeReady",
			Binary: exitBin,
			Ports:  1,
			Error:  "clickhouse exited before it was ready",
		},
		{
			Name: "Timeout",
			// No ports, so no port is in use after the timeout.
			Binary: timeoutBin,
			Opts: func(ports []int) []Option {
				return []Option{func(o *options) { o.startTimeout = time.Second }}
			},
			Error: "clickhouse timed out to start",
			Check: func(t *testing.T) {
				// The binary that timed out is killed.
				p, err := os.FindProcess(pid(t, mainPID))
				require.NoError(t, err)
				require.ErrorIs(t, p.Signal(syscall.Signal(0)), os.ErrProcessDone)
			},
		},
	} {
		t.Run(tc.Name, func(t *testing.T) {
			attempts := 0
			start := time.Now()
			_, err := manyWithPorts(t, tc.Binary, allocate(t, tc.Ports), func(ports []int) []Option {
				attempts++
				if tc.Opts == nil {
					return []Option{WithTCP(ports[0])}
				}
				return tc.Opts(ports)
			})
			require.ErrorContains(t, err, tc.Error)
			require.False(t, portTaken(err))
			require.Equal(t, 1, attempts)
			require.Less(t, time.Since(start), 30*time.Second)
			if tc.Check != nil {
				tc.Check(t)
			}
		})
	}
}

// within fails the test if f does not return in d.
func within(t *testing.T, d time.Duration, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("did not return in %s", d)
	}
}

func TestStartLongLogLine(t *testing.T) {
	line := func(n int) string { return fmt.Sprintf("head -c %d /dev/zero | tr '\\0' a; echo", n) }
	// The line is longer than the default buffer of bufio.Scanner.
	readyBin := script(t, line(200<<10)+"\necho '[ 1 ] {} <Information> Application: Ready for connections.'\nexec sleep 60")
	// logProxy stops to parse at this line, but it reads the output.
	timeoutBin := script(t, line(maxLogLine+1)+"\nexec sleep 60")
	t.Parallel()

	timeout := func(o *options) { o.startTimeout = time.Second }
	t.Run("Ready", func(t *testing.T) {
		var startErr, stopErr error
		within(t, 20*time.Second, func() {
			var s *server
			if s, startErr = start(t, readyBin, timeout); startErr == nil {
				stopErr = s.stop()
			}
		})
		require.NoError(t, startErr)
		require.NoError(t, stopErr)
	})
	t.Run("Timeout", func(t *testing.T) {
		// The server must write the line before it is killed.
		timeout := func(o *options) { o.startTimeout = 3 * time.Second }
		var err error
		within(t, 20*time.Second, func() { _, err = start(t, timeoutBin, timeout) })
		require.ErrorContains(t, err, "clickhouse timed out to start")
		require.ErrorContains(t, err, "read log: bufio.Scanner: token too long")
	})
}

func TestStartReadyTwice(t *testing.T) {
	bin := script(t, "echo '[ 1 ] {} <Information> Application: Ready for connections.'\n"+
		"echo '[ 1 ] {} <Information> executeQuery: SELECT \"Ready for connections\"'\nexec sleep 60")
	t.Parallel()

	s, err := start(t, bin)
	require.NoError(t, err)
	require.NoError(t, s.stop())
}

func TestStartFatalLogLine(t *testing.T) {
	bin := script(t, "echo '[ 1 ] {} <Fatal> Application: fixture startup failed' >&2\nexit 78")
	t.Parallel()

	_, err := start(t, bin)
	require.ErrorContains(t, err, "exit status 78: fixture startup failed")
}

func TestManyWithPortsDependentError(t *testing.T) {
	// Server 0 fails at once because it needs server 1. Server 1 waits on a
	// held port until the start timeout.
	bin := script(t, `if grep -q '<tcp_port>0</tcp_port>' "$3"; then
  echo '[ 1 ] {} <Error> Application: peer unavailable'
  exit 3
fi
exec sleep 60`)
	t.Parallel()

	held := listen(t)
	attempts := 0
	allocated := func() []int {
		if attempts == 0 {
			return []int{held}
		}
		return nil
	}
	timeout := func(o *options) { o.startTimeout = time.Second }
	_, err := manyWithPorts(t, bin, allocated, func(ports []int) []Option {
		attempts++
		return []Option{timeout, With(timeout, WithTCP(1))}
	})
	require.Error(t, err)
	require.Equal(t, 2, attempts)
}
