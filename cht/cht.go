// Package cht implements ClickHouse testing utilities, primarily end to end.
package cht

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/xml"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/ClickHouse/ch-go/internal/e2e"
)

// EnvBin is environmental variable that sets paths to current
// ClickHouse binary.
const EnvBin = "CH_BIN"

//go:embed clickhouse.users.xml
var usersCfg []byte

// Bin returns path to current ClickHouse binary.
func Bin() (string, error) {
	v, ok := os.LookupEnv(EnvBin)
	if !ok {
		// Fallback to default binary name.
		// Should be in $PATH.
		v = "clickhouse"
	}
	p, err := exec.LookPath(v)
	if err != nil {
		return "", errors.Wrap(err, "lookup")
	}
	return p, nil
}

// Server represents testing ClickHouse server.
type Server struct {
	TCP    string
	HTTP   string
	Config Config
}

func writeXML(name string, v interface{}) error {
	buf := new(bytes.Buffer)
	e := xml.NewEncoder(buf)
	e.Indent("", "  ")
	if err := e.Encode(v); err != nil {
		return errors.Wrap(err, "encode")
	}
	return os.WriteFile(name, buf.Bytes(), 0o600)
}

func portOf(t testing.TB, addr string) int {
	t.Helper()

	addr = strings.TrimPrefix(addr, "http://")

	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	v, err := strconv.Atoi(port)
	require.NoError(t, err)

	return v
}

// Ports allocates n free ports.
func Ports(t testing.TB, n int) []int {
	ports := make([]int, n)
	var listeners []net.Listener
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, ln)
		ports[i] = ln.Addr().(*net.TCPAddr).Port
	}
	for _, ln := range listeners {
		require.NoError(t, ln.Close())
	}
	return ports
}

type options struct {
	tcp              int
	http             int
	httpInternal     *int
	httpInternalHost *string
	clusters         Clusters
	lg               *zap.Logger
	zooKeeper        []ZooKeeperNode
	keeper           *KeeperConfig
	macros           Map
	ddl              *DistributedDDL

	maxServerMemoryUsage int
	startTimeout         time.Duration
}

func WithMaxServerMemoryUsage(n int) Option {
	return func(o *options) {
		o.maxServerMemoryUsage = n
	}
}

func WithKeeper(cfg KeeperConfig) Option {
	return func(o *options) {
		o.keeper = &cfg
	}
}

func WithDistributedDDL(ddl DistributedDDL) Option {
	return func(o *options) {
		o.ddl = &ddl
	}
}

func WithZooKeeper(nodes []ZooKeeperNode) Option {
	return func(o *options) {
		o.zooKeeper = nodes
	}
}

func WithInterServerHTTP(port int) Option {
	return func(o *options) {
		o.httpInternal = &port
	}
}

func WithInterServerHost(host string) Option {
	return func(o *options) {
		o.httpInternalHost = &host
	}
}

type Option func(o *options)

func WithClusters(c Clusters) Option {
	return func(o *options) {
		o.clusters = c
	}
}

func WithTCP(port int) Option {
	return func(o *options) {
		o.tcp = port
	}
}

// WithHTTP sets the HTTP port of the server.
func WithHTTP(port int) Option {
	return func(o *options) {
		o.http = port
	}
}

func WithMacros(m Map) Option {
	return func(o *options) {
		o.macros = m
	}
}

func WithLog(lg *zap.Logger) Option {
	return func(o *options) {
		o.lg = lg
	}
}

// With composes opts into single Option.
//
// Useful for Many calls.
func With(opts ...Option) Option {
	return func(o *options) {
		for _, opt := range opts {
			opt(o)
		}
	}
}

// Many starts one server for each of opts, concurrently, as New does.
//
// Fails the test if a server does not start.
func Many(t testing.TB, opts ...Option) []Server {
	t.Helper()
	if len(opts) == 0 {
		t.Fatal("Many(t) is invalid")
	}
	servers, err := many(t, BinOrSkip(t), opts)
	if err != nil {
		t.Fatal(err)
	}
	return servers
}

// portAttempts is the maximum number of attempts of ManyWithPorts.
const portAttempts = 5

// ManyWithPorts allocates n ports with Ports, gets the server options for
// these ports from opts, and starts the servers as Many does.
//
// Ports releases the ports before the servers listen on them, so another
// listener can take one of them. Then ManyWithPorts stops the servers and
// starts them again with new ports. It makes at most 5 attempts. A port is
// lost when a server logs "Address already in use", or when a server timed
// out to start and another socket listens on one of the ports.
//
// Fails the test if the servers do not start.
func ManyWithPorts(t testing.TB, n int, opts func(ports []int) []Option) []Server {
	t.Helper()
	servers, err := manyWithPorts(t, BinOrSkip(t), func() []int { return Ports(t, n) }, opts)
	if err != nil {
		t.Fatal(err)
	}
	return servers
}

// manyWithPorts is ManyWithPorts that gets the ports of each attempt from
// allocate.
func manyWithPorts(t testing.TB, binaryPath string, allocate func() []int, opts func(ports []int) []Option) ([]Server, error) {
	for attempt := 1; ; attempt++ {
		ports := allocate()
		servers, err := many(t, binaryPath, opts(ports))
		if err == nil || attempt == portAttempts || !portLost(err, ports) {
			return servers, err
		}
		t.Logf("Attempt %d of %d: %v", attempt, portAttempts, err)
	}
}

// many starts one server for each of opts, concurrently.
//
// If a server does not start, many stops the other servers and returns the
// error of the first server that did not start. The error of a server that
// lost a port comes first, then the error of a server that timed out to
// start, because the other servers can fail as a result, for example when
// they need its keeper.
func many(t testing.TB, binaryPath string, opts []Option) ([]Server, error) {
	if len(opts) == 0 {
		return nil, errors.New("no server options")
	}
	var (
		wg      sync.WaitGroup
		started = make([]*server, len(opts))
		errs    = make([]error, len(opts))
	)
	for i, o := range opts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// The goroutine stops in start if t.TempDir fails.
			errs[i] = errors.New("start did not return")
			started[i], errs[i] = start(t, binaryPath, o)
		}()
	}
	wg.Wait()

	first := -1
	for i, err := range errs {
		if err != nil && (first < 0 || cause(err) > cause(errs[first])) {
			first = i
		}
	}
	if first >= 0 {
		for i, err := range errs {
			if err != nil && i != first {
				t.Logf("Server %d: %v", i, err)
			}
		}
		for i, s := range started {
			if s == nil {
				continue
			}
			if err := s.stop(); err != nil {
				t.Logf("Server %d: stop: %v", i, err)
			}
		}
		return nil, errors.Wrapf(errs[first], "server %d", first)
	}

	out := make([]Server, len(started))
	for i, s := range started {
		s.stopOnCleanup(t)
		out[i] = s.Server
	}
	return out, nil
}

// Skip test if e2e is not available.
func Skip(t testing.TB) {
	_ = BinOrSkip(t)
}

// BinOrSkip returns binary path or skips test.
func BinOrSkip(t testing.TB) string {
	status := e2e.Get(t)
	if status == e2e.Disabled {
		t.Skip("E2E: Disabled")
	}
	binaryPath, err := Bin()
	if err != nil {
		switch status {
		case e2e.NotSet:
			t.Skip("E2E: Skip")
		case e2e.Enabled:
			t.Fatalf("E2E: No binary: %v", err)
		}
	}
	require.NoError(t, err)
	return binaryPath
}

type OpenTelemetry struct {
	Engine          string `xml:"engine,omitempty"`
	Database        string `xml:"database,omitempty"`
	Table           string `xml:"table,omitempty"`
	FlushIntervalMs int    `xml:"flush_interval_milliseconds,omitempty"`
}

// New creates new ClickHouse server and returns it.
// Use Many to start multiple servers at once.
//
// Skips tests if CH_E2E variable is set to 0.
// Fails if CH_E2E is 1, but no binary is available.
// Skips if CH_E2E is unset and no binary.
//
// Override binary with CH_BIN.
// Can be clickhouse-server or clickhouse.
func New(t testing.TB, opts ...Option) Server {
	t.Helper()
	s, err := start(t, BinOrSkip(t), opts...)
	if err != nil {
		t.Fatal(err)
	}
	s.stopOnCleanup(t)
	return s.Server
}

// server is a started ClickHouse server process.
type server struct {
	Server

	cmd    *exec.Cmd
	cancel context.CancelFunc
	wait   chan error
}

// stop kills the server and waits until it exits.
func (s *server) stop() error {
	defer s.cancel()

	if err := s.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		return errors.Wrap(err, "kill")
	}
	if err := <-s.wait; err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			return errors.Wrap(err, "wait")
		}
	}
	return nil
}

func (s *server) stopOnCleanup(t testing.TB) {
	t.Cleanup(func() {
		t.Log("Shutting down")
		startClose := time.Now()
		require.NoError(t, s.stop())
		t.Log("Closed in", time.Since(startClose).Round(time.Millisecond))
	})
}

// startError is the error of a server that did not start.
type startError struct {
	err      error    // exit status or start timeout
	messages []string // error messages of the server log
	timeout  bool     // the server timed out to start
}

func (e *startError) Error() string {
	if len(e.messages) == 0 {
		return e.err.Error()
	}
	return e.err.Error() + ": " + strings.Join(e.messages, "; ")
}

func (e *startError) Unwrap() error {
	return e.err
}

// portTaken reports whether err is a startError of a server that lost a port.
func portTaken(err error) bool {
	var startErr *startError
	return errors.As(err, &startErr) && startErr.portTaken()
}

// cause orders start errors by how likely they are the cause of the other
// errors of the same start: a lost port, then a start timeout, then the rest.
func cause(err error) int {
	var startErr *startError
	switch {
	case !errors.As(err, &startErr):
		return 0
	case startErr.portTaken():
		return 2
	case startErr.timeout:
		return 1
	default:
		return 0
	}
}

// portLost reports whether a server lost one of ports. A server that timed
// out to start was killed before it could log the listen error, so then
// the ports are checked.
func portLost(err error, ports []int) bool {
	var startErr *startError
	if !errors.As(err, &startErr) {
		return false
	}
	return startErr.portTaken() || (startErr.timeout && portInUse(ports))
}

// portInUse reports whether another socket listens on one of ports.
func portInUse(ports []int) bool {
	for _, port := range ports {
		ln, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if errors.Is(err, syscall.EADDRINUSE) {
			return true
		}
		if err == nil {
			_ = ln.Close()
		}
	}
	return false
}

// portTaken reports whether the server did not start because another socket
// listens on one of its ports.
func (e *startError) portTaken() bool {
	for _, m := range e.messages {
		if strings.Contains(m, "Address already in use") {
			return true
		}
	}
	return false
}

// start starts a ClickHouse server and waits until it is ready for
// connections. It does not stop the test, so it can run in any goroutine.
func start(t testing.TB, binaryPath string, opts ...Option) (*server, error) {
	o := options{
		lg: zap.NewNop(),
	}
	for _, opt := range opts {
		opt(&o)
	}

	// Setup data directory and config.
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.xml")
	userCfgPath := filepath.Join(dir, "users.xml")
	cfg := Config{
		Logger: Logger{
			Level:   "trace",
			Console: 1,
		},

		HTTP: o.http,
		TCP:  o.tcp,

		InterServerHTTP: o.httpInternal,

		Host: "127.0.0.1",

		Path:          filepath.Join(dir, "data"),
		TempPath:      filepath.Join(dir, "tmp"),
		UserFilesPath: filepath.Join(dir, "users"),

		MaxServerMemoryUsage: o.maxServerMemoryUsage,

		MarkCacheSize: 5368709120,
		MMAPCacheSize: 1000,

		OpenTelemetrySpanLog: &OpenTelemetry{
			Table:    "opentelemetry_span_log",
			Database: "system",
			Engine: `engine MergeTree
            partition by toYYYYMM(finish_date)
            order by (finish_date, finish_time_us, trace_id)`,
		},

		UserDirectories: UserDir{
			UsersXML: UsersXML{
				Path: userCfgPath,
			},
		},

		Keeper:         o.keeper,
		ZooKeeper:      o.zooKeeper,
		RemoteServers:  o.clusters,
		Macros:         o.macros,
		DistributedDDL: o.ddl,
	}
	if err := writeXML(cfgPath, cfg); err != nil {
		return nil, errors.Wrap(err, "write config")
	}
	for _, dir := range []string{
		cfg.Path,
		cfg.TempPath,
		cfg.UserFilesPath,
	} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, errors.Wrap(err, "create directory")
		}
	}
	if err := os.WriteFile(userCfgPath, usersCfg, 0o600); err != nil {
		return nil, errors.Wrap(err, "write users config")
	}

	// Setup command.
	var args []string
	if !strings.HasSuffix(binaryPath, "server") {
		// Binary bundle, adding subcommand.
		// Like in static distributions.
		args = append(args, "server")
	}
	args = append(args, "--config-file", cfgPath)
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, binaryPath, args...) // #nosec G204
	// The output can stay open after the server exits, for example in a child
	// process of the binary.
	cmd.WaitDelay = time.Second * 5

	var (
		tcpAddr  string
		httpAddr string

		errMux sync.Mutex
		errMsg []string
		ready  bool
	)
	started := make(chan struct{})
	onLog := func(info logInfo) {
		if info.Error != "" {
			msg, _, _ := strings.Cut(info.Error, ", Stack trace")
			errMux.Lock()
			defer errMux.Unlock()
			if ready {
				// Only the errors before the server is ready go into a startError.
				return
			}
			for _, m := range errMsg {
				if m == msg {
					return
				}
			}
			errMsg = append(errMsg, msg)
			return
		}
		if info.Ready {
			errMux.Lock()
			defer errMux.Unlock()
			if !ready {
				// A later log message can contain the same words.
				ready = true
				errMsg = nil
				close(started)
			}
			return
		}
		if !strings.Contains(info.Addr, "127.0.0.1") {
			return
		}
		if strings.HasPrefix(info.Addr, "http:") {
			httpAddr = info.Addr
			cfg.HTTP = portOf(t, httpAddr)
		} else {
			tcpAddr = info.Addr
			cfg.TCP = portOf(t, tcpAddr)
		}
	}
	stdout, stdoutDone := logProxy(o.lg, onLog)
	stderr, stderrDone := logProxy(o.lg, onLog)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	startErr := func(err error, timeout bool) error {
		errMux.Lock()
		defer errMux.Unlock()
		return &startError{err: err, messages: errMsg, timeout: timeout}
	}

	startTime := time.Now()
	if err := cmd.Start(); err != nil {
		cancel()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, errors.Wrap(err, "start")
	}

	wait := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		// All output of the server is in the log proxies now.
		_ = stdout.Close()
		_ = stderr.Close()
		<-stdoutDone
		<-stderrDone
		wait <- err
	}()

	startTimeout := time.Second * 10
	if runtime.GOARCH == "riscv64" {
		// RISC-V devboards are slow.
		startTimeout = time.Minute
	}
	if o.startTimeout > 0 {
		startTimeout = o.startTimeout
	}

	select {
	case <-started:
		t.Log("Started", time.Since(startTime).Round(time.Millisecond), tcpAddr, httpAddr)
	case err := <-wait:
		cancel()
		if err == nil {
			err = errors.New("clickhouse exited before it was ready")
		}
		return nil, startErr(err, false)
	case <-time.After(startTimeout):
		cancel()
		// Wait until the killed process exited and its output is processed.
		waitErr := <-wait
		return nil, startErr(errors.Errorf("clickhouse timed out to start (%v)", waitErr), true)
	}

	return &server{
		Server: Server{
			TCP:    tcpAddr,
			HTTP:   httpAddr,
			Config: cfg,
		},
		cmd:    cmd,
		cancel: cancel,
		wait:   wait,
	}, nil
}
