package ch

import (
	"bytes"
	"context"
	"crypto/fips140"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/e2e"
	"github.com/ClickHouse/ch-go/proto"
)

const (
	// envExpectTLS13 turns TestTLSKeyExchange on: with CH_EXPECT_TLS13=1, the
	// TLS handshake with the remote server must use TLS 1.3.
	envExpectTLS13 = "CH_EXPECT_TLS13"
	// envExpectHybridKEX turns the strict mode of TestTLSKeyExchange on: with
	// CH_EXPECT_HYBRID_KEX=1, the TLS handshake must also use a hybrid
	// post-quantum key exchange.
	envExpectHybridKEX = "CH_EXPECT_HYBRID_KEX"
	// envOfferedGroupsChild marks the new process of the test binary that
	// TestTLSOfferedGroups/UserGODEBUG starts.
	envOfferedGroupsChild = "CH_GO_TEST_OFFERED_GROUPS_CHILD"
)

// hybridKeyExchanges are the hybrid post-quantum key exchanges of crypto/tls.
var hybridKeyExchanges = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}

// defaultModeAccepts reports whether a TLS 1.3 handshake passes when strict
// mode is off. defaultKeyShares are the groups of the key shares that a plain
// crypto/tls client with the same configuration sends: X25519MLKEM768 and one
// classical share, which a Go release can change (Go 1.26.11 and Go 1.27.4
// send X25519, Go 1.26.12 and Go 1.27.5 send P-384). The handshake passes
// with a hybrid group, with the group of a default key share, and with
// another group only after a HelloRetryRequest: a server usually sends it to
// ask for a group of the client's list that has no key share (it can also
// send it with a cookie only). With no HelloRetryRequest, the server selected
// the group of a key share of the client, so a client that sends another
// classical share fails. The state cannot show which groups the client
// offers: a client that offers only classical groups can pass after a
// HelloRetryRequest. Strict mode and TestTLSOfferedGroups fail it.
func defaultModeAccepts(state tls.ConnectionState, defaultKeyShares []tls.CurveID) bool {
	return slices.Contains(hybridKeyExchanges, state.CurveID) ||
		(state.CurveID != 0 && slices.Contains(defaultKeyShares, state.CurveID)) ||
		(state.HelloRetryRequest && state.CurveID != 0)
}

// dottedName matches a name with a dot, for example a DNS name of a
// certificate (also with a wildcard), an e-mail address, an IPv4 address or a
// version.
var dottedName = regexp.MustCompile(`[0-9A-Za-z_*@-]+(?:\.[0-9A-Za-z_*@-]+)+`)

// urlText matches a URL.
var urlText = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"'<>]+`)

// ipAddress matches an IP address with a port, as in the error of a
// connection: an IPv4 address, or an IPv6 address in brackets. A version such
// as 26.11.7.10 has no port, so it does not match.
var ipAddress = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}:\d+|\[[0-9A-Fa-f:.]+(?:%[^\]\s]+)?\]:\d+`)

// TestTLSKeyExchange connects to the remote server over TLS through Dial,
// with the default key exchange settings of crypto/tls, and checks the TLS
// handshake. The "Tests cloud" workflow runs it with ClickHouse Cloud. It runs
// only when CH_EXPECT_TLS13 or CH_EXPECT_HYBRID_KEX is set, because a
// self-hosted remote server can allow only TLS 1.2.
//
// The dial and the ping must make exactly one TLS handshake with the given
// TLS configuration, with TLS 1.3 (TestTLSOfferedGroups counts all the TLS
// connections of Dial). The test passes with the hybrid group X25519MLKEM768
// and with a classical group that defaultModeAccepts allows, because the
// server selects the group:
// an endpoint that does not offer the hybrid group yet must not fail the
// test. In strict mode, the key exchange must be hybrid.
//
// Go offers X25519MLKEM768 by default since Go 1.24, and go.mod requires a
// newer Go, so each runtime that builds this test has hybrid support, unless
// GODEBUG turns it off.
//
// The test logs one PQ-TLS line for each TLS connection, with the same keys
// as the tests of the other ClickHouse clients. No message of the test names
// the host, the user, the password, a URL, the IP address of a connection or
// another name with a dot (a certificate name, an IPv4 address), and a server
// error shows only its code.
func TestTLSKeyExchange(t *testing.T) {
	expectTLS13 := envFlag(t, envExpectTLS13)
	strict := envFlag(t, envExpectHybridKEX)
	if !expectTLS13 && !strict {
		t.Skipf("set %s=1 to check the TLS handshake with the remote server", envExpectTLS13)
	}
	r, ok := e2e.GetRemote(t)
	if !ok || r.TLS == nil {
		t.Fatalf("%s and %s need a remote server with TLS (%s and %s=true)",
			envExpectTLS13, envExpectHybridKEX, e2e.EnvHost, e2e.EnvTLS)
	}
	host, _, err := net.SplitHostPort(r.Address)
	require.NoError(t, err)
	describe := func(e error) string {
		return describeConnectionError(e, host, r.User, r.Password)
	}
	strictFlag := 0
	if strict {
		strictFlag = 1
	}

	// VerifyConnection only records the state of each handshake. It does not
	// change the key exchange settings of the connection. In TLS 1.3, the key
	// exchange comes before the certificate, so the state has the group. In
	// TLS 1.2, it comes after, so the group is logged as unknown.
	var (
		mu     sync.Mutex
		states []tls.ConnectionState
	)
	tlsConfig := r.TLS.Clone()
	tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
		mu.Lock()
		defer mu.Unlock()
		states = append(states, state)
		return nil
	}

	// The test needs no database, so it dials the server itself instead of
	// with Conn: an error of Conn can name the host. The deadline also
	// covers a TLS handshake that stalls.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, dialErr := Dial(ctx, Options{
		Address:     r.Address,
		User:        r.User,
		Password:    r.Password,
		TLS:         tlsConfig,
		DialTimeout: e2e.RemoteDialTimeout,
		ReadTimeout: e2e.RemoteReadTimeout,
	})
	var pingErr error
	if dialErr == nil {
		t.Cleanup(func() {
			if closeErr := client.Close(); closeErr != nil {
				t.Errorf("close: %s", describe(closeErr))
			}
		})
		pingErr = client.Ping(ctx)
	}

	// Log the handshakes also when the dial or the ping fails after them.
	mu.Lock()
	handshakes := slices.Clone(states)
	mu.Unlock()
	hybrid := hybridSupport(godebugSettings())
	for _, state := range handshakes {
		t.Logf("PQ-TLS protocol=native tls=%s group=%s hybrid_support=%s stack=Go %s crypto/tls cloud=%s strict=%d",
			tlsVersionName(state.Version),
			keyExchangeGroupName(state.CurveID),
			hybrid,
			strings.TrimPrefix(runtime.Version(), "go"),
			cloudProviderRegion(host),
			strictFlag,
		)
	}
	if dialErr != nil {
		t.Fatalf("dial: %s", describe(dialErr))
	}
	if pingErr != nil {
		t.Fatalf("ping: %s", describe(pingErr))
	}
	// A second TLS connection could be a try with other groups.
	if n := len(handshakes); n != 1 {
		t.Fatalf("the client made %d TLS connections for one dial and ping, want 1", n)
	}

	// The checks use the state of the connection of the client.
	conn, ok := client.conn.(*tls.Conn)
	require.True(t, ok, "connection is %T, want *tls.Conn", client.conn)
	state := conn.ConnectionState()
	require.Equal(t, uint16(tls.VersionTLS13), state.Version,
		"TLS version is %s, want TLSv1.3", tlsVersionName(state.Version))
	require.NotZero(t, state.CurveID, "the TLS 1.3 handshake has no key exchange group")
	group := keyExchangeGroupName(state.CurveID)
	if strict {
		if !slices.Contains(hybridKeyExchanges, state.CurveID) {
			t.Fatalf("key exchange group is %s, want a hybrid post-quantum group such as X25519MLKEM768 (%s=1)",
				group, envExpectHybridKEX)
		}
		return
	}
	// The key shares of a plain crypto/tls client with the same configuration,
	// from a local listener.
	defaultHellos := recordClientHellos(t, stopWithAlert, plainDial(r.TLS))
	require.Len(t, defaultHellos, 1)
	if len(r.TLS.CurvePreferences) == 0 {
		requireDefaultGroups(t, defaultHellos[0])
	}
	defaultKeyShares := defaultHellos[0].KeyShares
	require.NotEmpty(t, defaultKeyShares)
	requireStartGODEBUG(t, r.TLS, defaultHellos[0])
	if !defaultModeAccepts(state, defaultKeyShares) {
		t.Fatalf("key exchange group is %s with no HelloRetryRequest, want a hybrid post-quantum group such as X25519MLKEM768, or a group of the default key shares %v",
			group, defaultKeyShares)
	}
}

// TestTLSOfferedGroups checks that the ClientHello of Dial offers the key
// exchange groups, the key shares and the TLS versions of its TLS
// configuration, as a plain crypto/tls client with that configuration does:
// the defaults of crypto/tls, with the hybrid group X25519MLKEM768 and X25519
// (requireDefaultGroups), the lists and the minimum TLS version that the user
// sets, and the GODEBUG settings of the user. Dial must make one TLS
// connection, also when the server closes the connection after the
// ClientHello. The negotiated group of TestTLSKeyExchange cannot show what the
// client offers. The test needs no server: a local listener records the
// ClientHello of each TLS connection and stops the handshake.
func TestTLSOfferedGroups(t *testing.T) {
	for _, tt := range []struct {
		name       string
		curves     []tls.CurveID
		minVersion uint16
	}{
		{"Default", nil, tls.VersionTLS12},
		{"User", []tls.CurveID{tls.CurveP256, tls.X25519MLKEM768}, tls.VersionTLS12},
		{"UserClassical", []tls.CurveID{tls.CurveP256}, tls.VersionTLS12},
		{"TLS13", nil, tls.VersionTLS13},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := &tls.Config{
				ServerName:       "localhost",
				MinVersion:       tt.minVersion,
				CurvePreferences: tt.curves,
			}
			dial := func(ctx context.Context, addr string) {
				client, err := Dial(ctx, Options{Address: addr, TLS: config.Clone(), DialTimeout: 10 * time.Second})
				if err == nil {
					_ = client.Close()
				}
			}
			got := recordClientHellos(t, stopWithAlert, dial)
			closed := recordClientHellos(t, stopWithClose, dial)
			want := recordClientHellos(t, stopWithAlert, plainDial(config))
			require.Len(t, want, 1)
			require.NotEmpty(t, want[0].KeyShares)
			require.Len(t, got, 1, "number of TLS connections of Dial")
			require.Equal(t, want[0], got[0], "ClientHello of Dial")
			require.Len(t, closed, 1, "number of TLS connections of Dial when the server closes the connection")
			require.Equal(t, want[0], closed[0], "ClientHello of Dial when the server closes the connection")
			if tt.curves == nil {
				requireDefaultGroups(t, got[0])
			}
			requireStartGODEBUG(t, config, want[0])
		})
	}
	// A GODEBUG setting of the user that changes the default groups: the test
	// runs again in a new process of the test binary that gets the setting at
	// its start, so that requireStartGODEBUG and requireDefaultGroups check it.
	t.Run("UserGODEBUG", func(t *testing.T) {
		if os.Getenv(envOfferedGroupsChild) != "" {
			t.Skip("in the new process")
		}
		start, ok := startGODEBUG()
		if !ok {
			t.Skip("no /proc/self/environ")
		}
		for _, setting := range []string{"tlsmlkem=0", "tlssecpmlkem=0"} {
			env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
				return strings.HasPrefix(entry, "GODEBUG=")
			})
			cmd := exec.Command(os.Args[0], "-test.run=^TestTLSOfferedGroups$", "-test.count=1", "-test.v")
			cmd.Env = append(env, "GODEBUG="+strings.Trim(start+","+setting, ","), envOfferedGroupsChild+"=1")
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "GODEBUG %s:\n%s", setting, out)
			require.Contains(t, string(out), "--- PASS: TestTLSOfferedGroups/Default", "GODEBUG %s", setting)
		}
	})
}

// plainDial returns a dial function for recordClientHellos that connects with
// a plain crypto/tls client with config.
func plainDial(config *tls.Config) func(ctx context.Context, addr string) {
	return func(ctx context.Context, addr string) {
		conn, err := (&tls.Dialer{Config: config.Clone()}).DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
		}
	}
}

// requireStartGODEBUG checks that a plain crypto/tls client with config sends
// hello, its ClientHello with the GODEBUG settings of the process now, also
// with the GODEBUG settings that the process got at its start. Code in the
// process, also in a package that ch imports, can change GODEBUG with
// os.Setenv, and crypto/tls then changes the offer of each client of the
// process, also of a plain client: a comparison with a plain client cannot
// show it. The check sets GODEBUG for the rest of the test, so call it last.
// It needs /proc/self/environ, and does nothing on other systems.
func requireStartGODEBUG(t *testing.T, config *tls.Config, hello clientHello) {
	t.Helper()
	env, ok := startGODEBUG()
	if !ok {
		return
	}
	t.Setenv("GODEBUG", env)
	start := recordClientHellos(t, stopWithAlert, plainDial(config))
	require.Len(t, start, 1)
	require.Equal(t, start[0], hello, "ClientHello of a plain crypto/tls client with the GODEBUG settings of the process start")
}

// requireDefaultGroups checks that a ClientHello of a TLS configuration with
// no CurvePreferences offers the groups that crypto/tls offers by default:
// X25519, except in FIPS 140-3 mode, and the hybrid group X25519MLKEM768 with
// its key share, unless GODEBUG tlsmlkem=0 comes from outside the process
// (externalGODEBUG). A comparison with a plain client in the same process
// does not show a change of GODEBUG in the process, because the plain client
// changes too.
func requireDefaultGroups(t *testing.T, hello clientHello) {
	t.Helper()
	if !fips140.Enabled() {
		require.Contains(t, hello.SupportedCurves, tls.X25519, "default key exchange groups")
	}
	if hybridSupport(externalGODEBUG()) == "yes" {
		require.Contains(t, hello.SupportedCurves, tls.X25519MLKEM768, "default key exchange groups")
		require.Contains(t, hello.KeyShares, tls.X25519MLKEM768, "default key shares")
	}
}

// clientHello holds the parts of a ClientHello that the TLS tests compare.
type clientHello struct {
	SupportedCurves   []tls.CurveID
	KeyShares         []tls.CurveID
	SupportedVersions []uint16
}

// helloRecordingConn keeps the bytes that the server reads, so that the listener
// of recordClientHellos can read the key shares of the ClientHello.
type helloRecordingConn struct {
	net.Conn
	read bytes.Buffer
}

func (c *helloRecordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Write(p[:n])
	return n, err
}

// helloStop is how the listener of recordClientHellos stops a handshake after
// the ClientHello.
type helloStop int

const (
	stopWithAlert helloStop = iota // sends a TLS alert
	stopWithClose                  // closes the connection with no alert
)

// recordClientHellos calls dial with the address of a local TLS listener, and
// returns the ClientHello of each TLS connection to it. The listener stops
// each handshake after the ClientHello, as stop says.
func recordClientHellos(t *testing.T, stop helloStop, dial func(ctx context.Context, addr string)) []clientHello {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var (
		mu        sync.Mutex
		hellos    []clientHello
		parseErrs []error
		wg        sync.WaitGroup
	)
	config := &tls.Config{
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			conn, ok := info.Conn.(*helloRecordingConn)
			if !ok {
				return nil, errors.Errorf("connection is %T", info.Conn)
			}
			keyShares, err := keyShareGroups(conn.read.Bytes())
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				parseErrs = append(parseErrs, err)
			}
			hellos = append(hellos, clientHello{
				SupportedCurves:   slices.Clone(info.SupportedCurves),
				KeyShares:         keyShares,
				SupportedVersions: slices.Clone(info.SupportedVersions),
			})
			if stop == stopWithClose {
				_ = conn.Close()
			}
			return nil, errors.New("ClientHello recorded")
		},
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = conn.Close() }()
				_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
				_ = tls.Server(&helloRecordingConn{Conn: conn}, config).Handshake()
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dial(ctx, ln.Addr().String())
	require.NoError(t, ln.Close())
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, parseErrs, "key shares of the ClientHello")
	return slices.Clone(hellos)
}

// keyShareGroups returns the groups of the key_share extension of the
// ClientHello at the start of the bytes that a client sent (RFC 8446,
// section 4.2.8).
func keyShareGroups(data []byte) ([]tls.CurveID, error) {
	const (
		recordTypeHandshake      = 22
		handshakeTypeClientHello = 1
		extensionKeyShare        = 51
	)
	// The ClientHello can span more than one handshake record.
	var msg []byte
	for len(data) >= 5 && data[0] == recordTypeHandshake {
		n := int(binary.BigEndian.Uint16(data[3:5]))
		if len(data) < 5+n {
			return nil, errors.New("short TLS record")
		}
		msg = append(msg, data[5:5+n]...)
		data = data[5+n:]
	}
	hello := &helloReader{b: msg}
	if typ := hello.next(1); hello.bad || typ[0] != handshakeTypeClientHello {
		return nil, errors.New("no ClientHello")
	}
	body := hello.vector(3)
	body.next(2 + 32) // legacy_version, random
	body.vector(1)    // legacy_session_id
	body.vector(2)    // cipher_suites
	body.vector(1)    // legacy_compression_methods
	extensions := body.vector(2)
	for !extensions.bad && len(extensions.b) > 0 {
		typ := extensions.next(2)
		extension := extensions.vector(2)
		if extensions.bad || binary.BigEndian.Uint16(typ) != extensionKeyShare {
			continue
		}
		shares := extension.vector(2)
		var groups []tls.CurveID
		for !shares.bad && len(shares.b) > 0 {
			group := shares.next(2)
			shares.vector(2) // key_exchange
			if !shares.bad {
				groups = append(groups, tls.CurveID(binary.BigEndian.Uint16(group)))
			}
		}
		if shares.bad || len(groups) == 0 {
			return nil, errors.New("invalid key_share extension")
		}
		return groups, nil
	}
	return nil, errors.New("no key_share extension")
}

// helloReader reads the fields of a TLS handshake message. A read past the end
// sets bad and returns nil.
type helloReader struct {
	b   []byte
	bad bool
}

func (r *helloReader) next(n int) []byte {
	if r.bad || len(r.b) < n {
		r.bad = true
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

// vector reads a field with a length prefix of lenBytes bytes.
func (r *helloReader) vector(lenBytes int) *helloReader {
	n := 0
	for _, b := range r.next(lenBytes) {
		n = n<<8 | int(b)
	}
	v := r.next(n)
	return &helloReader{b: v, bad: r.bad}
}

// plainClientHello returns the first TLS record that a plain crypto/tls
// client with config sends: its ClientHello.
func plainClientHello(t *testing.T, config *tls.Config) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer func() { _ = server.Close() }()
	go func() {
		defer func() { _ = client.Close() }()
		_ = tls.Client(client, config).Handshake()
	}()
	require.NoError(t, server.SetDeadline(time.Now().Add(10*time.Second)))
	header := make([]byte, 5)
	_, err := io.ReadFull(server, header)
	require.NoError(t, err)
	body := make([]byte, binary.BigEndian.Uint16(header[3:5]))
	_, err = io.ReadFull(server, body)
	require.NoError(t, err)
	return append(header, body...)
}

// envFlag returns the value of a boolean environment variable, and false if
// it is not set or empty.
func envFlag(t *testing.T, name string) bool {
	t.Helper()
	s := os.Getenv(name)
	if s == "" {
		return false
	}
	v, err := strconv.ParseBool(s)
	if err != nil {
		t.Fatalf("%s=%q is invalid: %v", name, s, err)
	}
	return v
}

// describeConnectionError returns the text of an error of a connection for a
// test failure. A server error gives only its code, because the message of
// the server can name the user or the identity provider. Other errors, such
// as the errors of the TLS handshake, give their message with the redactions
// of redactConnectionError.
func describeConnectionError(err error, host, user, password string) string {
	var exception *Exception
	if errors.As(err, &exception) {
		if exception.Code.IsAError() {
			return fmt.Sprintf("server error code %d (%s)", int(exception.Code), exception.Code.String())
		}
		return fmt.Sprintf("server error code %d", int(exception.Code))
	}
	return redactConnectionError(err.Error(), host, user, password)
}

// redactConnectionError removes URLs, the password, the IP addresses of
// connections with their ports, every name with a dot, the host and the user
// from the message of an error, in this order. A name with a dot can be a certificate name or
// an address of another host, which a removal of known names misses. The
// names with a dot go before the host, so that no label in front of the host
// stays. It removes the host in any letter case and with no trailing dot. It
// removes the user only as a whole word, because the built-in user default is
// also a part of other words. An IPv6 address with no port stays.
func redactConnectionError(msg, host, user, password string) string {
	msg = urlText.ReplaceAllString(msg, "<redacted>")
	if password != "" {
		msg = strings.ReplaceAll(msg, password, "<redacted>")
	}
	msg = ipAddress.ReplaceAllString(msg, "<redacted>")
	msg = dottedName.ReplaceAllString(msg, "<redacted>")
	if name := strings.TrimSuffix(host, "."); name != "" {
		msg = regexp.MustCompile(`(?i)`+regexp.QuoteMeta(name)).ReplaceAllLiteralString(msg, "<redacted>")
	}
	if user != "" {
		word := regexp.MustCompile(`(^|[^0-9A-Za-z_])` + regexp.QuoteMeta(user) + `($|[^0-9A-Za-z_])`)
		// A match takes the character after the user, so a user right after a
		// match is left for the second pass. Two passes find each user.
		for range 2 {
			msg = word.ReplaceAllString(msg, "${1}<redacted>${2}")
		}
	}
	return msg
}

// godebugSettings returns the GODEBUG settings of the test binary now: the
// defaults of the build, then the GODEBUG environment variable.
func godebugSettings() string {
	return withBuildGODEBUG(os.Getenv("GODEBUG"))
}

// externalGODEBUG returns the GODEBUG settings that the test binary got from
// outside the process: the defaults of the build, then the GODEBUG
// environment variable at the start of the process. Code in the process, also
// in a package that ch imports, can change the variable with os.Setenv, and
// crypto/tls then uses the new settings in each client of the process. On
// Linux, the value at the start comes from /proc/self/environ, which
// os.Setenv does not change. On other systems, it is the current value.
func externalGODEBUG() string {
	env, ok := startGODEBUG()
	if !ok {
		return godebugSettings()
	}
	return withBuildGODEBUG(env)
}

// startGODEBUG returns the GODEBUG environment variable at the start of the
// process, from /proc/self/environ. ok is false when the system has no
// /proc/self/environ.
func startGODEBUG() (env string, ok bool) {
	environ, err := os.ReadFile("/proc/self/environ")
	if err != nil {
		return "", false
	}
	return environValue(environ, "GODEBUG"), true
}

// environValue returns the value of the first entry of name in an
// environment block with entries that end with a NUL byte, as in
// /proc/self/environ. The Go runtime also uses the first entry.
func environValue(environ []byte, name string) string {
	for _, entry := range strings.Split(string(environ), "\x00") {
		if value, ok := strings.CutPrefix(entry, name+"="); ok {
			return value
		}
	}
	return ""
}

// withBuildGODEBUG returns the defaults of the build of the test binary (from
// go.mod and //go:debug lines), then the settings of env, which win.
func withBuildGODEBUG(env string) string {
	settings := env
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "DefaultGODEBUG" && s.Value != "" {
				settings = s.Value + "," + settings
			}
		}
	}
	return settings
}

// hybridSupport returns the hybrid_support field of the PQ-TLS line for a
// GODEBUG value: "yes", or "no:tlsmlkem_disabled" when tlsmlkem=0 turns the
// hybrid groups of crypto/tls off. The last setting of a key wins.
func hybridSupport(godebug string) string {
	enabled := true
	for _, setting := range strings.Split(godebug, ",") {
		if key, value, ok := strings.Cut(setting, "="); ok && key == "tlsmlkem" {
			enabled = value != "0"
		}
	}
	if !enabled {
		return "no:tlsmlkem_disabled"
	}
	return "yes"
}

// tlsVersionName returns the name of a TLS version in the form TLSv1.3.
func tlsVersionName(v uint16) string {
	name := tls.VersionName(v)
	if rest, ok := strings.CutPrefix(name, "TLS "); ok {
		return "TLSv" + rest
	}
	return name
}

// keyExchangeGroupName returns the name of the key exchange group of a
// connection, or "unknown" when the state has no group.
func keyExchangeGroupName(id tls.CurveID) string {
	if id == 0 {
		return "unknown"
	}
	return id.String()
}

// cloudProviderRegion returns "<provider>/<region>" for a ClickHouse Cloud
// host name of the form <id>.<region>.<provider>.clickhouse.cloud, and
// "unknown" for any other host name.
func cloudProviderRegion(host string) string {
	name, ok := strings.CutSuffix(strings.ToLower(strings.TrimSuffix(host, ".")), ".clickhouse.cloud")
	if !ok {
		return "unknown"
	}
	parts := strings.Split(name, ".")
	if len(parts) != 3 || slices.Contains(parts, "") {
		return "unknown"
	}
	return parts[2] + "/" + parts[1]
}

func TestTLSKeyExchangeLogFields(t *testing.T) {
	t.Run("cloudProviderRegion", func(t *testing.T) {
		for _, tt := range []struct {
			host string
			want string
		}{
			{"abc123.us-east-2.aws.clickhouse.cloud", "aws/us-east-2"},
			{"abc123.europe-west4.gcp.clickhouse.cloud", "gcp/europe-west4"},
			{"ABC123.EastUS2.Azure.ClickHouse.Cloud.", "azure/eastus2"},
			{"abc123.us-east-2.vpce.aws.clickhouse.cloud", "unknown"},
			{"abc123.clickhouse.cloud", "unknown"},
			{"abc123..aws.clickhouse.cloud", "unknown"},
			{"abc123.us-east-2.aws.clickhouse.cloud.example.com", "unknown"},
			{"abc123.us-east-2.aws.clickhouse-staging.com", "unknown"},
			{"clickhouse.cloud", "unknown"},
			{"localhost", "unknown"},
			{"127.0.0.1", "unknown"},
			{"::1", "unknown"},
		} {
			require.Equal(t, tt.want, cloudProviderRegion(tt.host), tt.host)
		}
	})
	t.Run("dottedName", func(t *testing.T) {
		require.Equal(t,
			"x509: certificate is valid for <redacted>, <redacted>, <redacted>, <redacted>, <redacted>, not localhost: connection refused... (version <redacted>, <redacted>)",
			dottedName.ReplaceAllString(
				"x509: certificate is valid for *.us-east-2.aws.clickhouse.cloud, abc123.us-east-2.aws.ClickHouse.Cloud, abc123.us-west-2.aws.clickhouse-staging.com, db_1.internal.example, 10.0.0.1, not localhost: connection refused... (version 26.11.7.10, ops-oncall@corp.example)",
				"<redacted>"))
	})
	t.Run("urlText", func(t *testing.T) {
		require.Equal(t,
			`Get "<redacted>": redirect to <redacted> failed`,
			urlText.ReplaceAllString(`Get "https://login.example.com/sso/callback?token=s3cr3t": redirect to http://intranet/wiki failed`, "<redacted>"))
	})
	t.Run("ipAddress", func(t *testing.T) {
		require.Equal(t,
			"dial tcp <redacted>: i/o timeout; read tcp <redacted>-><redacted>: connection reset; dial tcp <redacted>: connection refused; dial tcp <redacted>: no route; dial tcp <redacted>, <redacted>: no route (version 26.11.7.10)",
			ipAddress.ReplaceAllString(
				"dial tcp 203.0.113.7:9440: i/o timeout; read tcp 10.1.2.3:51234->203.0.113.7:9440: connection reset; dial tcp [2001:db8::7]:9440: connection refused; dial tcp [fe80::1%eth0]:9440: no route; dial tcp [fe80::1%br-1a2b]:9440, [fe80::2%veth_x]:9440: no route (version 26.11.7.10)",
				"<redacted>"))
	})
	t.Run("redactConnectionError", func(t *testing.T) {
		for _, tt := range []struct {
			msg, user, want string
		}{
			{
				msg:  "dial: dial tcp: lookup abc123.us-east-2.aws.clickhouse.cloud: i/o timeout; dial tcp 203.0.113.7:9440: i/o timeout",
				user: "default",
				want: "dial: dial tcp: lookup <redacted>: i/o timeout; dial tcp <redacted>: i/o timeout",
			},
			{
				msg:  "connect: handshake: default: Authentication failed: password is incorrect, or there is no user with such name (pw-secret)",
				user: "default",
				want: "connect: handshake: <redacted>: Authentication failed: password is incorrect, or there is no user with such name (<redacted>)",
			},
			{
				msg:  "default default,default default",
				user: "default",
				want: "<redacted> <redacted>,<redacted> <redacted>",
			},
			{
				// The replacement holds this user: the two passes still end.
				msg:  "message: redacted: failed",
				user: "redacted",
				want: "message: <<redacted>>: failed",
			},
			{
				msg:  "user ci.bot: denied; user ci_bot: denied; database default_db",
				user: "ci.bot",
				want: "user <redacted>: denied; user ci_bot: denied; database default_db",
			},
			{
				// Names of other hosts, a certificate and a resolver.
				msg:  "x509: certificate is valid for *.private.example, db.example.com, not 203.0.113.7; lookup proxy.example on 127.0.0.53:53: no such host",
				user: "default",
				want: "x509: certificate is valid for <redacted>, <redacted>, not <redacted>; lookup <redacted> on <redacted>: no such host",
			},
			{
				// A URL with a user, and a name with the user as its last label.
				msg:  `redirect to "https://default:pw-secret@login.example/sso?token=s3cr3t"; database db.default`,
				user: "default",
				want: `redirect to "<redacted>"; database <redacted>`,
			},
		} {
			require.Equal(t, tt.want, redactConnectionError(tt.msg, "abc123.us-east-2.aws.clickhouse.cloud", tt.user, "pw-secret"), tt.msg)
		}
		// A host that is not a ClickHouse Cloud name: any letter case, and no
		// trailing dot.
		for _, host := range []string{"DB.Example.com", "db.example.com."} {
			require.Equal(t,
				`lookup <redacted>: no such host; x509: certificate is valid for <redacted>, not <redacted>`,
				redactConnectionError(`lookup db.example.com: no such host; x509: certificate is valid for DB.EXAMPLE.COM, not db.Example.com`, host, "", ""),
				host)
		}
		// Names that end with the host, and a host with no dot.
		require.Equal(t,
			`x509: certificate is valid for <redacted>, <redacted>, not <redacted>`,
			redactConnectionError(`x509: certificate is valid for prod-db1.clickhouse.corp.example, replica-7.Clickhouse.Corp.Example, not clickhouse.corp.example`, "clickhouse.corp.example", "", ""))
		require.Equal(t,
			`dial tcp: lookup <redacted>: no such host`,
			redactConnectionError(`dial tcp: lookup DB-Host: no such host`, "db-host", "", ""))
	})
	t.Run("describeConnectionError", func(t *testing.T) {
		auth := &Exception{Code: proto.ErrAuthenticationFailed, Name: "DB::Exception", Message: "default: Authentication failed (pw-secret)"}
		for _, tt := range []struct {
			err  error
			want string
		}{
			{auth, "server error code 516 (AUTHENTICATION_FAILED)"},
			{errors.Wrap(errors.Wrap(auth, "handshake"), "connect"), "server error code 516 (AUTHENTICATION_FAILED)"},
			{&Exception{Code: 999999, Message: "default: failed"}, "server error code 999999"},
			{errors.New("dial: dial tcp 203.0.113.7:9440: connect: connection refused"), "dial: dial tcp <redacted>: connect: connection refused"},
		} {
			require.Equal(t, tt.want, describeConnectionError(tt.err, "abc123.us-east-2.aws.clickhouse.cloud", "default", "pw-secret"))
		}
	})
	t.Run("defaultModeAccepts", func(t *testing.T) {
		// The key shares of Go 1.26.12 and Go 1.27.5, and of Go 1.26.11 and Go
		// 1.27.4.
		for _, shares := range [][]tls.CurveID{
			{tls.X25519MLKEM768, tls.CurveP384},
			{tls.X25519MLKEM768, tls.X25519},
		} {
			for _, id := range append(slices.Clone(hybridKeyExchanges), shares[1]) {
				require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id}, shares), "%s %v", id, shares)
				require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id, HelloRetryRequest: true}, shares), "%s %v", id, shares)
			}
			for _, id := range []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521} {
				if id == shares[1] {
					continue
				}
				require.False(t, defaultModeAccepts(tls.ConnectionState{CurveID: id}, shares), "%s %v", id, shares)
				require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id, HelloRetryRequest: true}, shares), "%s %v", id, shares)
			}
			require.False(t, defaultModeAccepts(tls.ConnectionState{HelloRetryRequest: true}, shares))
			require.False(t, defaultModeAccepts(tls.ConnectionState{}, append(slices.Clone(shares), 0)))
		}
	})
	t.Run("keyShareGroups", func(t *testing.T) {
		// Lists whose key shares are the same in each Go release. FIPS 140-3
		// mode does not allow X25519, and GODEBUG tlsmlkem=0 removes the
		// hybrid groups, so they change the key shares of some lists.
		hybrid := hybridSupport(godebugSettings()) == "yes"
		for _, tt := range []struct {
			curves, shares []tls.CurveID
		}{
			{[]tls.CurveID{tls.CurveP256}, []tls.CurveID{tls.CurveP256}},
			{[]tls.CurveID{tls.X25519, tls.CurveP256}, []tls.CurveID{tls.X25519}},
			{[]tls.CurveID{tls.X25519MLKEM768, tls.X25519}, []tls.CurveID{tls.X25519MLKEM768, tls.X25519}},
		} {
			if (fips140.Enabled() && slices.Contains(tt.curves, tls.X25519)) ||
				(!hybrid && slices.Contains(tt.curves, tls.X25519MLKEM768)) {
				t.Logf("skip %v: FIPS 140-3 mode or GODEBUG tlsmlkem=0", tt.curves)
				continue
			}
			hello := plainClientHello(t, &tls.Config{ServerName: "localhost", CurvePreferences: tt.curves})
			groups, err := keyShareGroups(hello)
			require.NoError(t, err)
			require.Equal(t, tt.shares, groups, "%v", tt.curves)
			// The same ClientHello in records of 100 bytes.
			msg := hello[5:]
			var split []byte
			for len(msg) > 0 {
				n := min(100, len(msg))
				split = append(split, 22, 3, 1, byte(n>>8), byte(n))
				split = append(split, msg[:n]...)
				msg = msg[n:]
			}
			groups, err = keyShareGroups(split)
			require.NoError(t, err)
			require.Equal(t, tt.shares, groups, "%v", tt.curves)
			// A record with the first half of the ClientHello: the message is
			// shorter than its length.
			half := hello[5 : 5+(len(hello)-5)/2]
			_, err = keyShareGroups(append([]byte{22, 3, 1, byte(len(half) >> 8), byte(len(half))}, half...))
			require.Error(t, err)
		}
		// recordClientHellos gives the key shares, not the offered groups.
		curves, shares := []tls.CurveID{tls.X25519, tls.CurveP256}, []tls.CurveID{tls.X25519}
		if fips140.Enabled() {
			curves, shares = []tls.CurveID{tls.CurveP256, tls.CurveP384}, nil
		}
		hellos := recordClientHellos(t, stopWithAlert, plainDial(&tls.Config{ServerName: "localhost", CurvePreferences: curves}))
		require.Len(t, hellos, 1)
		require.ElementsMatch(t, curves, hellos[0].SupportedCurves)
		if shares != nil {
			require.Equal(t, shares, hellos[0].KeyShares)
		} else {
			require.Len(t, hellos[0].KeyShares, 1)
		}
		for _, data := range [][]byte{
			nil,
			{22, 3, 1, 0, 9},    // a record that the data does not hold
			{22, 3, 1, 0, 1, 2}, // not a ClientHello
		} {
			_, err := keyShareGroups(data)
			require.Error(t, err, "%v", data)
		}
	})
	t.Run("hybridSupport", func(t *testing.T) {
		for _, tt := range []struct {
			godebug string
			want    string
		}{
			{"", "yes"},
			{"tlsmlkem=1", "yes"},
			{"x509sha1=1,tlsmlkem=0", "no:tlsmlkem_disabled"},
			{"tlsmlkem=0,tlsmlkem=1", "yes"},
			{"tlsmlkem=1,tlsmlkem=0", "no:tlsmlkem_disabled"},
			{"tlsmlkem", "yes"},
		} {
			require.Equal(t, tt.want, hybridSupport(tt.godebug), tt.godebug)
		}
	})
	t.Run("environValue", func(t *testing.T) {
		environ := []byte("PATH=/bin\x00XGODEBUG=a=1\x00GODEBUG=tlsmlkem=0\x00GODEBUG=tlsmlkem=1\x00")
		require.Equal(t, "tlsmlkem=0", environValue(environ, "GODEBUG"))
		require.Equal(t, "/bin", environValue(environ, "PATH"))
		require.Empty(t, environValue(environ, "HOME"))
		require.Empty(t, environValue(nil, "GODEBUG"))
	})
	t.Run("externalGODEBUG", func(t *testing.T) {
		if _, err := os.Stat("/proc/self/environ"); err != nil {
			t.Skip("no /proc/self/environ")
		}
		// A change of GODEBUG in the process changes crypto/tls, but not the
		// settings from outside the process.
		want := externalGODEBUG()
		t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",tlsmlkem=0")
		require.Equal(t, "no:tlsmlkem_disabled", hybridSupport(godebugSettings()))
		require.Equal(t, want, externalGODEBUG())
		hellos := recordClientHellos(t, stopWithAlert, plainDial(&tls.Config{ServerName: "localhost"}))
		require.Len(t, hellos, 1)
		require.NotContains(t, hellos[0].SupportedCurves, tls.X25519MLKEM768)
	})
	t.Run("tlsVersionName", func(t *testing.T) {
		require.Equal(t, "TLSv1.3", tlsVersionName(tls.VersionTLS13))
		require.Equal(t, "TLSv1.2", tlsVersionName(tls.VersionTLS12))
		require.Equal(t, "0x0305", tlsVersionName(0x0305))
	})
	t.Run("keyExchangeGroupName", func(t *testing.T) {
		require.Equal(t, "X25519MLKEM768", keyExchangeGroupName(tls.X25519MLKEM768))
		require.Equal(t, "X25519", keyExchangeGroupName(tls.X25519))
		require.Equal(t, "CurveP256", keyExchangeGroupName(tls.CurveP256))
		require.Equal(t, "unknown", keyExchangeGroupName(0))
	})
}
