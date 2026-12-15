package ch

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"fmt"
	"go/version"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/e2e"
	"github.com/ClickHouse/ch-go/proto"
)

const (
	// envTLSKeyExchange turns TestTLSKeyExchange on. The "Tests cloud"
	// workflow sets CH_TEST_TLS_KEY_EXCHANGE=1.
	envTLSKeyExchange = "CH_TEST_TLS_KEY_EXCHANGE"
	// envOfferedGroupsChild marks the new process of the test binary that
	// TestTLSOfferedGroups/UserGODEBUG starts.
	envOfferedGroupsChild = "CH_GO_TEST_OFFERED_GROUPS_CHILD"
	// envSelectedGroupsChild marks the new process of the test binary that
	// TestTLSSelectedGroups/UserGODEBUG starts.
	envSelectedGroupsChild = "CH_GO_TEST_SELECTED_GROUPS_CHILD"
	// envStartGODEBUG gives that process its GODEBUG value at the start, for a
	// system with no /proc/self/environ.
	envStartGODEBUG = "CH_GO_TEST_START_GODEBUG"
	// envIgnoreProcEnviron makes that process take the value of
	// envStartGODEBUG also where /proc/self/environ is there.
	envIgnoreProcEnviron = "CH_GO_TEST_IGNORE_PROC_ENVIRON"
	// lateConnectionWindow is how long the TLS tests wait after the dial for
	// a connection that the client starts later, in the background.
	lateConnectionWindow = 300 * time.Millisecond
)

// hybridKeyExchanges are the hybrid post-quantum key exchanges of crypto/tls.
var hybridKeyExchanges = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}

// goHybridSupport is the support for a hybrid post-quantum key exchange that
// each Go release must have, as rows of the first release that has it, in
// release order: crypto/tls offers X25519MLKEM768 by default since Go 1.24
// (Go 1.23 offers only the draft group X25519Kyber768Draft00). A backport to
// an older release line gets a row for the first release of that line with
// it, and a row for the next line.
//
// GODEBUG settings and FIPS 140-3 mode are not in the table.
// requireDefaultGroups compares the table with the default offer of
// crypto/tls, so a GODEBUG setting that turns the hybrid groups off fails the
// TLS tests, and so does a Go release that the table cannot place.
var goHybridSupport = []struct {
	since   string
	support string
}{
	{"go1", "no:go_before_1.24"},
	{"go1.24", "yes"},
}

// unknownGoRelease is the support of a Go release that goHybridSupport cannot
// place, for example a development build. The TLS tests fail with it.
const unknownGoRelease = "no:unknown_go_release"

// hybridSupport returns the support of goHybridSupport for a Go release such
// as go1.26.12, for the hybrid_support field of the PQ-TLS line: "yes",
// "no:<reason>", or unknownGoRelease.
func hybridSupport(goVersion string) string {
	support := unknownGoRelease
	if !version.IsValid(goVersion) {
		return support
	}
	for _, row := range goHybridSupport {
		if version.Compare(goVersion, row.since) >= 0 {
			support = row.support
		}
	}
	return support
}

// dottedName matches a name with a dot, for example a DNS name of a
// certificate (also with a wildcard), an e-mail address, an IPv4 address or a
// version.
var dottedName = regexp.MustCompile(`[\p{L}\p{N}_*@-]+(?:\.[\p{L}\p{N}_*@-]+)+`)

// urlText matches a URL, also one in which a part is redacted already.
var urlText = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"']+`)

// ipAddress matches an IP address with a port, as in the error of a
// connection: an IPv4 address, or an IPv6 address in brackets. A version such
// as 26.11.7.10 has no port, so it does not match.
var ipAddress = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}:\d+|\[[0-9A-Fa-f:.]+(?:%[^\]\s]+)?\]:\d+`)

// TestTLSKeyExchange connects to the remote server over TLS through Dial,
// with the default key exchange settings of crypto/tls, and checks the TLS
// handshake. The "Tests cloud" workflow runs it with ClickHouse Cloud, with
// CH_TEST_TLS_KEY_EXCHANGE=1. With no such variable it skips, because a
// self-hosted remote server can allow only TLS 1.2.
//
// The dial and the ping must make exactly one TLS handshake with the given
// TLS configuration (TestTLSOfferedGroups counts all the TLS connections of
// Dial), with TLS 1.3 and a hybrid post-quantum key exchange, such as
// X25519MLKEM768. An endpoint that does not offer a hybrid group yet fails the
// test. On a Go release with no hybrid support by goHybridSupport, the key
// exchange must be classical, and a Go release that the table cannot place
// fails the test. go.mod requires a Go release that offers X25519MLKEM768 by
// default. Before it connects to the remote server, the test checks the offer
// of Dial with the TLS configuration of the remote server against a local
// listener, so that a change of the client fails with its own message also
// when the endpoint selects a classical group.
//
// The test logs one PQ-TLS line for each TLS connection, with the same keys
// as the tests of the other ClickHouse clients. No message of the test names
// the host, the user, the password, a URL, the IP address of a connection or
// another name with a dot (a certificate name, an IPv4 address), and a server
// error shows only its code.
func TestTLSKeyExchange(t *testing.T) {
	if !envFlag(t, envTLSKeyExchange) {
		t.Skipf("set %s=1 to check the TLS handshake with the remote server", envTLSKeyExchange)
	}
	r, ok := e2e.GetRemote(t)
	if !ok || r.TLS == nil {
		t.Fatalf("%s needs a remote server with TLS (%s and %s=true)",
			envTLSKeyExchange, e2e.EnvHost, e2e.EnvTLS)
	}
	host, _, err := net.SplitHostPort(r.Address)
	require.NoError(t, err)
	describe := func(e error) string {
		return describeConnectionError(e, host, r.User, r.Password)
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
	// The recorder changes no other field of the configuration, for example
	// no group list, TLS version or session cache.
	uninstrumented := exportedFields(r.TLS)
	uninstrumented["VerifyConnection"] = exportedFields(tlsConfig)["VerifyConnection"]
	requireSameFields(t, uninstrumented, tlsConfig, "the TLS configuration with the recorder of the test", "than the one of the remote server")
	opt := Options{
		Address:     r.Address,
		User:        r.User,
		Password:    r.Password,
		TLS:         tlsConfig,
		DialTimeout: e2e.RemoteDialTimeout,
		ReadTimeout: e2e.RemoteReadTimeout,
	}

	// Before the dial to the remote server: the offer of a plain crypto/tls
	// client with the TLS configuration of the remote server, from a local
	// listener, must agree with goHybridSupport, and Dial must send the same
	// ClientHello with the same options and the host name of the remote
	// server, with its default dialer and with a dialer of the user, because
	// Dial could change the offer only for some server names, addresses,
	// dialers or options. The local listener stops each handshake before the
	// certificate, so VerifyConnection records nothing, and Dial sends no
	// password.
	localHost := host
	if net.ParseIP(host) != nil {
		// The listener is on 127.0.0.1.
		localHost = ""
	}
	reference := recordClientHellos(t, plainDial(r.TLS, localHost))
	if len(reference) != 1 {
		t.Fatalf("a plain crypto/tls client made %d connections, want 1", len(reference))
	}
	startEnv, startSet := os.LookupEnv("GODEBUG")
	configFields := exportedFields(tlsConfig)
	// requireOffer also runs after the dial to the remote server, because Dial
	// could change the TLS configuration of the caller or GODEBUG after a
	// handshake.
	requireOffer := func(when string) {
		t.Helper()
		mu.Lock()
		before := len(states)
		mu.Unlock()
		offered := recordClientHellosWindow(t, stopWithAlert, lateConnectionWindow, func(ctx context.Context, addr string) {
			dialLocal(t, ctx, opt, addr, localHost, false)
			dialLocal(t, ctx, opt, addr, localHost, true)
		})
		requireSameClientHellos(t, []clientHello{reference[0], reference[0]}, offered,
			"ClientHellos of Dial with the options of the remote server, with the default dialer and with a dialer of the user, %s", when)
		requireGODEBUG(t, startEnv, startSet, when)
		requireStartGODEBUG(t, r.TLS, localHost, reference)
		requireSameTLSConfig(t, configFields, tlsConfig, when)
		mu.Lock()
		defer mu.Unlock()
		if n := len(states) - before; n != 0 {
			t.Fatalf("the local dial %s made %d TLS handshakes, want 0", when, n)
		}
	}
	requireOffer("before the dial")
	// The test checks the default key exchange groups of crypto/tls, so a
	// TLS configuration of the remote with a group list of its own fails.
	require.Empty(t, r.TLS.CurvePreferences, "key exchange groups of the TLS configuration of the remote server")
	requireDefaultGroups(t, reference[0])

	// The test needs no database, so it dials the server itself instead of
	// with Conn: an error of Conn can name the host. The deadline also
	// covers a TLS handshake that stalls. Dial gets the same options and the
	// same TLS configuration as in the local dial.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, dialErr := Dial(ctx, opt)
	var pingErr error
	if dialErr == nil {
		t.Cleanup(func() {
			if closeErr := client.Close(); closeErr != nil {
				t.Errorf("close: %s", describe(closeErr))
			}
		})
		pingErr = client.Ping(ctx)
		// The count below also sees a connection that the client starts in the
		// background after the ping.
		time.Sleep(lateConnectionWindow)
	}

	// Log the handshakes also when the dial or the ping fails after them.
	mu.Lock()
	handshakes := slices.Clone(states)
	mu.Unlock()
	// strict=1: the hybrid check is always on.
	goRelease := runtime.Version()
	for _, state := range handshakes {
		t.Logf("PQ-TLS protocol=native tls=%s group=%s hybrid_support=%s stack=Go %s crypto/tls cloud=%s strict=1",
			tlsVersionName(state.Version),
			keyExchangeGroupName(state.CurveID),
			hybridSupport(goRelease),
			strings.TrimPrefix(goRelease, "go"),
			cloudProviderRegion(host),
		)
	}
	requireOffer("after the dial")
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
	if err := checkKeyExchange(goRelease, conn.ConnectionState()); err != nil {
		t.Fatal(err)
	}
}

// checkKeyExchange checks the TLS handshake of a connection with the Go
// release goRelease: TLS 1.3, and a hybrid key exchange when goHybridSupport
// says "yes", or a classical one when it says "no". A Go release that the
// table cannot place fails.
func checkKeyExchange(goRelease string, state tls.ConnectionState) error {
	if state.Version != tls.VersionTLS13 {
		return errors.Errorf("TLS version is %s, want TLSv1.3", tlsVersionName(state.Version))
	}
	if state.CurveID == 0 {
		return errors.New("the TLS 1.3 handshake has no key exchange group")
	}
	group := keyExchangeGroupName(state.CurveID)
	isHybrid := slices.Contains(hybridKeyExchanges, state.CurveID)
	switch support := hybridSupport(goRelease); {
	case support == unknownGoRelease:
		return errors.Errorf("key exchange group is %s, but %s", group, unknownGoReleaseText(goRelease))
	case support == "yes" && !isHybrid:
		return errors.Errorf("key exchange group is %s, want a hybrid post-quantum group such as X25519MLKEM768", group)
	case support != "yes" && isHybrid:
		return errors.Errorf("key exchange group is %s with hybrid_support=%s: update goHybridSupport", group, support)
	}
	return nil
}

// unknownGoReleaseText says that goHybridSupport cannot place a Go release.
func unknownGoReleaseText(goRelease string) string {
	return fmt.Sprintf("goHybridSupport cannot place the Go release %q: run the TLS tests with a Go release, and add a row for a new one", goRelease)
}

// requireSameClientHellos checks that two lists of ClientHellos are equal.
// The message of a failure shows the lists with no server name, because the
// server name can be the host of the remote server.
func requireSameClientHellos(t *testing.T, want, got []clientHello, msg string, args ...any) {
	t.Helper()
	if reflect.DeepEqual(want, got) {
		return
	}
	redact := func(hellos []clientHello) []clientHello {
		hellos = slices.Clone(hellos)
		for i := range hellos {
			if hellos[i].ServerName != "" {
				hellos[i].ServerName = "<redacted>"
			}
		}
		return hellos
	}
	sameNames := len(want) == len(got)
	for i := 0; sameNames && i < len(want); i++ {
		sameNames = want[i].ServerName == got[i].ServerName
	}
	t.Fatalf("%s: got %+v, want %+v (the same server names: %t)",
		fmt.Sprintf(msg, args...), redact(got), redact(want), sameNames)
}

// TestTLSOfferedGroups checks that the ClientHello of Dial has the server
// name, the ALPN protocols, the key exchange groups, the key shares, the
// cipher suites, the signature schemes and the TLS versions of its TLS
// configuration, as a plain crypto/tls client with that configuration does:
// the defaults of crypto/tls, with the hybrid group X25519MLKEM768 and X25519
// (requireDefaultGroups), the lists, the ALPN protocols, the cipher suites,
// the server name and the TLS versions that the user sets or leaves at zero, a
// ClickHouse Cloud host name in the address, the default dialer and a dialer
// of the user, and the GODEBUG settings of the user, also when they change
// after a dial. Dial must make one TLS connection, also when the server stops
// the handshake after the ClientHello in any way of helloStops, and no other
// connection, also not later in the background, and it must not change the
// TLS configuration that it gets. The negotiated group of TestTLSKeyExchange
// cannot show what the client offers.
// The test needs no server: a local listener records the ClientHello of each
// TLS connection and stops the handshake.
func TestTLSOfferedGroups(t *testing.T) {
	// The new processes of UserGODEBUG check the GODEBUG settings only.
	stops := helloStops
	if os.Getenv(envOfferedGroupsChild) != "" {
		stops = []helloStop{stopWithAlert}
	}
	cases := []struct {
		name string
		// host is the host name that Dial gets, with the port of the listener:
		// a resolver of the test gives 127.0.0.1 for it. "" is localhost.
		host   string
		config *tls.Config
	}{
		{"Default", "", &tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS12}},
		// A ClickHouse Cloud host name as the server name and in the address:
		// TestTLSKeyExchange fails with a classical Cloud endpoint, so a change
		// of the offer only for such names must fail here too.
		{"CloudHost", cloudHostExample, &tls.Config{ServerName: cloudHostExample, MinVersion: tls.VersionTLS12}},
		{"User", "", &tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.CurveP256, tls.X25519MLKEM768}}},
		{"UserThree", "", &tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.CurveP256, tls.X25519, tls.X25519MLKEM768}}},
		{"UserClassical", "", &tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.CurveP256}}},
		{"TLS13", "", &tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS13}},
		{"TLS12", "", &tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}},
		// ALPN protocols of the user, also with TLS 1.2 cipher suites.
		{"UserProtocols", "", &tls.Config{ServerName: "localhost", NextProtos: []string{"clickhouse"}}},
		{"UserProtocolsAndSuites", "", &tls.Config{
			ServerName:   "localhost",
			MaxVersion:   tls.VersionTLS12,
			NextProtos:   []string{"clickhouse"},
			CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
		}},
		// Settings of the user that are not the defaults: a session cache (it
		// adds the session ticket extensions to the ClientHello) and
		// renegotiation (it changes no ClientHello), so that a client that
		// resets them in the configuration of the caller fails. A client that
		// resets renegotiation only in a copy passes: no test server
		// renegotiates.
		{"UserSessionCache", "", &tls.Config{
			ServerName:         "localhost",
			ClientSessionCache: tls.NewLRUClientSessionCache(4),
			Renegotiation:      tls.RenegotiateOnceAsClient,
		}},
		// A server name that is not the host of the address, as for a dial
		// to another name of the server.
		{"OtherServerName", "", &tls.Config{ServerName: "service.example"}},
		// With no server name, the dialer takes it from the address.
		{"ZeroConfig", "", &tls.Config{}},
		{"ZeroConfigCloudHost", cloudHostExample, &tls.Config{}},
		{"UserClassicalNoServerName", "", &tls.Config{CurvePreferences: []tls.CurveID{tls.CurveP256}}},
	}
	// Dial makes its TLS connections with a *net.Dialer from its options, or
	// with a *net.Dialer of the user. The cases with a host name, the default
	// case and the cases with lists, ALPN protocols and cipher suites of the
	// user also run with a dialer of the user, so that a change of Dial that
	// applies only to one of the two fails.
	type offerCase struct {
		name       string
		host       string
		config     *tls.Config
		userDialer bool
	}
	var all []offerCase
	for _, tt := range cases {
		all = append(all, offerCase{tt.name, tt.host, tt.config, false})
		if tt.host != "" || slices.Contains([]string{"Default", "User", "UserProtocolsAndSuites"}, tt.name) {
			all = append(all, offerCase{tt.name + "UserDialer", tt.host, tt.config, true})
		}
	}
	// The cases with the default groups and TLS versions of crypto/tls, which
	// requireDefaultGroups checks.
	var defaultCases []string
	for _, tt := range all {
		if tt.config.CurvePreferences == nil && tt.config.MaxVersion == 0 {
			defaultCases = append(defaultCases, t.Name()+"/"+tt.name)
		}
	}
	for _, tt := range all {
		t.Run(tt.name, func(t *testing.T) {
			config := tt.config
			fields := exportedFields(config)
			want := recordClientHellos(t, plainDial(config, tt.host))
			require.Len(t, want, 1, "connections of a plain crypto/tls client")
			var got []clientHello
			for _, stop := range stops {
				timeout := 10 * time.Second
				if stop == stopWithStall {
					// Dial gives up on the stalled handshake after this time.
					timeout = 500 * time.Millisecond
				}
				// The listener also waits for a connection that Dial starts later,
				// in the background: with each stop for the cases Default and
				// CloudHost (the default dialer and groups), and with one stop for
				// the other cases, also their twins with a dialer of the user.
				var window time.Duration
				if os.Getenv(envOfferedGroupsChild) == "" && (stop == stopWithAlert || tt.name == "Default" || tt.name == "CloudHost") {
					window = lateConnectionWindow
				}
				hellos := recordClientHellosWindow(t, stop, window, localDial(t, config, tt.host, timeout, tt.userDialer))
				requireSameClientHellos(t, want, hellos, "ClientHellos of the connections of Dial when the listener stops with %s", stop)
				if stop == stopWithAlert {
					got = hellos
				}
			}
			requireSameTLSConfig(t, fields, config, "after the dials")
			switch {
			case slices.Contains(defaultCases, t.Name()):
				requireDefaultGroups(t, got[0])
			case want[0].NoClientHello:
				// GODEBUG settings of the user, such as tlskex=pq, can allow no
				// group of the list: crypto/tls then sends no ClientHello.
				t.Logf("crypto/tls sends no ClientHello for %v", config.CurvePreferences)
			}
			if slices.Contains(want[0].SupportedVersions, tls.VersionTLS13) {
				require.NotEmpty(t, want[0].KeyShares)
			}
			requireStartGODEBUG(t, config, tt.host, want)
		})
	}
	// GODEBUG settings that the user changes after Dial ran in the process:
	// Dial must follow them, as a plain crypto/tls client does. A client that
	// reads GODEBUG once, at its first dial, fails. The settings change the
	// groups, the cipher suites and the signature schemes.
	t.Run("GODEBUGAfterDial", func(t *testing.T) {
		if os.Getenv(envOfferedGroupsChild) != "" {
			t.Skip("in the new process")
		}
		config := &tls.Config{ServerName: "localhost"}
		before := recordClientHellos(t, plainDial(config, ""))
		requireSameClientHellos(t, before, recordClientHellos(t, localDial(t, config, "", 10*time.Second, false)),
			"ClientHellos of Dial before the change of GODEBUG")
		mlkem := "0"
		if godebugValue(godebugSettings(), "tlsmlkem") == "0" {
			mlkem = "1"
		}
		changed := strings.TrimPrefix(os.Getenv("GODEBUG")+",tlsmlkem="+mlkem+",tlsrsakex=1,tlssha1=1", ",")
		t.Setenv("GODEBUG", changed)
		after := recordClientHellos(t, plainDial(config, ""))
		require.False(t, reflect.DeepEqual(before, after), "the change of GODEBUG changes no ClientHello of a plain crypto/tls client")
		requireSameClientHellos(t, after, recordClientHellos(t, localDial(t, config, "", 10*time.Second, false)),
			"ClientHellos of Dial after the change of GODEBUG")
		requireGODEBUG(t, changed, true, "after Dial with the changed GODEBUG")
		// A dial that completes the TLS and the native handshake, and Close
		// (dialTLSServer), keep the GODEBUG value of the user: a client that
		// sets GODEBUG back to its value at the start of the process, for
		// example at Close, fails.
		if after[0].NoClientHello || !slices.Contains(after[0].SupportedVersions, tls.VersionTLS13) {
			t.Logf("skip the dial with a handshake: crypto/tls offers no TLS 1.3 group")
			return
		}
		cert, roots := localTLSCertificate(t, "localhost")
		ln, err := dialTLSServer(t, cert, after[0].SupportedCurves[0], tls.VersionTLS13, func(ctx context.Context, addr string) (*Client, error) {
			return Dial(ctx, Options{Address: addr, TLS: &tls.Config{ServerName: "localhost", RootCAs: roots}, DialTimeout: 10 * time.Second})
		})
		require.NoError(t, ln.Close())
		require.NoError(t, err, "Dial with %s", after[0].SupportedCurves[0])
		requireGODEBUG(t, changed, true, "after a dial and Close with the changed GODEBUG")
	})
	// The test runs again in new processes of the test binary, each with a
	// GODEBUG variable at its start: no variable, an empty one, and settings of
	// a user that change the default groups. Then requireStartGODEBUG and
	// requireDefaultGroups check them. Each process runs twice: with
	// /proc/self/environ where the system has it, and with envStartGODEBUG
	// only, as on a system with no /proc/self/environ. With tlsmlkem=0, each
	// case with the default groups must fail with the message of
	// requireDefaultGroups that names GODEBUG, and no other case may fail.
	t.Run("UserGODEBUG", func(t *testing.T) {
		if os.Getenv(envOfferedGroupsChild) != "" {
			t.Skip("in the new process")
		}
		// The new processes keep the FIPS 140-3 mode that GODEBUG gives this
		// process. A process with no GODEBUG settings then cannot run.
		fips := godebugValue(os.Getenv("GODEBUG"), "fips140")
		// tlskex=pq allows only the hybrid groups (Go 1.26.12 and later).
		for _, start := range []struct {
			godebug string
			set     bool
			// wantFailure is a part of the message of the failure of each case
			// with the default groups, or "" when the process must pass.
			wantFailure string
		}{
			{"", false, ""},
			{"", true, ""},
			{"tlsmlkem=0", true, "a GODEBUG setting turns the hybrid groups off"},
			{"tlssecpmlkem=0", true, ""},
			{"tlskex=pq", true, ""},
		} {
			godebug := start.godebug
			if fips != "" {
				if godebug == "" {
					t.Logf("skip GODEBUG %q (set: %t): GODEBUG sets fips140=%s", godebug, start.set, fips)
					continue
				}
				godebug = "fips140=" + fips + "," + godebug
			}
			for _, ignoreProc := range []bool{false, true} {
				env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
					for _, name := range []string{"GODEBUG", envStartGODEBUG, envOfferedGroupsChild, envIgnoreProcEnviron} {
						if strings.HasPrefix(entry, name+"=") {
							return true
						}
					}
					return false
				})
				env = append(env, envOfferedGroupsChild+"=1")
				if start.set {
					env = append(env, "GODEBUG="+godebug, envStartGODEBUG+"=set:"+godebug)
				} else {
					env = append(env, envStartGODEBUG+"=unset")
				}
				if ignoreProc {
					env = append(env, envIgnoreProcEnviron+"=1")
				}
				cmd := testBinary(t, "-test.run=^TestTLSOfferedGroups$", "-test.count=1", "-test.v")
				cmd.Env = env
				out, err := cmd.CombinedOutput()
				desc := fmt.Sprintf("GODEBUG %q (set: %t, ignore /proc: %t)", godebug, start.set, ignoreProc)
				if start.wantFailure == "" {
					require.NoError(t, err, "%s:\n%s", desc, out)
					require.Contains(t, string(out), "--- PASS: TestTLSOfferedGroups/Default (", desc)
					continue
				}
				require.Error(t, err, "%s:\n%s", desc, out)
				failures := regexp.MustCompile(`(?m)^ *--- FAIL: (\S+) `).FindAllStringSubmatch(string(out), -1)
				var failed []string
				for _, f := range failures {
					failed = append(failed, f[1])
				}
				require.Equal(t, append([]string{"TestTLSOfferedGroups"}, defaultCases...), failed, "%s:\n%s", desc, out)
				require.Equal(t, len(defaultCases), strings.Count(string(out), start.wantFailure), "%s:\n%s", desc, out)
			}
		}
	})
}

// TestTLSSelectedGroups checks that Dial goes on with the TLS connection for
// each key exchange group and TLS version that a server can select from the
// offer of crypto/tls, with its defaults and with a group list of the user:
// each group of the offer with TLS 1.3 (a group with no key share after a
// HelloRetryRequest), and each classical group of the offer with TLS 1.2. A
// local TLS server completes the handshake with one group and answers the
// native handshake and a ping as a ClickHouse server does (serveNativePing):
// Dial and Ping must then pass. TestTLSOfferedGroups stops each handshake
// after the ClientHello, so it cannot show a client that drops a connection
// after the handshake. The dials go to localhost, and to a ClickHouse Cloud
// host name with the TLS configuration of the remote server of
// TestTLSKeyExchange, with the default dialer and with a dialer of the user.
// The dials of each target get one TLS configuration, as the connections of
// chpool do, and the clients stay open until the end of the test. After the
// dials, the configuration must have the fields that it had before, Dial must
// still send the ClientHello of a plain crypto/tls client from before the
// dials, GODEBUG must be unchanged, and a server with a certificate that the
// configuration does not trust must fail the dial: Dial could change the
// configuration or GODEBUG after a handshake, for example to the group that
// the server selected. Each dial must call the verify callbacks of the
// configuration once, and Dial must fail with the error of a callback that
// rejects the server, and on a certificate that it does not trust, with each
// selection. The listener of each dial stays open until the end of its
// target: after the last dial, the test waits for a connection that the
// client starts later, after any of the dials. With a dialer of the user,
// Dial must send no query to the default resolver. The callbacks must get
// what they get from a plain crypto/tls client, and each one is called once
// in a dial, up to the one that rejects. A configuration that
// crypto/tls sends no ClientHello for (GODEBUG settings of the user can allow
// no group of a list) is skipped, after a check that Dial fails and sends no
// byte; the test fails when it skips every target. The test needs no
// ClickHouse server.
func TestTLSSelectedGroups(t *testing.T) {
	cert, roots := localTLSCertificate(t, "localhost", cloudHostExample)
	untrusted, _ := localTLSCertificate(t, "localhost", cloudHostExample)
	// A certificate that the configurations trust, for another host name.
	otherHost, _ := localTLSCertificate(t, "other.example")
	roots.AddCert(otherHost.Leaf)
	startEnv, startSet := os.LookupEnv("GODEBUG")
	if os.Getenv(envSelectedGroupsChild) != "" {
		if hello, _ := plainClientHello(t, &tls.Config{ServerName: "localhost", CurvePreferences: []tls.CurveID{tls.CurveP256}}); hello == nil {
			t.Log(noP256GroupMessage)
		}
	}
	targets := []struct {
		name       string
		host       string
		config     *tls.Config
		userDialer bool
	}{
		{"Localhost", "", &tls.Config{ServerName: "localhost", RootCAs: roots}, false},
		{"CloudHost", cloudHostExample, &tls.Config{ServerName: cloudHostExample, MinVersion: tls.VersionTLS12, RootCAs: roots}, false},
		{"CloudHostUserDialer", cloudHostExample, &tls.Config{ServerName: cloudHostExample, MinVersion: tls.VersionTLS12, RootCAs: roots}, true},
		// A list of the user: a client that keeps only the group of a
		// handshake fails the next selection.
		{"UserList", "", &tls.Config{ServerName: "localhost", RootCAs: roots, CurvePreferences: []tls.CurveID{tls.CurveP256, tls.X25519MLKEM768, tls.X25519}}, false},
		// Only 256-bit classical groups: GODEBUG tlskex=no256ecc allows none of
		// them (UserGODEBUG).
		{"UserList256", "", &tls.Config{ServerName: "localhost", RootCAs: roots, CurvePreferences: []tls.CurveID{tls.CurveP256, tls.X25519}}, false},
		{"CloudHostUserListUserDialer", cloudHostExample, &tls.Config{ServerName: cloudHostExample, MinVersion: tls.VersionTLS12, RootCAs: roots, CurvePreferences: []tls.CurveID{tls.CurveP256, tls.X25519MLKEM768, tls.X25519}}, true},
	}
	var clients []*Client
	// The targets that crypto/tls sends no ClientHello for: GODEBUG settings
	// of the user can allow no group at all. A -run pattern can select some
	// targets only, so the test fails only when it skips every target.
	var skipped atomic.Int32
	t.Cleanup(func() {
		if !t.Failed() && skipped.Load() == int32(len(targets)) {
			t.Error("every target was skipped: crypto/tls sends no ClientHello for any TLS configuration of the test")
		}
	})
	t.Cleanup(func() {
		for _, client := range clients {
			_ = client.Close()
		}
	})
	for _, target := range targets {
		// The dials of a target with a dialer of the user get one *net.Dialer,
		// which must keep its fields. It has no timeout (the context of each
		// dial has one), so that a client that sets a timeout, also only when
		// there is none, changes a field.
		var userDialer *net.Dialer
		if target.userDialer {
			userDialer = &net.Dialer{Resolver: loopbackResolver()}
		}
		dial := func(ctx context.Context, addr string) (*Client, error) {
			opt := Options{Address: addr, TLS: target.config, DialTimeout: 10 * time.Second}
			if target.host != "" {
				opt.Address = loopbackAddress(addr, target.host)
			}
			if userDialer != nil {
				opt.Dialer = userDialer
			}
			var (
				client *Client
				err    error
			)
			withLoopbackResolver(target.host != "" && !target.userDialer, func() {
				client, err = Dial(ctx, opt)
			})
			return client, err
		}
		t.Run(target.name, func(t *testing.T) {
			// The groups and TLS versions come from what a plain crypto/tls
			// client offers with the configuration, before the test adds its
			// verify callbacks: GODEBUG settings, such as tlskex=pq, can remove
			// groups and TLS 1.2. Dial, with the callbacks, must send the same
			// ClientHello (after the dials).
			uninstrumented := exportedFields(target.config)
			plain := recordClientHellos(t, plainDial(target.config, target.host))
			require.Len(t, plain, 1)
			var dialerFields map[string]any
			if userDialer != nil {
				dialerFields = exportedFields(userDialer)
			}
			var targetClients []*Client
			// Each dial must call the verify callbacks of the configuration once:
			// a client that drops them, for example in a copy of the
			// configuration, fails. With reject set to a callback, that callback
			// rejects the server: a client that calls the callbacks but drops
			// their error fails too.
			// The callbacks also record what they got, so that a client that
			// calls them with other values (for example with no verified
			// chains, after a verification of its own) fails.
			var verifyPeer, verifyConnection atomic.Int32
			var reject atomic.Value // the verifyCallback that rejects the server
			reject.Store(rejectNone)
			var (
				argsMu sync.Mutex
				args   verifyArgs
			)
			target.config.VerifyPeerCertificate = func(rawCerts [][]byte, chains [][]*x509.Certificate) error {
				verifyPeer.Add(1)
				argsMu.Lock()
				args.RawCerts = len(rawCerts)
				args.RawLeaf = len(rawCerts) > 0 && bytes.Equal(rawCerts[0], cert.Certificate[0])
				args.VerifiedChains = len(chains)
				args.ChainLeaf = len(chains) > 0 && len(chains[0]) > 0 && chains[0][0].Equal(cert.Leaf)
				argsMu.Unlock()
				if reject.Load() == rejectPeerCertificate {
					return errVerifyPeerCertificate
				}
				return nil
			}
			target.config.VerifyConnection = func(state tls.ConnectionState) error {
				verifyConnection.Add(1)
				argsMu.Lock()
				args.Version = state.Version
				args.Group = state.CurveID
				args.ServerName = state.ServerName
				args.StateChains = len(state.VerifiedChains)
				args.StateLeaf = len(state.PeerCertificates) == 1 && state.PeerCertificates[0].Equal(cert.Leaf)
				args.HandshakeComplete = state.HandshakeComplete
				argsMu.Unlock()
				if reject.Load() == rejectConnection {
					return errVerifyConnection
				}
				return nil
			}
			// The listener of each dial stays open until the end of the target,
			// so that a connection that the client starts later, after any dial,
			// waits in its queue.
			type dialListener struct {
				dial string
				ln   net.Listener
			}
			var listeners []dialListener
			defer func() {
				for _, l := range listeners {
					_ = l.ln.Close()
				}
			}()
			// The callbacks change no other field of the configuration.
			fields := exportedFields(target.config)
			for _, name := range []string{"VerifyPeerCertificate", "VerifyConnection"} {
				uninstrumented[name] = fields[name]
			}
			requireSameFields(t, uninstrumented, target.config, "the TLS configuration with the verify callbacks of the test", "than without them")
			if plain[0].NoClientHello {
				// GODEBUG settings of the user, such as tlskex=no256ecc with
				// tlsmlkem=0, can allow no group of the configuration: crypto/tls
				// then sends no ClientHello. Dial must make the same connections
				// as the plain client (a second connection, with TLS or without,
				// fails), fail, and send no byte: a client that goes on without
				// TLS on the same connection fails too.
				requireSameClientHellos(t, plain,
					recordClientHellosWindow(t, stopWithAlert, lateConnectionWindow, localDial(t, target.config, target.host, 10*time.Second, target.userDialer)),
					"ClientHellos of Dial with a configuration that crypto/tls sends no ClientHello for")
				requireDialSendsNothing(t, dial)
				skipped.Add(1)
				t.Skipf("crypto/tls sends no ClientHello for %v", target.config.CurvePreferences)
			}
			require.NotEmpty(t, plain[0].SupportedCurves, "key exchange groups of a plain crypto/tls client")
			type selection struct {
				name    string
				group   tls.CurveID
				version uint16
			}
			var selections []selection
			for _, group := range plain[0].SupportedCurves {
				selections = append(selections, selection{group.String(), group, tls.VersionTLS13})
			}
			// TLS 1.2 has no hybrid groups.
			if slices.Contains(plain[0].SupportedVersions, tls.VersionTLS12) {
				for _, group := range plain[0].SupportedCurves {
					if !slices.Contains(hybridKeyExchanges, group) {
						selections = append(selections, selection{"TLS12_" + group.String(), group, tls.VersionTLS12})
					}
				}
			} else {
				t.Logf("crypto/tls does not offer TLS 1.2")
			}
			// While the dials run and the test waits for late connections, the
			// default resolver of a Cloud host target is not the one of the
			// system. With the default dialer, it gives 127.0.0.1 for each host
			// name, so that a connection that Dial starts later by the host name
			// reaches the listener of its dial. With a dialer of the user, it
			// fails each query and counts it: Dial must resolve the name with
			// that dialer, also for a connection that it starts later.
			var defaultQueries atomic.Int32
			resolver := net.DefaultResolver
			switch {
			case target.host != "" && target.userDialer:
				resolver = countingResolver(&defaultQueries)
			case target.host != "":
				resolver = loopbackResolver()
			}
			withResolver(resolver, func() {
				for _, tt := range selections {
					t.Run(tt.name, func(t *testing.T) {
						ln, err := net.Listen("tcp", "127.0.0.1:0")
						require.NoError(t, err)
						listeners = append(listeners, dialListener{"the selection " + tt.name, ln})
						type result struct {
							state tls.ConnectionState
							err   error
						}
						done := make(chan result, 1)
						go func() {
							conn, err := ln.Accept()
							if err != nil {
								done <- result{err: err}
								return
							}
							defer func() { _ = conn.Close() }()
							_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
							server := tls.Server(conn, &tls.Config{
								Certificates:     []tls.Certificate{cert},
								CurvePreferences: []tls.CurveID{tt.group},
								MinVersion:       tt.version,
								MaxVersion:       tt.version,
							})
							if err := server.Handshake(); err != nil {
								done <- result{err: errors.Wrap(err, "TLS handshake")}
								return
							}
							done <- result{state: server.ConnectionState(), err: serveNativePing(server)}
						}()
						ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						defer cancel()
						// What the callbacks get from a plain crypto/tls client with
						// the configuration, with this group and TLS version (with
						// TLS 1.2, crypto/tls checks the certificate before the key
						// exchange).
						argsMu.Lock()
						args = verifyArgs{}
						argsMu.Unlock()
						plainTLSHandshake(t, cert, tt.group, tt.version, target.config, target.host)
						argsMu.Lock()
						want := args
						args = verifyArgs{}
						argsMu.Unlock()
						require.True(t, want.RawLeaf && want.ChainLeaf && want.StateLeaf, "the verify callbacks in the handshake of a plain crypto/tls client")
						peerCalls, connectionCalls := verifyPeer.Load(), verifyConnection.Load()
						client, dialErr := dial(ctx, ln.Addr().String())
						var pingErr error
						if dialErr == nil {
							clients = append(clients, client)
							targetClients = append(targetClients, client)
							pingErr = client.Ping(ctx)
						} else {
							// A dial that fails before it connects: the server gets no
							// connection, and the error of Dial says why.
							_ = ln.Close()
						}
						var r result
						select {
						case r = <-done:
						case <-ctx.Done():
							t.Fatalf("the server got no connection (Dial: %v)", dialErr)
						}
						require.NoError(t, dialErr, "Dial with %s and %s (server: %v)", tt.group, tlsVersionName(tt.version), r.err)
						require.NoError(t, pingErr, "Ping with %s and %s (server: %v)", tt.group, tlsVersionName(tt.version), r.err)
						require.NoError(t, r.err, "server")
						require.Equal(t, tt.group, r.state.CurveID, "key exchange group")
						require.Equal(t, tt.version, r.state.Version, "TLS version")
						require.Equal(t, []int32{1, 1}, []int32{verifyPeer.Load() - peerCalls, verifyConnection.Load() - connectionCalls},
							"calls of VerifyPeerCertificate and VerifyConnection of the TLS configuration in the dial")
						argsMu.Lock()
						got := args
						argsMu.Unlock()
						require.Equal(t, want, got, "what the verify callbacks of the TLS configuration got in the dial, and from a plain crypto/tls client")
						// What TestTLSKeyExchange reads: the group in VerifyConnection,
						// which it logs (TLS 1.2 has the group only after the
						// certificate), and the state of the connection of the client,
						// which it checks.
						if tt.version == tls.VersionTLS13 {
							require.Equal(t, tt.group, got.Group, "key exchange group in VerifyConnection")
						}
						conn, ok := client.conn.(*tls.Conn)
						require.True(t, ok, "connection is %T, want *tls.Conn", client.conn)
						state := conn.ConnectionState()
						require.Equal(t, []any{tt.version, tt.group}, []any{state.Version, state.CurveID},
							"TLS version and key exchange group of the connection of the client")
						// With the group and the TLS version of this selection, Dial
						// must fail with the error of a verify callback that rejects
						// the server, and on a certificate that the configuration does
						// not trust. The server answers the native handshake and a
						// ping, so that a client that drops the error connects.
						// Each callback is called once, up to the one that rejects:
						// a client that calls a callback again, for example in a
						// second try, fails.
						for _, rc := range []struct {
							callback verifyCallback
							want     error
							calls    []int32
						}{
							{rejectPeerCertificate, errVerifyPeerCertificate, []int32{1, 0}},
							{rejectConnection, errVerifyConnection, []int32{1, 1}},
						} {
							reject.Store(rc.callback)
							rejectPeerCalls, rejectConnectionCalls := verifyPeer.Load(), verifyConnection.Load()
							rejectLn, rejectErr := dialTLSServer(t, cert, tt.group, tt.version, dial)
							reject.Store(rejectNone)
							require.Equal(t, rc.calls, []int32{verifyPeer.Load() - rejectPeerCalls, verifyConnection.Load() - rejectConnectionCalls},
								"calls of VerifyPeerCertificate and VerifyConnection in the dial with a %s callback that rejects the server", rc.callback)
							listeners = append(listeners, dialListener{"the selection " + tt.name + " with a " + string(rc.callback) + " callback that rejects the server", rejectLn})
							require.ErrorIs(t, rejectErr, rc.want, "Dial with %s and %s and a %s callback that rejects the server",
								tt.group, tlsVersionName(tt.version), rc.callback)
						}
						// A certificate that the configuration does not trust, and one
						// that it trusts for another host name: crypto/tls fails them
						// before it calls the callbacks. A client that verifies the
						// certificate on its own, for example with no host name, fails.
						for _, bad := range []struct {
							desc   string
							cert   tls.Certificate
							target any // the error in the CertificateVerificationError
						}{
							{"an untrusted certificate", untrusted, new(x509.UnknownAuthorityError)},
							{"a trusted certificate for another host name", otherHost, new(x509.HostnameError)},
						} {
							badPeerCalls, badConnectionCalls := verifyPeer.Load(), verifyConnection.Load()
							badLn, badErr := dialTLSServer(t, bad.cert, tt.group, tt.version, dial)
							require.Equal(t, []int32{0, 0}, []int32{verifyPeer.Load() - badPeerCalls, verifyConnection.Load() - badConnectionCalls},
								"calls of VerifyPeerCertificate and VerifyConnection in the dial to %s", bad.desc)
							listeners = append(listeners, dialListener{"the selection " + tt.name + " with " + bad.desc, badLn})
							var verifyErr *tls.CertificateVerificationError
							require.ErrorAs(t, badErr, &verifyErr, "Dial with %s and %s to a server with %s", tt.group, tlsVersionName(tt.version), bad.desc)
							require.ErrorAs(t, badErr, bad.target, "Dial with %s and %s to a server with %s", tt.group, tlsVersionName(tt.version), bad.desc)
						}
					})
				}
				// A connection that the client starts later, after any dial (for
				// example only after a classical TLS 1.3 handshake, or again after
				// a rejected certificate), waits in the queue of the listener of
				// that dial: each dial had at least lateConnectionWindow since it
				// ended.
				time.Sleep(lateConnectionWindow)
			})
			require.Zero(t, defaultQueries.Load(), "queries to the default resolver while Dial has a dialer of the user")
			for _, l := range listeners {
				err := l.ln.(*net.TCPListener).SetDeadline(time.Now().Add(10 * time.Millisecond))
				if errors.Is(err, net.ErrClosed) {
					continue // the listener of a dial that failed before it connected
				}
				require.NoError(t, err)
				if late, err := l.ln.Accept(); err == nil {
					_ = late.Close()
					t.Fatalf("the client made another connection after %s", l.dial)
				}
			}
			// The dials kept the TLS configuration that they got and GODEBUG,
			// also while their clients are open.
			requireSameTLSConfig(t, fields, target.config, "after the dials")
			if userDialer != nil {
				requireSameFields(t, dialerFields, userDialer, "the *net.Dialer of the user", "after the dials")
			}
			requireGODEBUG(t, startEnv, startSet, "after the dials")
			requireSameClientHellos(t, plain,
				recordClientHellos(t, plainDial(target.config, target.host)),
				"ClientHellos of a plain crypto/tls client after the dials")
			requireSameClientHellos(t, plain,
				recordClientHellos(t, localDial(t, target.config, target.host, 10*time.Second, target.userDialer)),
				"ClientHellos of Dial after the dials")
			requireStartGODEBUG(t, target.config, target.host, plain)
			// Close keeps them too.
			for _, client := range targetClients {
				require.NoError(t, client.Close())
			}
			requireSameTLSConfig(t, fields, target.config, "after Close")
			if userDialer != nil {
				requireSameFields(t, dialerFields, userDialer, "the *net.Dialer of the user", "after Close")
			}
			requireGODEBUG(t, startEnv, startSet, "after Close")
			requireStartGODEBUG(t, target.config, target.host, plain)
		})
	}
	// The skip of a configuration that crypto/tls sends no ClientHello for
	// runs only with GODEBUG settings that a process gets at its start. The
	// test runs again in a new process of the test binary with tlskex=no256ecc
	// and tlsmlkem=0, which allow no group of the 256-bit classical list of
	// UserList256 (and on Go 1.26.12 of the other user lists), and keep groups
	// for the other targets. Where crypto/tls knows tlskex (Go 1.26.12, 1.27.5
	// and later), the process must skip a target.
	t.Run("UserGODEBUG", func(t *testing.T) {
		if os.Getenv(envSelectedGroupsChild) != "" {
			t.Skip("in the new process")
		}
		godebug := "tlskex=no256ecc,tlsmlkem=0"
		if fips := godebugValue(os.Getenv("GODEBUG"), "fips140"); fips != "" {
			godebug = "fips140=" + fips + "," + godebug
		}
		env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
			for _, name := range []string{"GODEBUG", envStartGODEBUG, envOfferedGroupsChild, envIgnoreProcEnviron, envSelectedGroupsChild} {
				if strings.HasPrefix(entry, name+"=") {
					return true
				}
			}
			return false
		})
		cmd := testBinary(t, "-test.run=^TestTLSSelectedGroups$", "-test.count=1", "-test.v")
		cmd.Env = append(env, "GODEBUG="+godebug, envSelectedGroupsChild+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "GODEBUG %q:\n%s", godebug, out)
		require.Contains(t, string(out), "--- PASS: TestTLSSelectedGroups (", "GODEBUG %q", godebug)
		skipped := strings.Count(string(out), "crypto/tls sends no ClientHello for [")
		t.Logf("GODEBUG %q: %d targets skipped", godebug, skipped)
		if strings.Contains(string(out), noP256GroupMessage) {
			require.Positive(t, skipped, "targets that the new process skipped with GODEBUG %q:\n%s", godebug, out)
		} else {
			t.Logf("crypto/tls of %s does not know GODEBUG tlskex: the new process skips no target", runtime.Version())
		}
	})
}

// noP256GroupMessage is what the new process of
// TestTLSSelectedGroups/UserGODEBUG logs when its GODEBUG settings allow no
// group of the list [P-256].
const noP256GroupMessage = "the GODEBUG settings of this process allow no group of [CurveP256]"

// testBinary returns a command that runs the test binary again with args.
// Its -test.timeout comes before the deadline of the test (with more than
// about a second left), so that a new process that does not end gives its own
// message and its output. The context ends the process 5 seconds after that,
// if it is still running.
func testBinary(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	timeout := 5 * time.Minute
	if deadline, ok := t.Deadline(); ok {
		remaining := time.Until(deadline)
		timeout = max(remaining-min(remaining/10, 30*time.Second), time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+5*time.Second)
	t.Cleanup(cancel)
	return exec.CommandContext(ctx, os.Args[0], append(args, "-test.timeout="+timeout.String())...)
}

// verifyCallback names the verify callback of the TLS configuration that
// rejects the server in TestTLSSelectedGroups.
type verifyCallback string

const (
	rejectNone            verifyCallback = ""
	rejectPeerCertificate verifyCallback = "VerifyPeerCertificate"
	rejectConnection      verifyCallback = "VerifyConnection"
)

// The errors of the verify callbacks when they reject the server.
var (
	errVerifyPeerCertificate = errors.New("VerifyPeerCertificate of the test rejects the server")
	errVerifyConnection      = errors.New("VerifyConnection of the test rejects the server")
)

// verifyArgs is what the verify callbacks of the TLS configuration got in
// TestTLSSelectedGroups: the numbers of raw certificates and of verified
// chains, whether the first of each is the certificate of the server, and the
// TLS version, the key exchange group and the server name of the connection.
type verifyArgs struct {
	RawCerts       int
	RawLeaf        bool
	VerifiedChains int
	ChainLeaf      bool
	Version        uint16
	Group          tls.CurveID
	ServerName     string
	StateChains    int
	StateLeaf      bool
	// HandshakeComplete is false during the handshake.
	HandshakeComplete bool
}

// plainTLSHandshake makes a TLS handshake of a plain crypto/tls client with
// config with a local TLS server with cert that selects group and version.
// With a host name, the client dials that name, as plainDial does.
func plainTLSHandshake(t *testing.T, cert tls.Certificate, group tls.CurveID, tlsVersion uint16, config *tls.Config, host string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_ = tls.Server(conn, &tls.Config{
			Certificates:     []tls.Certificate{cert},
			CurvePreferences: []tls.CurveID{group},
			MinVersion:       tlsVersion,
			MaxVersion:       tlsVersion,
		}).Handshake()
	}()
	addr := ln.Addr().String()
	if host != "" {
		addr = loopbackAddress(addr, host)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var conn net.Conn
	withLoopbackResolver(host != "", func() {
		conn, err = (&tls.Dialer{Config: config.Clone()}).DialContext(ctx, "tcp", addr)
	})
	require.NoError(t, err, "handshake of a plain crypto/tls client with %s and %s", group, tlsVersionName(tlsVersion))
	_ = conn.Close()
}

// requireDialSendsNothing checks that dial to a local listener fails, and that
// the listener gets no byte: for a TLS configuration that crypto/tls sends no
// ClientHello for.
func requireDialSendsNothing(t *testing.T, dial func(ctx context.Context, addr string) (*Client, error)) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	read := make(chan int64, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			read <- 0 // no connection
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		n, _ := io.Copy(io.Discard, conn)
		read <- n
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, dialErr := dial(ctx, ln.Addr().String())
	if dialErr == nil {
		_ = client.Close()
	}
	// A connection that waits in the queue of the listener is taken now.
	require.NoError(t, ln.(*net.TCPListener).SetDeadline(time.Now().Add(100*time.Millisecond)))
	require.Error(t, dialErr, "Dial with a TLS configuration that crypto/tls sends no ClientHello for")
	require.Zero(t, <-read, "bytes that Dial sent with a TLS configuration that crypto/tls sends no ClientHello for")
}

// dialTLSServer calls dial to a local TLS server with cert that selects group
// and version, and answers the native handshake and a ping after the TLS
// handshake (serveNativePing). The server takes one connection. It closes the
// client and returns the error of the dial and the listener, which the caller
// closes: a second connection waits in the queue of the listener.
func dialTLSServer(t *testing.T, cert tls.Certificate, group tls.CurveID, tlsVersion uint16, dial func(ctx context.Context, addr string) (*Client, error)) (net.Listener, error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		server := tls.Server(conn, &tls.Config{
			Certificates:     []tls.Certificate{cert},
			CurvePreferences: []tls.CurveID{group},
			MinVersion:       tlsVersion,
			MaxVersion:       tlsVersion,
		})
		if server.Handshake() == nil {
			_ = serveNativePing(server)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := dial(ctx, ln.Addr().String())
	if err == nil {
		_ = client.Close()
	}
	return ln, err
}

// serveNativePing answers the native handshake and one ping of a client of
// Dial over conn, as a ClickHouse server does: it reads the hello of the
// client, sends the hello of a server, reads the ping and sends the pong.
// The server gives a protocol revision before the addendum, so that the
// client sends nothing else.
func serveNativePing(conn net.Conn) error {
	r := proto.NewReader(conn)
	readCode := func(want proto.ClientCode) error {
		code, err := r.UVarInt()
		if err != nil {
			return err
		}
		if proto.ClientCode(code) != want {
			return errors.Errorf("client code %d, want %s", code, want)
		}
		return nil
	}
	if err := readCode(proto.ClientCodeHello); err != nil {
		return errors.Wrap(err, "client hello")
	}
	var hello proto.ClientHello
	if err := hello.Decode(r); err != nil {
		return errors.Wrap(err, "client hello")
	}
	revision := min(hello.ProtocolVersion, int(proto.FeatureAddendum)-1)
	var b proto.Buffer
	(&proto.ServerHello{Name: "ClickHouse", Major: 26, Minor: 3, Revision: revision}).EncodeAware(&b, revision)
	if _, err := conn.Write(b.Buf); err != nil {
		return errors.Wrap(err, "server hello")
	}
	if err := readCode(proto.ClientCodePing); err != nil {
		return errors.Wrap(err, "ping")
	}
	b.Reset()
	proto.ServerCodePong.Encode(&b)
	if _, err := conn.Write(b.Buf); err != nil {
		return errors.Wrap(err, "pong")
	}
	return nil
}

// localTLSCertificate returns a new self-signed certificate for the DNS names
// and a pool of trusted certificates with it.
func localTLSCertificate(t *testing.T, names ...string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	// P-384: the GODEBUG setting tlsauth=no256ecc refuses a P-256 certificate.
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: names[0]},
		DNSNames:     names,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, roots
}

// cloudHostExample is a host name in the form of a ClickHouse Cloud host.
const cloudHostExample = "abc123.us-east-2.aws.clickhouse.cloud"

// plainDial returns a dial function for recordClientHellos that connects with
// a plain crypto/tls client with config. With a host name, the client dials
// that name with the port of the listener, as localDial does.
func plainDial(config *tls.Config, host string) func(ctx context.Context, addr string) {
	return func(ctx context.Context, addr string) {
		if host != "" {
			addr = loopbackAddress(addr, host)
		}
		withLoopbackResolver(host != "", func() {
			conn, err := (&tls.Dialer{Config: config.Clone()}).DialContext(ctx, "tcp", addr)
			if err == nil {
				_ = conn.Close()
			}
		})
	}
}

// localDial returns a dial function for recordClientHellos that connects with
// Dial with config and the dial timeout (dialLocal). Each dial gets config
// itself, not a copy, as each connection of chpool does, so that a change of
// config by Dial changes the next ClientHello.
func localDial(t *testing.T, config *tls.Config, host string, timeout time.Duration, userDialer bool) func(ctx context.Context, addr string) {
	return func(ctx context.Context, addr string) {
		t.Helper()
		dialLocal(t, ctx, Options{TLS: config, DialTimeout: timeout}, addr, host, userDialer)
	}
}

// dialLocal calls Dial with opt to a local listener at addr, and closes the
// client. With a host name, Dial gets that name with the port of addr, so
// that Dial sees the host of the remote server in the address. Then, with
// userDialer, a *net.Dialer of the user with loopbackResolver gives
// 127.0.0.1 for the name; else the default dialer of Dial does, with the
// default resolver set to loopbackResolver while Dial runs
// (withLoopbackResolver). The *net.Dialer of the user must have the fields
// that it had before Dial, after the client is closed.
func dialLocal(t *testing.T, ctx context.Context, opt Options, addr, host string, userDialer bool) {
	t.Helper()
	opt.Address = addr
	if host != "" {
		opt.Address = loopbackAddress(addr, host)
	}
	var (
		dialer       *net.Dialer
		dialerFields map[string]any
	)
	if userDialer {
		// The dialer of the user has the timeout of the caller, and
		// DialTimeout is longer: a client that writes DialTimeout into the
		// dialer changes a field, and a client that dials with DialTimeout in
		// place of the dialer of the user takes too long on a stalled
		// handshake.
		dialer = &net.Dialer{Timeout: opt.DialTimeout, Resolver: loopbackResolver()}
		dialerFields = exportedFields(dialer)
		opt.Dialer = dialer
		opt.DialTimeout = 4*opt.DialTimeout + 2*time.Second
	}
	start := time.Now()
	withLoopbackResolver(host != "" && !userDialer, func() {
		if client, err := Dial(ctx, opt); err == nil {
			_ = client.Close()
		}
	})
	if userDialer {
		if elapsed := time.Since(start); elapsed > dialer.Timeout+1500*time.Millisecond {
			t.Errorf("Dial took %v with a *net.Dialer of the user with the timeout %v", elapsed.Round(time.Millisecond), dialer.Timeout)
		}
		requireSameFields(t, dialerFields, opt.Dialer, "the *net.Dialer of the user", "after Dial")
	}
}

// ipv4Loopback returns 127.0.0.1 with the port of addr.
func ipv4Loopback(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	return net.JoinHostPort("127.0.0.1", port)
}

// loopbackAddress returns host with the port of addr.
func loopbackAddress(addr, host string) string {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		panic(err)
	}
	return net.JoinHostPort(host, port)
}

// withLoopbackResolver calls f, with net.DefaultResolver set to
// loopbackResolver while f runs when on is true. A dialer with no resolver of
// its own, such as the default dialer of Dial, then gives 127.0.0.1 for each
// host name. The TLS tests do not run in parallel with other tests.
func withLoopbackResolver(on bool, f func()) {
	if on {
		withResolver(loopbackResolver(), f)
		return
	}
	f()
}

// withResolver calls f with net.DefaultResolver set to r while f runs.
func withResolver(r *net.Resolver, f func()) {
	saved := net.DefaultResolver
	net.DefaultResolver = r
	defer func() { net.DefaultResolver = saved }()
	f()
}

// countingResolver returns a resolver that counts its connections to a DNS
// server in n and fails each of them, so that each query fails. It sends no
// query to the network.
func countingResolver(n *atomic.Int32) *net.Resolver {
	return &net.Resolver{
		PreferGo: true,
		Dial: func(context.Context, string, string) (net.Conn, error) {
			n.Add(1)
			return nil, errors.New("the test resolver answers no query")
		},
	}
}

// loopbackResolver returns a resolver that answers each query for an IPv4
// address with 127.0.0.1, and each other query with no address, for each
// host name, so that a test can dial a ClickHouse Cloud host name to a local
// listener. It sends no query to the network.
func loopbackResolver() *net.Resolver {
	return &net.Resolver{
		PreferGo: true,
		Dial: func(context.Context, string, string) (net.Conn, error) {
			client, server := net.Pipe()
			go answerDNS(server)
			return client, nil
		},
	}
}

// answerDNS answers the DNS queries on a connection with no packets, on which
// each message has a length of 2 bytes in front (RFC 1035, section 4.2.2), as
// the Go resolver sends them on a net.Pipe.
func answerDNS(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	for {
		var size [2]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return
		}
		query := make([]byte, binary.BigEndian.Uint16(size[:]))
		if _, err := io.ReadFull(conn, query); err != nil {
			return
		}
		// The header (12 bytes) and one question: a name, its type and class.
		end := 12
		for end < len(query) && query[end] != 0 {
			end += int(query[end]) + 1
		}
		end += 5
		if end > len(query) {
			return
		}
		answer := slices.Clone(query[:end])
		answer[2], answer[3] = 0x81, 0x80 // a response with no error, with recursion
		binary.BigEndian.PutUint16(answer[4:], 1)
		binary.BigEndian.PutUint16(answer[6:], 0)
		binary.BigEndian.PutUint16(answer[8:], 0)
		binary.BigEndian.PutUint16(answer[10:], 0)
		if binary.BigEndian.Uint16(query[end-4:]) == 1 { // type A
			binary.BigEndian.PutUint16(answer[6:], 1)
			// The name of the question, type A, class IN, TTL, and 127.0.0.1.
			answer = append(answer, 0xc0, 12, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4, 127, 0, 0, 1)
		}
		if _, err := conn.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(answer))), answer...)); err != nil {
			return
		}
	}
}

// requireStartGODEBUG checks that the GODEBUG variable of the process is the
// one that the process got at its start (its value, and whether it is set),
// and that a plain crypto/tls client with config still sends hellos, its
// ClientHellos from earlier in the test (none when crypto/tls allows no group
// of config). Code in the process, also in a package that ch imports or in
// Dial, can change GODEBUG with os.Setenv, and crypto/tls then changes the
// offer of each client of the process, also of a plain client: a comparison
// with a plain client cannot show it. Some GODEBUG settings, such as the x509
// ones, change no ClientHello, so the check compares the variable itself. With
// no start value (startGODEBUG), it does nothing. A test can call it more than
// once, for example before and after a dial.
func requireStartGODEBUG(t *testing.T, config *tls.Config, host string, hellos []clientHello) {
	t.Helper()
	env, set, ok := startGODEBUG()
	if !ok {
		return
	}
	now, nowSet := os.LookupEnv("GODEBUG")
	require.True(t, now == env && nowSet == set,
		"GODEBUG is %q (set: %t), but it was %q (set: %t) at the start of the process: code in the process changed it",
		now, nowSet, env, set)
	again := recordClientHellos(t, plainDial(config, host))
	requireSameClientHellos(t, hellos, again, "ClientHello of a plain crypto/tls client with the GODEBUG settings of the process start")
}

// requireGODEBUG checks that the GODEBUG variable is still env (set: set), the
// value that the test read before its dials. Dial could change it, also on a
// system with no /proc/self/environ, where requireStartGODEBUG can do nothing.
func requireGODEBUG(t *testing.T, env string, set bool, when string) {
	t.Helper()
	now, nowSet := os.LookupEnv("GODEBUG")
	require.True(t, now == env && nowSet == set,
		"GODEBUG is %q (set: %t) %s, but it was %q (set: %t) before the dials", now, nowSet, when, env, set)
}

// exportedFields returns the exported fields of the struct that v points to,
// such as a TLS configuration or a *net.Dialer of the user, so that a test can
// see a change of it, also one that changes no ClientHello, such as
// InsecureSkipVerify, a KeyLogWriter, a verify callback or the resolver of a
// dialer. It gives the address of each function, a copy of each slice and map
// (a change of an element in place otherwise changes the copy too), and a
// clone of each pool of certificates.
func exportedFields(s any) map[string]any {
	fields := make(map[string]any)
	v := reflect.ValueOf(s).Elem()
	for i := range v.NumField() {
		field := v.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		f := v.Field(i)
		switch {
		case f.Kind() == reflect.Func:
			fields[field.Name] = f.Pointer()
		case f.Kind() == reflect.Slice && !f.IsNil():
			fields[field.Name] = reflect.AppendSlice(reflect.MakeSlice(f.Type(), 0, f.Len()), f).Interface()
		case f.Kind() == reflect.Map && !f.IsNil():
			m := reflect.MakeMapWithSize(f.Type(), f.Len())
			for iter := f.MapRange(); iter.Next(); {
				m.SetMapIndex(iter.Key(), iter.Value())
			}
			fields[field.Name] = m.Interface()
		default:
			if pool, ok := f.Interface().(*x509.CertPool); ok && pool != nil {
				fields[field.Name] = pool.Clone()
			} else {
				fields[field.Name] = f.Interface()
			}
		}
	}
	return fields
}

// requireSameTLSConfig checks that a TLS configuration has the fields of
// exportedFields that it had before the dials.
func requireSameTLSConfig(t *testing.T, before map[string]any, config *tls.Config, when string) {
	t.Helper()
	requireSameFields(t, before, config, "the TLS configuration of the dials", when)
}

// requireSameFields checks that the struct that s points to (what) has the
// fields of exportedFields in before. The message names only the fields,
// because the server name of a TLS configuration can be the host of the
// remote server.
func requireSameFields(t *testing.T, before map[string]any, s any, what, when string) {
	t.Helper()
	var changed []string
	for name, value := range exportedFields(s) {
		if pool, ok := value.(*x509.CertPool); ok {
			if saved, ok := before[name].(*x509.CertPool); !ok || !saved.Equal(pool) {
				changed = append(changed, name)
			}
			continue
		}
		if !reflect.DeepEqual(before[name], value) {
			changed = append(changed, name)
		}
	}
	if len(changed) > 0 {
		slices.Sort(changed)
		t.Fatalf("%s has other values in the fields %v %s", what, changed, when)
	}
}

// requireDefaultGroups checks a ClientHello of a TLS configuration with no
// CurvePreferences against the support of goHybridSupport for the Go release
// that runs the test: for "yes", the hybrid group X25519MLKEM768 with its key
// share; for "no", no hybrid group; a Go release that the table cannot place
// fails. GODEBUG settings are not in the table, so a setting that turns the
// hybrid groups off (tlsmlkem=0) fails, with a message that names GODEBUG. It
// also requires X25519, except in FIPS 140-3 mode and with a GODEBUG tlskex
// setting from outside the process (externalGODEBUG), which remove classical
// groups, and it fails a ClientHello with no groups, which would pass the
// check for "no". A comparison with a plain client in the same process does
// not show a change of GODEBUG in the process, because the plain client
// changes too.
func requireDefaultGroups(t *testing.T, hello clientHello) {
	t.Helper()
	if err := defaultGroupsError(runtime.Version(), godebugSettings(), hello); err != nil {
		t.Fatal(err)
	}
	if !fips140.Enabled() && godebugValue(externalGODEBUG(), "tlskex") == "" {
		require.Contains(t, hello.SupportedCurves, tls.X25519, "default key exchange groups")
	}
}

// defaultGroupsError checks the default offer of crypto/tls of the Go release
// goRelease, with the GODEBUG settings godebug (for the message only),
// against goHybridSupport.
func defaultGroupsError(goRelease, godebug string, hello clientHello) error {
	if hello.NoClientHello {
		return errors.New("crypto/tls sends no ClientHello with its default key exchange groups")
	}
	if len(hello.SupportedCurves) == 0 {
		return errors.New("the default ClientHello of crypto/tls has no key exchange groups")
	}
	switch support := hybridSupport(goRelease); support {
	case unknownGoRelease:
		return errors.New(unknownGoReleaseText(goRelease))
	case "yes":
		if !slices.Contains(hello.SupportedCurves, tls.X25519MLKEM768) || !slices.Contains(hello.KeyShares, tls.X25519MLKEM768) {
			return errors.Errorf("by goHybridSupport, crypto/tls of %s offers X25519MLKEM768 with a key share by default, but it offers %v with the key shares %v: a GODEBUG setting turns the hybrid groups off (GODEBUG settings of the test binary: %q), or the Go release changed the default (update goHybridSupport)",
				goRelease, hello.SupportedCurves, hello.KeyShares, godebug)
		}
	default:
		for _, id := range hybridKeyExchanges {
			if slices.Contains(hello.SupportedCurves, id) {
				return errors.Errorf("crypto/tls of %s offers %s by default, but goHybridSupport gives hybrid_support=%s: update goHybridSupport",
					goRelease, id, support)
			}
		}
	}
	return nil
}

// clientHello holds the parts of a ClientHello that the TLS tests compare, or
// NoClientHello for a connection that sent none (a TLS client that stopped
// before it, or a connection with no TLS).
type clientHello struct {
	NoClientHello     bool
	ServerName        string
	SupportedProtos   []string
	SupportedCurves   []tls.CurveID
	KeyShares         []tls.CurveID
	CipherSuites      []uint16
	SignatureSchemes  []tls.SignatureScheme
	SupportedVersions []uint16
	// Extensions are the types of the extensions, sorted.
	Extensions []uint16
}

// helloRecordingConn keeps the bytes that the server reads, so that the listener
// of recordClientHellos can read the key shares of the ClientHello.
type helloRecordingConn struct {
	net.Conn
	read     bytes.Buffer
	recorded bool
}

func (c *helloRecordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Write(p[:n])
	return n, err
}

// lastConnectionMarker is what the last connection of recordClientHellos
// sends: a record header that is not TLS, so the TLS server reads exactly it.
var lastConnectionMarker = []byte("ch-go")

// helloStop is how the listener of recordClientHellos stops a handshake after
// the ClientHello. A client that tries again after a failed handshake, for
// example with classical groups only, makes a second connection.
type helloStop int

const (
	stopWithAlert            helloStop = iota // crypto/tls sends the alert internal_error
	stopWithHandshakeFailure                  // sends the alert handshake_failure, as a server with no common group
	stopWithProtocolVersion                   // sends the alert protocol_version, as a server with no common TLS version
	stopWithIllegalParameter                  // sends the alert illegal_parameter
	stopWithClose                             // closes the connection with no alert
	stopWithReset                             // resets the TCP connection, as a middlebox can do with a large ClientHello
	stopWithStall                             // sends nothing until the client closes the connection
	stopWithHTTP                              // answers with an HTTP response, which is not TLS, and closes the connection
)

// helloStops are all the ways in which the listener stops a handshake.
var helloStops = []helloStop{
	stopWithAlert, stopWithHandshakeFailure, stopWithProtocolVersion, stopWithIllegalParameter,
	stopWithClose, stopWithReset, stopWithStall, stopWithHTTP,
}

func (s helloStop) String() string {
	return [...]string{"internal_error", "handshake_failure", "protocol_version", "illegal_parameter", "close", "reset", "stall", "http"}[s]
}

// stopAlerts are the descriptions of the fatal alerts that the listener sends
// itself (RFC 8446, section 6).
var stopAlerts = map[helloStop]byte{
	stopWithHandshakeFailure: 40,
	stopWithProtocolVersion:  70,
	stopWithIllegalParameter: 47,
}

// recordClientHellos calls dial with the address of a local TLS listener, and
// returns the ClientHello of each connection to it. The listener stops each
// handshake after the ClientHello with the alert internal_error.
func recordClientHellos(t *testing.T, dial func(ctx context.Context, addr string)) []clientHello {
	t.Helper()
	return recordClientHellosWindow(t, stopWithAlert, 0, dial)
}

// recordClientHellosWindow is recordClientHellos with a listener that stops
// each handshake as stop says, and that also takes the connections that start
// in the window after dial, for example a connection that the client starts
// later, in the background.
func recordClientHellosWindow(t *testing.T, stop helloStop, window time.Duration, dial func(ctx context.Context, addr string)) []clientHello {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var (
		mu           sync.Mutex
		hellos       []clientHello
		parseErrs    []error
		wg           sync.WaitGroup
		lastAccepted = make(chan struct{})
	)
	// Also when the test fails: close the listener, then wait for its
	// goroutines, which end at the deadline of their connections.
	defer func() {
		_ = ln.Close()
		wg.Wait()
	}()
	config := &tls.Config{
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			conn, ok := info.Conn.(*helloRecordingConn)
			if !ok {
				return nil, errors.Errorf("connection is %T", info.Conn)
			}
			keyShares, err := keyShareGroups(conn.read.Bytes())
			mu.Lock()
			if err != nil {
				parseErrs = append(parseErrs, err)
			}
			conn.recorded = true
			hellos = append(hellos, clientHello{
				ServerName:        info.ServerName,
				SupportedProtos:   slices.Clone(info.SupportedProtos),
				SupportedCurves:   slices.Clone(info.SupportedCurves),
				KeyShares:         keyShares,
				CipherSuites:      slices.Clone(info.CipherSuites),
				SignatureSchemes:  slices.Clone(info.SignatureSchemes),
				SupportedVersions: slices.Clone(info.SupportedVersions),
				Extensions:        slices.Sorted(slices.Values(info.Extensions)),
			})
			mu.Unlock()
			// For an alert of the listener, the alert of crypto/tls for the
			// error below then goes to a closed connection.
			switch stop {
			case stopWithHandshakeFailure, stopWithProtocolVersion, stopWithIllegalParameter:
				_, _ = conn.Write([]byte{21, 3, 3, 0, 2, 2, stopAlerts[stop]})
				_ = conn.Close()
			case stopWithClose:
				_ = conn.Close()
			case stopWithReset:
				if tcp, ok := conn.Conn.(*net.TCPConn); ok {
					_ = tcp.SetLinger(0)
				}
				_ = conn.Close()
			case stopWithStall:
				// Until the client closes the connection, or the deadline.
				_, _ = conn.Conn.Read(make([]byte, 1))
			case stopWithHTTP:
				_, _ = conn.Write([]byte("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"))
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
				recording := &helloRecordingConn{Conn: conn}
				_ = tls.Server(recording, config).Handshake()
				if bytes.Equal(recording.read.Bytes(), lastConnectionMarker) {
					close(lastAccepted)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if !recording.recorded {
					hellos = append(hellos, clientHello{NoClientHello: true})
				}
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// A DNS name, so that a client with no server name in its TLS
	// configuration takes it from the address, as for a Cloud host.
	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	dial(ctx, net.JoinHostPort("localhost", port))
	// A client can close a connection before the listener accepts it, for
	// example a TLS client that sends no ClientHello. The listener accepts the
	// connections in their order, so a last connection of the test, which sends
	// a marker, shows that the listener accepted all the connections of dial.
	last, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	defer func() { _ = last.Close() }()
	_, err = last.Write(lastConnectionMarker)
	require.NoError(t, err)
	select {
	case <-lastAccepted:
	case <-ctx.Done():
		t.Fatal("the listener did not get the last connection")
	}
	// During the window, the default resolver gives 127.0.0.1 for each host
	// name, so that a connection of the default dialer to a ClickHouse Cloud
	// host name also reaches the listener.
	withLoopbackResolver(window > 0, func() { time.Sleep(window) })
	require.NoError(t, last.Close())
	require.NoError(t, ln.Close())
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, parseErrs, "key shares of the ClientHello")
	return slices.Clone(hellos)
}

// keyShareGroups returns the groups of the key_share extension of the
// ClientHello at the start of the bytes that a client sent (RFC 8446,
// section 4.2.8), and none for a ClientHello with no key_share extension (a
// client that offers only TLS 1.2).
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
	if body.bad || extensions.bad {
		return nil, errors.New("invalid ClientHello")
	}
	return nil, nil
}

// withGroup returns a copy of a ClientHello in one record (from
// plainClientHello) with one more group at the end of its supported_groups
// extension, and a key share for it, with key, at the end of its key_share
// extension (RFC 8446, section 4.2.8: each key share is for an offered
// group), with the lengths that include them.
func withGroup(t *testing.T, hello []byte, group tls.CurveID, key []byte) []byte {
	t.Helper()
	const (
		extensionSupportedGroups = 10
		extensionKeyShare        = 51
	)
	// The record header (5 bytes), the handshake header (4), legacy_version
	// (2) and random (32).
	pos := 5 + 4 + 2 + 32
	require.Greater(t, len(hello), pos)
	pos += 1 + int(hello[pos])                           // legacy_session_id
	pos += 2 + int(binary.BigEndian.Uint16(hello[pos:])) // cipher_suites
	pos += 1 + int(hello[pos])                           // legacy_compression_methods
	require.Equal(t, len(hello), pos+2+int(binary.BigEndian.Uint16(hello[pos:])), "extensions of the ClientHello")
	extensions := binary.BigEndian.AppendUint16(nil, 0)
	var found []uint16
	for rest := hello[pos+2:]; len(rest) > 0; {
		require.GreaterOrEqual(t, len(rest), 4, "extension of the ClientHello")
		typ, n := binary.BigEndian.Uint16(rest), int(binary.BigEndian.Uint16(rest[2:]))
		require.GreaterOrEqual(t, len(rest), 4+n, "extension of the ClientHello")
		data := slices.Clone(rest[4 : 4+n])
		var add []byte
		switch typ {
		case extensionSupportedGroups:
			add = binary.BigEndian.AppendUint16(nil, uint16(group))
		case extensionKeyShare:
			add = binary.BigEndian.AppendUint16(nil, uint16(group))
			add = binary.BigEndian.AppendUint16(add, uint16(len(key)))
			add = append(add, key...)
		}
		if add != nil {
			// The list in the extension: its length, then its entries.
			found = append(found, typ)
			data = append(data, add...)
			binary.BigEndian.PutUint16(data, binary.BigEndian.Uint16(data)+uint16(len(add)))
		}
		extensions = binary.BigEndian.AppendUint16(extensions, typ)
		extensions = binary.BigEndian.AppendUint16(extensions, uint16(len(data)))
		extensions = append(extensions, data...)
		rest = rest[4+n:]
	}
	require.ElementsMatch(t, []uint16{extensionSupportedGroups, extensionKeyShare}, found, "extensions of the ClientHello")
	binary.BigEndian.PutUint16(extensions, uint16(len(extensions)-2))
	body := slices.Concat(hello[9:pos], extensions)
	msg := append([]byte{1, byte(len(body) >> 16), byte(len(body) >> 8), byte(len(body))}, body...)
	return append([]byte{hello[0], hello[1], hello[2], byte(len(msg) >> 8), byte(len(msg))}, msg...)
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

// plainClientHello returns the bytes of the ClientHello that a plain
// crypto/tls client with config sends, and the key exchange groups that a
// crypto/tls server reads in it. It returns nil when the client sends nothing,
// for example because GODEBUG settings allow no group of config. The groups
// come from crypto/tls, not from the code of the TLS tests, so that a test of
// that code can take its skip decisions from them.
func plainClientHello(t *testing.T, config *tls.Config) ([]byte, []tls.CurveID) {
	t.Helper()
	client, server := net.Pipe()
	defer func() { _ = server.Close() }()
	// Before the client starts: a pipe whose other side is closed accepts no
	// deadline.
	require.NoError(t, server.SetDeadline(time.Now().Add(10*time.Second)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = client.Close() }()
		_ = tls.Client(client, config).Handshake()
	}()
	recording := &helloRecordingConn{Conn: server}
	var (
		curves []tls.CurveID
		got    bool
	)
	err := tls.Server(recording, &tls.Config{
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			curves, got = slices.Clone(info.SupportedCurves), true
			return nil, errors.New("ClientHello read")
		},
	}).Handshake()
	require.Error(t, err)
	_ = server.Close()
	<-done
	if !got {
		require.Zero(t, recording.read.Len(), "crypto/tls read no ClientHello in the bytes of the client")
		return nil, nil
	}
	return recording.read.Bytes(), curves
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

// redactConnectionError removes the password, URLs, the IP addresses of
// connections with their ports, every name with a dot, the host and the user
// from the message of an error, in this order. A name with a dot can be a certificate name or
// an address of another host, which a removal of known names misses. The
// names with a dot go before the host, so that no label in front of the host
// stays. It removes the host in any letter case and with no trailing dot. It
// removes the user only as a whole word, because the built-in user default is
// also a part of other words. An IPv6 address with no port stays.
func redactConnectionError(msg, host, user, password string) string {
	if password != "" {
		msg = strings.ReplaceAll(msg, password, "<redacted>")
	}
	msg = urlText.ReplaceAllString(msg, "<redacted>")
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
	env, _, ok := startGODEBUG()
	if !ok {
		return godebugSettings()
	}
	return withBuildGODEBUG(env)
}

// startGODEBUG returns the GODEBUG environment variable at the start of the
// process, from /proc/self/environ, or else (also with envIgnoreProcEnviron)
// from envStartGODEBUG (parseStartGODEBUG). set is false when the process started with no GODEBUG
// variable. ok is false when neither source is there.
func startGODEBUG() (env string, set, ok bool) {
	if os.Getenv(envIgnoreProcEnviron) == "" {
		if environ, err := os.ReadFile("/proc/self/environ"); err == nil {
			env, set = environValue(environ, "GODEBUG")
			return env, set, true
		}
	}
	v, found := os.LookupEnv(envStartGODEBUG)
	if !found {
		return "", false, false
	}
	return parseStartGODEBUG(v)
}

// parseStartGODEBUG reads a value of envStartGODEBUG: "unset" for a process
// that started with no GODEBUG variable, or "set:" and the value of the
// variable. ok is false for any other value.
func parseStartGODEBUG(v string) (env string, set, ok bool) {
	if v == "unset" {
		return "", false, true
	}
	if env, ok := strings.CutPrefix(v, "set:"); ok {
		return env, true, true
	}
	return "", false, false
}

// environValue returns the value of the first entry of name in an
// environment block with entries that end with a NUL byte, as in
// /proc/self/environ, and whether there is such an entry. The Go runtime also
// uses the first entry.
func environValue(environ []byte, name string) (value string, ok bool) {
	for _, entry := range strings.Split(string(environ), "\x00") {
		if value, ok := strings.CutPrefix(entry, name+"="); ok {
			return value, true
		}
	}
	return "", false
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

// godebugValue returns the value of a key in a GODEBUG value, or "" when the
// key is not set. The last setting of a key wins.
func godebugValue(godebug, key string) string {
	var value string
	for _, setting := range strings.Split(godebug, ",") {
		if k, v, ok := strings.Cut(setting, "="); ok && k == key {
			value = v
		}
	}
	return value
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
			{
				// A name that is not ASCII.
				msg:  "lookup bücher.example: no such host",
				user: "default",
				want: "lookup <redacted>: no such host",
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
		// A password with a URL scheme and a space.
		require.Equal(t,
			`auth: <redacted> failed`,
			redactConnectionError(`auth: ab://cd ef failed`, "", "", "ab://cd ef"))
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
	t.Run("keyShareGroups", func(t *testing.T) {
		// Lists whose key shares are the same in each Go release from Go 1.26.0
		// to Go 1.27.5. FIPS 140-3 mode and GODEBUG settings, such as tlsmlkem=0,
		// tlssecpmlkem=0 and tlskex, remove groups from some lists: a list that
		// crypto/tls does not send, or does not offer as it is given, is
		// skipped. The skip decisions come from a crypto/tls server
		// (plainClientHello), and the expected key shares from this table, not
		// from the code under test. Each of these settings keeps at least one
		// list: a lone hybrid group (tlskex=pq), a hybrid group with a second
		// one, a hybrid group with its classical part (two key shares, also in
		// FIPS 140-3 mode and with tlskex=no256ecc), and classical groups with
		// no X25519 (FIPS 140-3 mode with tlsmlkem=0). On some Go releases,
		// some settings leave only lists for which crypto/tls sends one key
		// share, the first offered group (Go 1.26 with tlsmlkem=0, also in FIPS
		// 140-3 mode; Go 1.26.12 and 1.27.5 with tlskex=pq): there, no real
		// ClientHello can show a recorder that reports the first offered group
		// as the key share.
		type entry struct {
			curves, shares []tls.CurveID
		}
		var ran []entry
		for _, tt := range []entry{
			{[]tls.CurveID{tls.CurveP256}, []tls.CurveID{tls.CurveP256}},
			{[]tls.CurveID{tls.X25519, tls.CurveP256}, []tls.CurveID{tls.X25519}},
			{[]tls.CurveID{tls.X25519MLKEM768, tls.X25519}, []tls.CurveID{tls.X25519MLKEM768, tls.X25519}},
			{[]tls.CurveID{tls.X25519MLKEM768}, []tls.CurveID{tls.X25519MLKEM768}},
			{[]tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024}, []tls.CurveID{tls.X25519MLKEM768}},
			{[]tls.CurveID{tls.SecP256r1MLKEM768, tls.CurveP256}, []tls.CurveID{tls.SecP256r1MLKEM768, tls.CurveP256}},
			{[]tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384}, []tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384}},
			{[]tls.CurveID{tls.CurveP384, tls.CurveP521}, []tls.CurveID{tls.CurveP384}},
		} {
			config := &tls.Config{ServerName: "localhost", CurvePreferences: tt.curves}
			hello, offered := plainClientHello(t, config)
			if hello == nil {
				t.Logf("skip %v: crypto/tls sends no ClientHello", tt.curves)
				continue
			}
			if !slices.Equal(tt.curves, offered) {
				t.Logf("skip %v: crypto/tls offers %v", tt.curves, offered)
				continue
			}
			ran = append(ran, tt)
			// crypto/tls sends a ClientHello of this size in one record.
			require.Len(t, hello, 5+int(binary.BigEndian.Uint16(hello[3:5])), "records of the ClientHello")
			// recordClientHellos gives all the key shares, not the offered groups.
			hellos := recordClientHellos(t, plainDial(config, ""))
			require.Len(t, hellos, 1)
			require.Equal(t, tt.shares, hellos[0].KeyShares, "%v", tt.curves)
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
		require.NotEmpty(t, ran, "no list of key exchange groups ran")
		// Two connections to one listener, with the first and the last list
		// that ran: the recorder gives an entry for each connection, in their
		// order, each with its own groups and key shares.
		if first, last := ran[0], ran[len(ran)-1]; len(ran) < 2 {
			t.Logf("skip two connections: one list ran")
		} else {
			hellos := recordClientHellos(t, func(ctx context.Context, addr string) {
				plainDial(&tls.Config{ServerName: "localhost", CurvePreferences: first.curves}, "")(ctx, addr)
				plainDial(&tls.Config{ServerName: "localhost", CurvePreferences: last.curves}, "")(ctx, addr)
			})
			require.Len(t, hellos, 2, "entries for two connections")
			for i, want := range []entry{first, last} {
				require.Equal(t, want.curves, hellos[i].SupportedCurves, "connection %d", i)
				require.Equal(t, want.shares, hellos[i].KeyShares, "connection %d", i)
			}
		}
		invalid := [][]byte{
			nil,
			{22, 3, 1, 0, 9},    // a record that the data does not hold
			{22, 3, 1, 0, 1, 2}, // not a ClientHello
		}
		// A client that offers only TLS 1.2 sends no key_share extension.
		// GODEBUG settings, such as tlskex=pq, can allow no TLS 1.2 group.
		if tls12, _ := plainClientHello(t, &tls.Config{ServerName: "localhost", MaxVersion: tls.VersionTLS12}); tls12 == nil {
			t.Logf("skip TLS 1.2: crypto/tls sends no ClientHello")
		} else {
			groups, err := keyShareGroups(tls12)
			require.NoError(t, err)
			require.Empty(t, groups)
			// The same ClientHello with a handshake length longer than its body.
			long := slices.Clone(tls12)
			n := int(long[6])<<16 | int(long[7])<<8 | int(long[8]) + 10
			long[6], long[7], long[8] = byte(n>>16), byte(n>>8), byte(n)
			invalid = append(invalid, long)
		}
		for _, data := range invalid {
			_, err := keyShareGroups(data)
			require.Error(t, err, "%v", data)
		}
	})
	t.Run("recordClientHellosWindow", func(t *testing.T) {
		// The recorder of the TLS tests counts the connections of a client and
		// reads their ClientHellos. One listener gets connections of each kind,
		// in a known order: a ClientHello in two parts, with a third key share
		// for an offered group that crypto/tls does not know (crypto/tls sends
		// at most two); a connection with no TLS; a ClientHello of crypto/tls; a
		// connection that starts in the late window; a ClientHello that comes
		// after the window; and a connection that sends nothing and stays open
		// until after the window. The raw connections resolve no name with the
		// default resolver, which the window changes.
		config := &tls.Config{ServerName: "localhost"}
		hello, _ := plainClientHello(t, config)
		if hello == nil {
			t.Skip("crypto/tls sends no ClientHello with its default settings")
		}
		reference := recordClientHellos(t, plainDial(config, ""))
		require.Len(t, reference, 1)
		const unknownGroup = tls.CurveID(0xfe01) // reserved for private use
		three := reference[0]
		three.SupportedCurves = append(slices.Clone(three.SupportedCurves), unknownGroup)
		three.KeyShares = append(slices.Clone(three.KeyShares), unknownGroup)
		edited := withGroup(t, hello, unknownGroup, make([]byte, 32))
		dialer := &net.Dialer{Resolver: loopbackResolver()}
		// The connections go to 127.0.0.1, not to localhost: a system that
		// tries ::1 first would delay them.
		// exchange sends the parts with a pause between them, and returns what
		// the listener sends until it closes the connection.
		exchange := func(ctx context.Context, addr string, parts ...[]byte) ([]byte, error) {
			conn, err := dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			defer func() { _ = conn.Close() }()
			for i, part := range parts {
				if i > 0 {
					time.Sleep(20 * time.Millisecond)
				}
				if _, err := conn.Write(part); err != nil {
					return nil, err
				}
			}
			if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
				return nil, err
			}
			return io.ReadAll(conn)
		}
		var clients sync.WaitGroup
		defer clients.Wait()
		hellos := recordClientHellosWindow(t, stopWithAlert, lateConnectionWindow, func(ctx context.Context, addr string) {
			addr = ipv4Loopback(t, addr)
			_, err := exchange(ctx, addr, edited[:len(edited)/2], edited[len(edited)/2:])
			require.NoError(t, err)
			_, err = exchange(ctx, addr, []byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"))
			require.NoError(t, err)
			_, err = exchange(ctx, addr, hello)
			require.NoError(t, err)
			silent, err := dialer.DialContext(ctx, "tcp", addr)
			require.NoError(t, err)
			late, err := dialer.DialContext(ctx, "tcp", addr)
			require.NoError(t, err)
			clients.Add(3)
			go func() {
				defer clients.Done()
				time.Sleep(lateConnectionWindow / 3)
				_, _ = exchange(context.Background(), addr, hello)
			}()
			go func() {
				defer clients.Done()
				defer func() { _ = late.Close() }()
				time.Sleep(lateConnectionWindow + 200*time.Millisecond)
				if _, err := late.Write(hello); err == nil {
					_ = late.SetReadDeadline(time.Now().Add(10 * time.Second))
					_, _ = io.Copy(io.Discard, late)
				}
			}()
			go func() {
				defer clients.Done()
				time.Sleep(lateConnectionWindow + 500*time.Millisecond)
				_ = silent.Close()
			}()
		})
		require.Equal(t, []clientHello{three, {NoClientHello: true}, reference[0], reference[0], reference[0], {NoClientHello: true}}, hellos,
			"entries of the recorder")
		// Each way to stop the handshake records the ClientHello, and sends
		// what it names.
		for _, stop := range helloStops {
			var (
				got  []byte
				rErr error
			)
			hellos := recordClientHellosWindow(t, stop, 0, func(ctx context.Context, addr string) {
				addr = ipv4Loopback(t, addr)
				if stop == stopWithStall {
					// The listener sends nothing; the client closes the connection.
					ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
					defer cancel()
					conn, err := dialer.DialContext(ctx, "tcp", addr)
					require.NoError(t, err)
					defer func() { _ = conn.Close() }()
					_, err = conn.Write(hello)
					require.NoError(t, err)
					_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
					got, rErr = io.ReadAll(conn)
					return
				}
				got, rErr = exchange(ctx, addr, hello)
			})
			require.Equal(t, reference, hellos, "entries of the recorder with the stop %s", stop)
			switch stop {
			case stopWithAlert, stopWithHandshakeFailure, stopWithProtocolVersion, stopWithIllegalParameter:
				description := byte(80) // internal_error
				if d, ok := stopAlerts[stop]; ok {
					description = d
				}
				require.NoError(t, rErr, "stop %s", stop)
				require.Len(t, got, 7, "stop %s: %v", stop, got)
				require.Equal(t, []byte{21, 0, 2, 2, description}, []byte{got[0], got[3], got[4], got[5], got[6]},
					"stop %s: an alert record with a fatal alert", stop)
			case stopWithClose:
				require.NoError(t, rErr, "stop %s", stop)
				require.Empty(t, got, "stop %s", stop)
			case stopWithReset:
				// The error of a reset differs by system.
				require.Error(t, rErr, "stop %s", stop)
				require.NotErrorIs(t, rErr, os.ErrDeadlineExceeded, "stop %s", stop)
				require.Empty(t, got, "stop %s", stop)
			case stopWithStall:
				require.ErrorIs(t, rErr, os.ErrDeadlineExceeded, "stop %s", stop)
				require.Empty(t, got, "stop %s", stop)
			case stopWithHTTP:
				require.NoError(t, rErr, "stop %s", stop)
				require.True(t, bytes.HasPrefix(got, []byte("HTTP/1.1 400 ")), "stop %s: %q", stop, got)
			default:
				t.Fatalf("no check for the stop %s", stop)
			}
		}
	})
	t.Run("hybridSupport", func(t *testing.T) {
		for _, tt := range []struct {
			goVersion, want string
		}{
			{"go1.21.0", "no:go_before_1.24"},
			{"go1.23.12", "no:go_before_1.24"},
			{"go1.24", "yes"},
			{"go1.24.0", "yes"},
			{"go1.26.11", "yes"},
			{"go1.26.12", "yes"},
			{"go1.27.5", "yes"},
			{"go1.28rc1", "yes"},
			// A development build, and no version.
			{"devel go1.27-0123456789 Mon Dec 14 2026", unknownGoRelease},
			{"", unknownGoRelease},
		} {
			require.Equal(t, tt.want, hybridSupport(tt.goVersion), tt.goVersion)
		}
		// hybridSupport takes the last row that a release reaches, so the rows
		// must be in release order.
		require.True(t, slices.IsSortedFunc(goHybridSupport, func(a, b struct{ since, support string }) int {
			return version.Compare(a.since, b.since)
		}), "rows of goHybridSupport")
	})
	t.Run("checkKeyExchange", func(t *testing.T) {
		tls13 := func(id tls.CurveID) tls.ConnectionState {
			return tls.ConnectionState{Version: tls.VersionTLS13, CurveID: id}
		}
		classical := []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521}
		// A Go release that the table cannot place accepts no handshake.
		for _, goRelease := range []string{"devel go1.27-0123456789 Mon Dec 14 2026", ""} {
			for _, id := range append(slices.Clone(hybridKeyExchanges), classical...) {
				require.ErrorContains(t, checkKeyExchange(goRelease, tls13(id)), "cannot place", "%q %s", goRelease, id)
			}
		}
		for _, goRelease := range []string{"go1.26.12", "go1.23.12"} {
			yes := hybridSupport(goRelease) == "yes"
			require.ErrorContains(t, checkKeyExchange(goRelease, tls.ConnectionState{Version: tls.VersionTLS12, CurveID: tls.X25519}), "TLS version is TLSv1.2")
			require.ErrorContains(t, checkKeyExchange(goRelease, tls13(0)), "no key exchange group")
			for _, id := range hybridKeyExchanges {
				if err := checkKeyExchange(goRelease, tls13(id)); yes {
					require.NoError(t, err, "%s %s", goRelease, id)
				} else {
					require.ErrorContains(t, err, "update goHybridSupport", "%s %s", goRelease, id)
				}
			}
			for _, id := range classical {
				if err := checkKeyExchange(goRelease, tls13(id)); yes {
					require.ErrorContains(t, err, "want a hybrid post-quantum group", "%s %s", goRelease, id)
				} else {
					require.NoError(t, err, "%s %s", goRelease, id)
				}
			}
		}
	})
	t.Run("defaultGroupsError", func(t *testing.T) {
		hybrid := clientHello{
			SupportedCurves: []tls.CurveID{tls.X25519MLKEM768, tls.X25519, tls.CurveP256},
			KeyShares:       []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
		}
		noHybridShare := clientHello{
			SupportedCurves: []tls.CurveID{tls.X25519MLKEM768, tls.X25519, tls.CurveP256},
			KeyShares:       []tls.CurveID{tls.X25519},
		}
		classical := clientHello{
			SupportedCurves: []tls.CurveID{tls.X25519, tls.CurveP256},
			KeyShares:       []tls.CurveID{tls.X25519},
		}
		require.NoError(t, defaultGroupsError("go1.26.12", "", hybrid))
		require.ErrorContains(t, defaultGroupsError("go1.26.12", "tlsmlkem=0", classical),
			`a GODEBUG setting turns the hybrid groups off (GODEBUG settings of the test binary: "tlsmlkem=0")`)
		require.ErrorContains(t, defaultGroupsError("go1.26.12", "", noHybridShare), "a GODEBUG setting turns the hybrid groups off")
		require.NoError(t, defaultGroupsError("go1.23.12", "", classical))
		require.ErrorContains(t, defaultGroupsError("go1.23.12", "", hybrid), "update goHybridSupport")
		// A Go release that the table cannot place fails with each offer.
		for _, goRelease := range []string{"devel go1.27-0123456789 Mon Dec 14 2026", ""} {
			for _, hello := range []clientHello{hybrid, classical} {
				require.ErrorContains(t, defaultGroupsError(goRelease, "", hello), "cannot place", "%q %v", goRelease, hello.SupportedCurves)
			}
		}
		// An offer with no groups would pass the check for "no".
		require.ErrorContains(t, defaultGroupsError("go1.23.12", "", clientHello{}), "no key exchange groups")
		require.ErrorContains(t, defaultGroupsError("go1.23.12", "", clientHello{NoClientHello: true}), "sends no ClientHello")
	})
	t.Run("environValue", func(t *testing.T) {
		environ := []byte("PATH=/bin\x00XGODEBUG=a=1\x00GODEBUG=tlsmlkem=0\x00GODEBUG=tlsmlkem=1\x00EMPTY=\x00")
		for _, tt := range []struct {
			environ []byte
			name    string
			want    string
			wantOK  bool
		}{
			{environ, "GODEBUG", "tlsmlkem=0", true},
			{environ, "PATH", "/bin", true},
			{environ, "EMPTY", "", true},
			{environ, "HOME", "", false},
			{nil, "GODEBUG", "", false},
		} {
			value, ok := environValue(tt.environ, tt.name)
			require.Equal(t, tt.want, value, tt.name)
			require.Equal(t, tt.wantOK, ok, tt.name)
		}
	})
	t.Run("parseStartGODEBUG", func(t *testing.T) {
		for _, tt := range []struct {
			v, env  string
			set, ok bool
		}{
			{"unset", "", false, true},
			{"set:", "", true, true},
			{"set:tlsmlkem=0,tlskex=pq", "tlsmlkem=0,tlskex=pq", true, true},
			{"set:unset", "unset", true, true},
			{"", "", false, false},
			{"tlsmlkem=0", "", false, false},
		} {
			env, set, ok := parseStartGODEBUG(tt.v)
			require.Equal(t, []any{tt.env, tt.set, tt.ok}, []any{env, set, ok}, tt.v)
		}
	})
	t.Run("externalGODEBUG", func(t *testing.T) {
		if _, _, ok := startGODEBUG(); !ok {
			t.Skip("no GODEBUG value of the process start")
		}
		// A change of GODEBUG in the process changes crypto/tls, but not the
		// settings from outside the process.
		want := externalGODEBUG()
		t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",tlsmlkem=0")
		require.Equal(t, "0", godebugValue(godebugSettings(), "tlsmlkem"))
		require.Equal(t, want, externalGODEBUG())
		for _, hello := range recordClientHellos(t, plainDial(&tls.Config{ServerName: "localhost"}, "")) {
			require.NotContains(t, hello.SupportedCurves, tls.X25519MLKEM768)
		}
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
