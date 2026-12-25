package httpinputserver

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/dis/internal/processors"
	"github.com/ethereum/go-ethereum/common"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/stretchr/testify/require"

	// Import pure for the switch and metric processors in resources.yaml.
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"

	// Import prometheus for the metrics exporter, as main.go does.
	_ "github.com/redpanda-data/connect/v4/public/components/prometheus"
)

const tlsRequestsMetric = "dis_tls_requests_total"

// p256CA is a throwaway ECDSA P-256 certificate authority, like the CAE root
// that signs device and oracle certificates today.
type p256CA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newP256CA(t *testing.T, commonName string) *p256CA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &p256CA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue creates a P-256 leaf signed by the CA: a server certificate for
// 127.0.0.1, or a client certificate with the given CN.
func (ca *p256CA) issue(t *testing.T, commonName string, server bool) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

func writeTestFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

// writeKeyPair writes a P-256 leaf and its key as PEM files.
func writeKeyPair(t *testing.T, dir string, cert tls.Certificate) (certFile, keyFile string) {
	t.Helper()
	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	certFile = writeTestFile(t, dir, "tls.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}))
	keyFile = writeTestFile(t, dir, "tls.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	return certFile, keyFile
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

// connectionStream is the connection server with the real resources.yaml,
// counting each request through the dimo_tls_requests_count resource.
type connectionStream struct {
	addr   string
	mux    *http.ServeMux
	stream *service.Stream
}

type connectionStreamConfig struct {
	caFile, certFile, keyFile, classes string
}

func buildConnectionStream(t *testing.T, c connectionStreamConfig) *connectionStream {
	t.Helper()
	addr := freeAddr(t)
	return buildStream(t, addr, fmt.Sprintf(`
dimo_http_connection_server:
  address: %q
  path: /
  allowed_verbs:
    - POST
  timeout: 5s
  rate_limit: "connection_rate_limit"
  tls:
    enabled: true
    client_root_cas_file: %q
    server_certs:
      - cert_file: %q
        key_file: %q
    require_mutual_tls: true
    min_version: "1.3"
  tls_source_classes: %q
`, addr, c.caFile, c.certFile, c.keyFile, c.classes))
}

// buildStream builds input -> dimo_tls_requests_count -> sync_response, with
// the real resources.yaml and the Prometheus exporter on a test mux.
func buildStream(t *testing.T, addr, inputYAML string) *connectionStream {
	t.Helper()
	b, mux := newStreamBuilder(t)
	require.NoError(t, b.AddInputYAML(inputYAML))
	require.NoError(t, b.AddProcessorYAML(`resource: "dimo_tls_requests_count"`))
	require.NoError(t, b.AddOutputYAML(`sync_response: {}`))
	stream, err := b.Build()
	require.NoError(t, err)
	return &connectionStream{addr: addr, mux: mux, stream: stream}
}

// newStreamBuilder has the real resources.yaml and the Prometheus exporter on
// a test mux.
func newStreamBuilder(t *testing.T) (*service.StreamBuilder, *http.ServeMux) {
	t.Helper()
	resources, err := os.ReadFile("../../../charts/dis/files/resources.yaml")
	require.NoError(t, err)

	mux := http.NewServeMux()
	b := service.NewStreamBuilder()
	b.SetHTTPMux(mux)
	require.NoError(t, b.SetLoggerYAML("level: error"))
	require.NoError(t, b.SetMetricsYAML("prometheus: {}"))
	require.NoError(t, b.AddResourcesYAML(string(resources)))
	return b, mux
}

// run starts the stream and waits until the connection port accepts TCP.
func (s *connectionStream) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- s.stream.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = s.stream.StopWithin(5 * time.Second)
	})
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case err := <-runErr:
			t.Fatalf("stream stopped before serving: %v", err)
		default:
		}
		conn, err := net.DialTimeout("tcp", s.addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("connection server never listened on %s: %v", s.addr, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// runErr runs a stream that must fail to start and returns its error.
func (s *connectionStream) runErr(t *testing.T) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := s.stream.Run(ctx)
	require.NotErrorIs(t, err, context.DeadlineExceeded, "stream started instead of failing")
	return err
}

// post sends one request with the client leaf and returns the status code.
func (s *connectionStream) post(t *testing.T, roots *x509.CertPool, leaf tls.Certificate, maxVersion uint16) (int, error) {
	t.Helper()
	return s.postTLS(t, roots, leaf, maxVersion, "/", nil)
}

// postTLS sends one mTLS request to target (a path with an optional query)
// with the given cookies, and returns the status code.
func (s *connectionStream) postTLS(t *testing.T, roots *x509.CertPool, leaf tls.Certificate, maxVersion uint16, target string, cookies []*http.Cookie) (int, error) {
	t.Helper()
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:      roots,
				Certificates: []tls.Certificate{leaf},
				MaxVersion:   maxVersion,
			},
		},
	}
	return send(t, client, "https://"+s.addr+target, "", cookies)
}

func send(t *testing.T, client *http.Client, url, bearer string, cookies []*http.Cookie) (int, error) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(`{}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	for _, c := range cookies {
		req.AddCookie(c)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// The fork copies every query parameter and cookie into message metadata
// under its raw name, before the input middleware's keys are applied.
const spoofQuery = "/?dimo_tls_group=x&dimo_tls_class=attacker&dimo_tls_version=v&dimo_message_content=dimo_content_connection"

func spoofCookies() []*http.Cookie {
	return []*http.Cookie{
		{Name: "dimo_tls_group", Value: "cookie-group"},
		{Name: "dimo_tls_class", Value: "cookie-class"},
		{Name: "dimo_tls_version", Value: "cookie-version"},
	}
}

func (s *connectionStream) metrics(t *testing.T) string {
	t.Helper()
	rec := httptest.NewRecorder()
	s.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

// sampleSum adds the values of every sample of name whose labels include all
// of want. It matches label pairs, not whole lines: Benthos may add labels.
func sampleSum(t *testing.T, body, name string, want map[string]string) float64 {
	t.Helper()
	var sum float64
	for line := range strings.SplitSeq(body, "\n") {
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		end := strings.LastIndex(line, "}")
		pairs := strings.Split(line[len(name)+1:end], ",")
		match := true
		for k, v := range want {
			if !slices.Contains(pairs, k+"="+strconv.Quote(v)) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(line[end+1:]), 64)
		require.NoError(t, err, line)
		sum += v
	}
	return sum
}

// TestConnectionServerCountsTLS drives the real TLS termination of the
// connection server and the real dimo_tls_requests_count resource.
func TestConnectionServerCountsTLS(t *testing.T) {
	dir := t.TempDir()
	ca := newP256CA(t, "CAE root (P-256)")
	caFile := writeTestFile(t, dir, "root_ca.crt", ca.pem)
	certFile, keyFile := writeKeyPair(t, dir, ca.issue(t, "127.0.0.1", true))

	s := buildConnectionStream(t, connectionStreamConfig{caFile: caFile, certFile: certFile, keyFile: keyFile, classes: testClasses})
	s.run(t)

	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	// The leaf CN is the autopi address in uppercase hex while the class map
	// has it checksummed: the class matches in any letter case.
	autopi := ca.issue(t, "0x"+strings.ToUpper(autopiAddr[2:]), false)
	unmapped := ca.issue(t, "0x0000000000000000000000000000000000000001", false)

	for _, req := range []struct {
		name       string
		leaf       tls.Certificate
		maxVersion uint16
	}{
		{"autopi default", autopi, 0},
		{"unmapped default", unmapped, 0},
	} {
		code, err := s.post(t, roots, req.leaf, req.maxVersion)
		require.NoError(t, err, req.name)
		require.Equal(t, http.StatusOK, code, req.name)
	}
	// The connection server accepts TLS 1.3 only, as in the chart.
	_, err := s.post(t, roots, autopi, tls.VersionTLS12)
	require.Error(t, err, "a TLS 1.2 client is refused")

	body := s.metrics(t)
	require.InDelta(t, 1, sampleSum(t, body, tlsRequestsMetric, map[string]string{"class": "autopi", "version": "1.3", "group": "X25519MLKEM768"}), 0, body)
	var classical float64
	for _, g := range []string{"X25519", "CurveP256", "CurveP384", "CurveP521"} {
		classical += sampleSum(t, body, tlsRequestsMetric, map[string]string{"class": "autopi", "version": "1.2", "group": g})
	}
	require.InDelta(t, 0, classical, 0, body)
	require.InDelta(t, 1, sampleSum(t, body, tlsRequestsMetric, map[string]string{"class": "other", "version": "1.3"}), 0, body)
	require.InDelta(t, 2, sampleSum(t, body, tlsRequestsMetric, nil), 0, body)
}

// Query parameters and cookies named like the dimo_tls_* keys cannot change
// the labels on the connection port: the connection middleware sets all
// three keys, and dimo_message_content, on every verified request, after the
// fork has copied the query and cookies into metadata.
func TestConnectionPortIgnoresSpoofedTLSMetadata(t *testing.T) {
	dir := t.TempDir()
	ca := newP256CA(t, "CAE root (P-256)")
	caFile := writeTestFile(t, dir, "root_ca.crt", ca.pem)
	certFile, keyFile := writeKeyPair(t, dir, ca.issue(t, "127.0.0.1", true))

	s := buildConnectionStream(t, connectionStreamConfig{caFile: caFile, certFile: certFile, keyFile: keyFile, classes: testClasses})
	s.run(t)

	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	code, err := s.postTLS(t, roots, ca.issue(t, autopiAddr, false), 0, spoofQuery, spoofCookies())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, code)

	body := s.metrics(t)
	require.InDelta(t, 1, sampleSum(t, body, tlsRequestsMetric, map[string]string{"class": "autopi", "version": "1.3", "group": "X25519MLKEM768"}), 0, body)
	require.InDelta(t, 1, sampleSum(t, body, tlsRequestsMetric, nil), 0, body)
}

// The attestation port is public and takes any DIMO account's token. Its
// requests must never reach dis_tls_requests_total, even when the query and
// cookies carry dimo_tls_* keys and dimo_message_content: otherwise any
// account could create label values, and so series, at will.
func TestAttestationPortIsNotCounted(t *testing.T) {
	authServer := setupMockAuthServer(t)
	t.Cleanup(authServer.Close)

	addr := freeAddr(t)
	s := buildStream(t, addr, fmt.Sprintf(`
dimo_http_attestation_server:
  jwt:
    token_exchange_issuer: %q
    token_exchange_key_set_url: %q
  address: %q
  path: /
  allowed_verbs:
    - POST
  timeout: 5s
  rate_limit: "connection_rate_limit"
  tls:
    enabled: false
`, authServer.issuerURL, authServer.issuerURL+"/keys", addr))
	s.run(t)

	token := authServer.createToken(t, common.HexToAddress(autopiAddr), nil)
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for _, req := range []struct {
		name    string
		target  string
		cookies []*http.Cookie
	}{
		{"plain", "/", nil},
		{"spoofed query", spoofQuery, nil},
		{"spoofed cookies", "/", spoofCookies()},
		{"spoofed query and cookies", spoofQuery, spoofCookies()},
	} {
		code, err := send(t, client, "http://"+addr+req.target, token, req.cookies)
		require.NoError(t, err, req.name)
		require.Equal(t, http.StatusOK, code, req.name)
	}

	body := s.metrics(t)
	require.NotContains(t, body, tlsRequestsMetric)
}

// The chart syncs to prod before the new image does. The released binary's
// connection middleware sets dimo_message_content but no dimo_tls_* keys, and
// its messages must pass the counter untouched instead of being counted under
// "null" labels.
func TestCounterSkipsConnectionMessagesWithoutTLSMetadata(t *testing.T) {
	b, mux := newStreamBuilder(t)
	produce, err := b.AddProducerFunc()
	require.NoError(t, err)
	require.NoError(t, b.AddProcessorYAML(`resource: "dimo_tls_requests_count"`))
	require.NoError(t, b.AddOutputYAML(`drop: {}`))
	stream, err := b.Build()
	require.NoError(t, err)
	s := &connectionStream{mux: mux, stream: stream}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = stream.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = stream.StopWithin(5 * time.Second)
	})

	msg := service.NewMessage([]byte(`{}`))
	msg.MetaSetMut(processors.MessageContentKey, ConnectionContent)
	msg.MetaSetMut(DIMOCloudEventSource, autopiAddr)
	sendCtx, sendCancel := context.WithTimeout(ctx, 10*time.Second)
	defer sendCancel()
	require.NoError(t, produce(sendCtx, msg))

	body := s.metrics(t)
	require.Contains(t, body, `processor_sent{label="dimo_tls_requests_count",path="root.processor_resources"} 1`)
	require.NotContains(t, body, tlsRequestsMetric)
}

// A malformed DIS_TLS_SOURCE_CLASSES stops the stream at startup with an error
// naming the entry.
func TestStreamRefusesBadSourceClasses(t *testing.T) {
	dir := t.TempDir()
	ca := newP256CA(t, "CAE root (P-256)")
	caFile := writeTestFile(t, dir, "root_ca.crt", ca.pem)
	certFile, keyFile := writeKeyPair(t, dir, ca.issue(t, "127.0.0.1", true))

	s := buildConnectionStream(t, connectionStreamConfig{caFile: caFile, certFile: certFile, keyFile: keyFile, classes: "0x123=autopi"})
	err := s.runErr(t)
	require.Error(t, err)
	require.ErrorContains(t, err, "0x123=autopi")
	require.False(t, errors.Is(err, context.Canceled))
}

// TestConnectionServerAcceptsSecondRoot loads a client-CA bundle of the P-256
// CAE root and an ML-DSA-65 root, as DIS would once the step-ca ML-DSA
// hierarchy exists. Device certificates stay P-256; this only proves the
// server side is ready.
//
// go1.27.5 servers leave ML-DSA out of signature_algorithms_cert
// (go.dev/issue/82536), so OpenSSL-based clients would not send an ML-DSA
// chain: this proves Go clients only. DIS's future ML-DSA clients are Go
// (aftermarket-adapter, tesla-oracle, aws-ruptela).
func TestConnectionServerAcceptsSecondRoot(t *testing.T) {
	dir := t.TempDir()
	p256Root := newP256CA(t, "CAE root (P-256)")
	mldsaRoot := newMLDSACA(t, "root C (ML-DSA-65)")
	caFile := writeTestFile(t, dir, "root_ca.crt", append(append([]byte{}, p256Root.pem...), mldsaRoot.pem...))
	certFile, keyFile := writeKeyPair(t, dir, p256Root.issue(t, "127.0.0.1", true))

	s := buildConnectionStream(t, connectionStreamConfig{caFile: caFile, certFile: certFile, keyFile: keyFile, classes: testClasses})
	s.run(t)

	roots := x509.NewCertPool()
	roots.AddCert(p256Root.cert)

	t.Run("ECDSA leaf from the P-256 root", func(t *testing.T) {
		code, err := s.post(t, roots, p256Root.issue(t, autopiAddr, false), 0)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, code)
	})

	t.Run("ML-DSA-65 leaf from the ML-DSA root", func(t *testing.T) {
		leaf := mldsaRoot.issueClient(t, hashdogAddr)
		code, err := s.post(t, roots, leaf, 0)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, code)
	})

	t.Run("leaf from a rogue root is refused", func(t *testing.T) {
		rogue := newP256CA(t, "rogue CA")
		_, err := s.post(t, roots, rogue.issue(t, autopiAddr, false), 0)
		require.Error(t, err)
		require.ErrorContains(t, err, "tls:")
	})

	body := s.metrics(t)
	require.InDelta(t, 1, sampleSum(t, body, tlsRequestsMetric, map[string]string{"class": "autopi", "version": "1.3", "group": "X25519MLKEM768"}), 0, body)
	require.InDelta(t, 1, sampleSum(t, body, tlsRequestsMetric, map[string]string{"class": "hashdog", "version": "1.3", "group": "X25519MLKEM768"}), 0, body)
	require.InDelta(t, 2, sampleSum(t, body, tlsRequestsMetric, nil), 0, body)
}

// A client-CA bundle with a damaged second block stops the stream at startup
// instead of serving with one root silently missing.
func TestStreamRefusesCorruptBundle(t *testing.T) {
	dir := t.TempDir()
	p256Root := newP256CA(t, "CAE root (P-256)")
	mldsaRoot := newMLDSACA(t, "root C (ML-DSA-65)")
	caFile := writeTestFile(t, dir, "root_ca.crt", append(append([]byte{}, p256Root.pem...), corruptBlocks(mldsaRoot.pem)["truncated body"]...))
	certFile, keyFile := writeKeyPair(t, dir, p256Root.issue(t, "127.0.0.1", true))

	s := buildConnectionStream(t, connectionStreamConfig{caFile: caFile, certFile: certFile, keyFile: keyFile, classes: testClasses})
	err := s.runErr(t)
	require.Error(t, err)
	require.ErrorContains(t, err, caFile)
}
