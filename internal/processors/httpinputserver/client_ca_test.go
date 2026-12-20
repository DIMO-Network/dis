package httpinputserver

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newIntermediate creates a CA signed by root, like the External, Device and
// Server intermediates under the shared DIMO CA Root.
func newIntermediate(t *testing.T, root *p256CA, commonName string) *p256CA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, root.cert, &key.PublicKey, root.key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &p256CA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// withChain appends CA certificates to a leaf, as step-ca clients send them.
func withChain(leaf tls.Certificate, cas ...*p256CA) tls.Certificate {
	for _, ca := range cas {
		leaf.Certificate = append(leaf.Certificate, ca.cert.Raw)
	}
	return leaf
}

// The connection port trusts only the External intermediate (what the chart
// mounts as client_ca.crt). A device certificate from the Device intermediate
// under the same root is refused, whatever chain the client sends.
func TestConnectionServerTrustsOnlyExternalIntermediate(t *testing.T) {
	dir := t.TempDir()
	root := newP256CA(t, "DIMO CA Root")
	external := newIntermediate(t, root, "DIMO CA External")
	device := newIntermediate(t, root, "DIMO CA Device Intermediate")

	caFile := writeTestFile(t, dir, "client_ca.crt", external.pem)
	certFile, keyFile := writeKeyPair(t, dir, root.issue(t, "127.0.0.1", true))

	s := buildConnectionStream(t, connectionStreamConfig{caFile: caFile, certFile: certFile, keyFile: keyFile, classes: testClasses})
	s.run(t)

	roots := x509.NewCertPool()
	roots.AddCert(root.cert)

	connection := external.issue(t, autopiAddr, false)
	code, err := s.post(t, roots, connection, 0)
	require.NoError(t, err, "external leaf alone")
	require.Equal(t, http.StatusOK, code)

	code, err = s.post(t, roots, withChain(external.issue(t, autopiAddr, false), external, root), 0)
	require.NoError(t, err, "external leaf with full chain")
	require.Equal(t, http.StatusOK, code)

	for name, leaf := range map[string]tls.Certificate{
		"device leaf alone":             device.issue(t, "0x0000000000000000000000000000000000000001", false),
		"device leaf with intermediate": withChain(device.issue(t, "0x0000000000000000000000000000000000000001", false), device),
		"device leaf with full chain":   withChain(device.issue(t, "0x0000000000000000000000000000000000000001", false), device, root),
		"root-signed leaf":              root.issue(t, "0x0000000000000000000000000000000000000001", false),
	} {
		_, err := s.post(t, roots, leaf, 0)
		require.Error(t, err, name)
	}
}
