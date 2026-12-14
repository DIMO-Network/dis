package httpinputserver

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// mldsaCA is a throwaway ML-DSA-65 certificate authority, standing in for the
// future step-ca ML-DSA root that would sit next to the P-256 CAE root.
type mldsaCA struct {
	cert *x509.Certificate
	key  *mldsa.PrivateKey
	pem  []byte
}

func newMLDSACA(t *testing.T, commonName string) *mldsaCA {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.PublicKey(), key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &mldsaCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issueClient creates an ML-DSA-65 client leaf signed by the CA.
func (ca *mldsaCA) issueClient(t *testing.T, commonName string) tls.Certificate {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, key.PublicKey(), ca.key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// corruptBlocks are damaged copies of a certificate PEM block. pem.Decode, and
// so the fork's AppendCertsFromPEM, skips each of them silently: a typo in a
// second root appended next to the P-256 root would start cleanly and refuse
// every device chained to it. The cases are din #29's, plus an extra END line.
func corruptBlocks(certPEM []byte) map[string]string {
	body := strings.TrimSuffix(strings.TrimPrefix(string(certPEM), "-----BEGIN CERTIFICATE-----\n"), "-----END CERTIFICATE-----\n")
	return map[string]string{
		"DER is not a certificate": "-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydGlmaWNhdGU=\n-----END CERTIFICATE-----\n",
		"bad base64":               "-----BEGIN CERTIFICATE-----\n!!!" + body[3:] + "-----END CERTIFICATE-----\n",
		"typo in BEGIN line":       "-----BEGIN CERTIFICATE----\n" + body + "-----END CERTIFICATE-----\n",
		"4-dash BEGIN marker":      "----BEGIN CERTIFICATE-----\n" + body + "-----END CERTIFICATE-----\n",
		"deleted BEGIN line":       body + "-----END CERTIFICATE-----\n",
		"lowercase BEGIN marker":   "-----Begin CERTIFICATE-----\n" + body + "-----END CERTIFICATE-----\n",
		"missing END line":         "-----BEGIN CERTIFICATE-----\n" + body,
		"truncated body":           "-----BEGIN CERTIFICATE-----\n" + body[:len(body)/2] + "\n-----END CERTIFICATE-----\n",
		"an extra END marker":      "-----END CERTIFICATE-----\n",
	}
}

func TestValidateClientCABundle(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p256Root := newP256CA(t, "CAE root (P-256)")
	mldsaRoot := newMLDSACA(t, "root C (ML-DSA-65)")

	t.Run("one P-256 root", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateClientCABundle(writeTestFile(t, dir, "p256.crt", p256Root.pem)))
	})

	t.Run("P-256 and ML-DSA-65 roots", func(t *testing.T) {
		t.Parallel()
		bundle := append(append([]byte{}, p256Root.pem...), mldsaRoot.pem...)
		require.NoError(t, validateClientCABundle(writeTestFile(t, dir, "two-roots.crt", bundle)))
	})

	for name, corrupt := range corruptBlocks(mldsaRoot.pem) {
		t.Run("P-256 root plus "+name, func(t *testing.T) {
			t.Parallel()
			bundle := append(append([]byte{}, p256Root.pem...), corrupt...)
			f := writeTestFile(t, dir, strings.ReplaceAll(name, " ", "-")+".crt", bundle)
			err := validateClientCABundle(f)
			require.Error(t, err)
			require.ErrorContains(t, err, f)
			require.ErrorContains(t, err, "PEM block 2")
		})
	}

	for name, c := range map[string]struct{ content, wantErr string }{
		"empty":    {"", "no client CA certificates"},
		"garbage":  {"not a certificate\n", "no client CA certificates"},
		"key only": {"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n", "not a CERTIFICATE"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := writeTestFile(t, dir, strings.ReplaceAll(name, " ", "-")+".pem", []byte(c.content))
			err := validateClientCABundle(f)
			require.ErrorContains(t, err, c.wantErr)
			require.ErrorContains(t, err, f)
		})
	}

	t.Run("key after a valid root names block 2", func(t *testing.T) {
		t.Parallel()
		bundle := append(append([]byte{}, p256Root.pem...), "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"...)
		err := validateClientCABundle(writeTestFile(t, dir, "root-and-key.pem", bundle))
		require.ErrorContains(t, err, "PEM block 2")
		require.ErrorContains(t, err, "not a CERTIFICATE")
	})

	t.Run("missing file", func(t *testing.T) {
		t.Parallel()
		f := filepath.Join(dir, "does-not-exist.crt")
		require.ErrorContains(t, validateClientCABundle(f), f)
	})
}
