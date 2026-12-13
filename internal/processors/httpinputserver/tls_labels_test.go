package httpinputserver

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DIMO-Network/dis/internal/processors"
	"github.com/stretchr/testify/require"
)

const (
	autopiAddr  = "0x5e31bBc786D7bEd95216383787deA1ab0f1c1897"
	hashdogAddr = "0x4c674ddE8189aEF6e3b58F5a36d7438b2b1f6Bc2"
	testClasses = autopiAddr + "=autopi, " + hashdogAddr + "=hashdog"
)

// TestTLSLabels pins the same label semantics as din's tls_telemetry.go, so
// the two counters can be read side by side.
func TestTLSLabels(t *testing.T) {
	t.Parallel()
	require.Equal(t, "1.2", tlsVersionLabel(tls.VersionTLS12))
	require.Equal(t, "1.3", tlsVersionLabel(tls.VersionTLS13))
	require.Equal(t, "other", tlsVersionLabel(tls.VersionTLS10))
	require.Equal(t, "X25519MLKEM768", tlsGroupLabel(&tls.ConnectionState{CurveID: tls.X25519MLKEM768}))
	require.Equal(t, "SecP256r1MLKEM768", tlsGroupLabel(&tls.ConnectionState{CurveID: tls.SecP256r1MLKEM768}))
	require.Equal(t, "other", tlsGroupLabel(&tls.ConnectionState{CurveID: tls.CurveID(0xfeed)}))
	require.Equal(t, "none", tlsGroupLabel(&tls.ConnectionState{CurveID: 0}))
	require.Equal(t, "none", tlsGroupLabel(nil))
}

func TestParseSourceClasses(t *testing.T) {
	t.Parallel()
	got, err := ParseSourceClasses(testClasses)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"0x5e31bbc786d7bed95216383787dea1ab0f1c1897": "autopi",
		"0x4c674dde8189aef6e3b58f5a36d7438b2b1f6bc2": "hashdog",
	}, got)

	empty, err := ParseSourceClasses("")
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
}

// A malformed class map must stop DIS at startup, with an error naming the
// entry, rather than count every connection as "other".
func TestParseSourceClassesRejects(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct{ input, entry string }{
		"short address":         {"0x123=autopi", "0x123=autopi"},
		"uppercase class":       {autopiAddr + "=AutoPi", autopiAddr + "=AutoPi"},
		"reserved class other":  {autopiAddr + "=other", autopiAddr + "=other"},
		"duplicate in any case": {autopiAddr + "=autopi," + "0x5E31BBC786D7BED95216383787DEA1AB0F1C1897=hashdog", "0x5E31BBC786D7BED95216383787DEA1AB0F1C1897=hashdog"},
		"missing equals":        {autopiAddr, autopiAddr},
		"missing address":       {"=autopi", "=autopi"},
		"missing class":         {autopiAddr + "=", autopiAddr + "="},
		"no 0x prefix":          {"5e31bBc786D7bEd95216383787deA1ab0f1c1897ab=autopi", "5e31bBc786D7bEd95216383787deA1ab0f1c1897ab=autopi"},
		"non-hex address":       {"0x5e31bBc786D7bEd95216383787deA1ab0f1c189z=autopi", "0x5e31bBc786D7bEd95216383787deA1ab0f1c189z=autopi"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseSourceClasses(c.input)
			require.Error(t, err)
			require.ErrorContains(t, err, c.entry)
			require.Nil(t, got)
		})
	}

	t.Run("empty entry", func(t *testing.T) {
		t.Parallel()
		_, err := ParseSourceClasses(autopiAddr + "=autopi,,")
		require.ErrorContains(t, err, "empty")
	})
}

// The class map shipped in the chart must parse, or DIS would refuse to start
// on deploy.
func TestChartSourceClassesParse(t *testing.T) {
	t.Parallel()
	for _, file := range []string{"../../../charts/dis/values.yaml", "../../../charts/dis/values-prod.yaml"} {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()
			data, err := os.ReadFile(file)
			require.NoError(t, err)
			var raw string
			for line := range strings.SplitSeq(string(data), "\n") {
				if v, ok := strings.CutPrefix(strings.TrimSpace(line), "DIS_TLS_SOURCE_CLASSES:"); ok {
					raw = strings.Trim(strings.TrimSpace(v), `'"`)
				}
			}
			require.NotEmpty(t, raw, "DIS_TLS_SOURCE_CLASSES not set in %s", file)
			classes, err := ParseSourceClasses(raw)
			require.NoError(t, err)
			require.Equal(t, "autopi", classes["0x5e31bbc786d7bed95216383787dea1ab0f1c1897"])
			require.Len(t, classes, 6)
		})
	}
}

func leafChain(cn string) [][]*x509.Certificate {
	return [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: cn}}}}
}

func TestConnectionMiddlewareMetadata(t *testing.T) {
	t.Parallel()
	classes, err := ParseSourceClasses(testClasses)
	require.NoError(t, err)
	mw := certRoutingMiddleware(classes)

	const cn = "0x5E31BBC786D7BED95216383787DEA1AB0F1C1897"
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r.TLS = &tls.ConnectionState{
		Version:        tls.VersionTLS13,
		CurveID:        tls.X25519MLKEM768,
		VerifiedChains: leafChain(cn),
	}
	meta, err := mw(r)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		DIMOCloudEventSource:         cn,
		processors.MessageContentKey: ConnectionContent,
		TLSVersionKey:                "1.3",
		TLSGroupKey:                  "X25519MLKEM768",
		TLSClassKey:                  "autopi",
	}, meta)
}

// A connection whose CN is not in the class map (a new connection, a dev
// cert) is counted as "other"; no new label value appears.
func TestUnknownCNIsOther(t *testing.T) {
	t.Parallel()
	classes, err := ParseSourceClasses(testClasses)
	require.NoError(t, err)

	request := func(cs *tls.ConnectionState) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.TLS = cs
		return r
	}

	t.Run("unmapped CN", func(t *testing.T) {
		t.Parallel()
		meta, err := certRoutingMiddleware(classes)(request(&tls.ConnectionState{
			Version:        tls.VersionTLS12,
			CurveID:        tls.CurveP256,
			VerifiedChains: leafChain("0x0000000000000000000000000000000000000001"),
		}))
		require.NoError(t, err)
		require.Equal(t, "0x0000000000000000000000000000000000000001", meta[DIMOCloudEventSource])
		require.Equal(t, "1.2", meta[TLSVersionKey])
		require.Equal(t, "CurveP256", meta[TLSGroupKey])
		require.Equal(t, "other", meta[TLSClassKey])
	})

	t.Run("lowercase CN of a mapped address", func(t *testing.T) {
		t.Parallel()
		meta, err := certRoutingMiddleware(classes)(request(&tls.ConnectionState{
			Version:        tls.VersionTLS13,
			CurveID:        tls.X25519,
			VerifiedChains: leafChain("0x4c674dde8189aef6e3b58f5a36d7438b2b1f6bc2"),
		}))
		require.NoError(t, err)
		require.Equal(t, "hashdog", meta[TLSClassKey])
	})

	t.Run("no class map", func(t *testing.T) {
		t.Parallel()
		meta, err := CertRoutingMiddlewarefunc(request(&tls.ConnectionState{
			Version:        tls.VersionTLS13,
			CurveID:        tls.X25519MLKEM768,
			VerifiedChains: leafChain(autopiAddr),
		}))
		require.NoError(t, err)
		require.Equal(t, autopiAddr, meta[DIMOCloudEventSource])
		require.Equal(t, "other", meta[TLSClassKey])
	})

	t.Run("no TLS state", func(t *testing.T) {
		t.Parallel()
		meta, err := certRoutingMiddleware(classes)(request(nil))
		require.NoError(t, err)
		require.Equal(t, map[string]any{
			TLSVersionKey: "other",
			TLSGroupKey:   "none",
			TLSClassKey:   "other",
		}, meta)
	})
}
