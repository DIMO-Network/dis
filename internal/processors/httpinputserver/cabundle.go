package httpinputserver

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
)

// validateClientCABundle checks the client-CA file the connection server
// trusts. Every PEM block must be a CERTIFICATE that parses, there must be at
// least one, and the counts of BEGIN markers, END markers and decoded blocks
// must all match.
//
// The fork builds the pool with AppendCertsFromPEM and ignores its result, and
// pem.Decode silently skips a corrupt block (a damaged BEGIN or END marker
// included). Without this check, a typo in a second root (an ML-DSA-65 root
// appended next to the P-256 CAE root) would start cleanly and refuse every
// device chained to it. Same rules as din's loadClientCAs.
func validateClientCABundle(path string) error {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading client CA file %s: %w", path, err)
	}
	begins := bytes.Count(pemBytes, []byte("-----BEGIN "))
	ends := bytes.Count(pemBytes, []byte("-----END "))
	n := 0
	for rest := pemBytes; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		n++
		if block.Type != "CERTIFICATE" {
			return fmt.Errorf("client CA file %s: PEM block %d is %q, not a CERTIFICATE", path, n, block.Type)
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return fmt.Errorf("client CA file %s: PEM block %d: %w", path, n, err)
		}
	}
	if n == 0 {
		return fmt.Errorf("no client CA certificates found in %s", path)
	}
	if n != begins || n != ends {
		where := "a block is corrupt"
		if i := firstCorruptBlock(pemBytes); i > 0 {
			where = fmt.Sprintf("PEM block %d is corrupt", i)
		}
		return fmt.Errorf("client CA file %s: %d BEGIN markers, %d END markers and %d decoded PEM blocks must all match; %s", path, begins, ends, n, where)
	}
	return nil
}

// firstCorruptBlock numbers the blocks of a PEM file by END marker, in file
// order, and returns the first that does not decode on its own as exactly one
// block, or 0 if every block does. It only locates the damage for the error
// message; validateClientCABundle decides on the marker counts.
func firstCorruptBlock(pemBytes []byte) int {
	rest := pemBytes
	for i := 1; ; i++ {
		end := bytes.Index(rest, []byte("-----END "))
		if end < 0 {
			if len(bytes.TrimSpace(rest)) > 0 && bytes.Contains(rest, []byte("-----")) {
				return i // a block with no END line
			}
			return 0
		}
		segment := rest
		rest = nil
		if eol := bytes.IndexByte(segment[end:], '\n'); eol >= 0 {
			segment, rest = segment[:end+eol+1], segment[end+eol+1:]
		}
		block, tail := pem.Decode(segment)
		if block == nil || len(bytes.TrimSpace(tail)) > 0 || bytes.Count(segment, []byte("-----BEGIN ")) != 1 {
			return i
		}
	}
}
