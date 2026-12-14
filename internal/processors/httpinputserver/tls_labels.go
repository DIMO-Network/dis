package httpinputserver

import (
	"crypto/tls"
	"fmt"
	"strings"
)

// Metadata keys the connection server sets from the TLS handshake. The
// dimo_tls_requests_count resource counts them as dis_tls_requests_total.
const (
	TLSVersionKey = "dimo_tls_version"
	TLSGroupKey   = "dimo_tls_group"
	TLSClassKey   = "dimo_tls_class"

	// tlsSourceClassesField is the connection-server field holding the class
	// map, set from env DIS_TLS_SOURCE_CLASSES.
	tlsSourceClassesField = "tls_source_classes"

	// otherClass labels every connection whose CN is not in the class map.
	otherClass = "other"
)

// knownGroups are the groups Go can negotiate; anything else is labelled
// "other". Kept identical to din's internal/server/tls_telemetry.go so the two
// counters use the same label values.
var knownGroups = map[tls.CurveID]struct{}{
	tls.CurveP256:          {},
	tls.CurveP384:          {},
	tls.CurveP521:          {},
	tls.X25519:             {},
	tls.X25519MLKEM768:     {},
	tls.SecP256r1MLKEM768:  {},
	tls.SecP384r1MLKEM1024: {},
}

// tlsVersionLabel is one of 1.2, 1.3 or other.
func tlsVersionLabel(v uint16) string {
	switch v {
	case tls.VersionTLS12:
		return "1.2"
	case tls.VersionTLS13:
		return "1.3"
	default:
		return "other"
	}
}

// tlsGroupLabel is a group in knownGroups, "other", or "none" when no group
// was recorded, as on a resumed TLS 1.2 session (CurveID 0).
func tlsGroupLabel(cs *tls.ConnectionState) string {
	if cs == nil {
		return "none"
	}
	if cs.CurveID == 0 {
		return "none"
	}
	if _, ok := knownGroups[cs.CurveID]; !ok {
		return "other"
	}
	return cs.CurveID.String()
}

// ParseSourceClasses parses a comma-separated list of address=class entries,
// for example "0x5e31…1897=autopi,0x4c67…6Bc2=hashdog". Keys of the result are
// the addresses in lowercase, so a client CN matches in any letter case.
//
// Every entry must be valid: an address is 0x and 40 hex digits, a class is
// lowercase letters, digits and hyphens starting with a letter, "other" is
// reserved, and an address appears once. The error names the offending entry,
// so DIS refuses to start instead of silently counting everything as "other".
// The empty string gives an empty map.
func ParseSourceClasses(s string) (map[string]string, error) {
	classes := map[string]string{}
	if strings.TrimSpace(s) == "" {
		return classes, nil
	}
	for i, raw := range strings.Split(s, ",") {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, fmt.Errorf("%s: entry %d is empty", tlsSourceClassesField, i+1)
		}
		addr, class, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("%s entry %q: want address=class", tlsSourceClassesField, entry)
		}
		addr, class = strings.TrimSpace(addr), strings.TrimSpace(class)
		if !isHexAddress(addr) {
			return nil, fmt.Errorf("%s entry %q: address must be 0x followed by 40 hex digits", tlsSourceClassesField, entry)
		}
		if !isClassName(class) {
			return nil, fmt.Errorf("%s entry %q: class must be lowercase letters, digits and hyphens, starting with a letter", tlsSourceClassesField, entry)
		}
		if class == otherClass {
			return nil, fmt.Errorf("%s entry %q: class %q is reserved for unmapped connections", tlsSourceClassesField, entry, otherClass)
		}
		key := strings.ToLower(addr)
		if prev, dup := classes[key]; dup {
			return nil, fmt.Errorf("%s entry %q: address already mapped to %q", tlsSourceClassesField, entry, prev)
		}
		classes[key] = class
	}
	return classes, nil
}

func isHexAddress(s string) bool {
	if len(s) != 42 || s[:2] != "0x" {
		return false
	}
	for _, c := range s[2:] {
		switch {
		case '0' <= c && c <= '9', 'a' <= c && c <= 'f', 'A' <= c && c <= 'F':
		default:
			return false
		}
	}
	return true
}

func isClassName(s string) bool {
	if s == "" || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for _, c := range s {
		switch {
		case 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '-':
		default:
			return false
		}
	}
	return true
}

// sourceClass maps a client CN to its configured class, or "other".
func sourceClass(classes map[string]string, cn string) string {
	if class, ok := classes[strings.ToLower(cn)]; ok {
		return class
	}
	return otherClass
}
