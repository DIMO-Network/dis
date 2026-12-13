package httpinputserver

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/DIMO-Network/dis/internal/processors"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/ethereum/go-ethereum/common"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redpanda-data/benthos/v4/public/components/io"
	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	DIMOCloudEventSource   = "dimo_cloudevent_source"
	ConnectionContent      = "dimo_content_connection"
	AttestationContent     = "dimo_content_attestation"
	tokenExchangeIssuer    = "token_exchange_issuer"
	tokenExchangeKeySetURL = "token_exchange_key_set_url"
)

var ErrInvalidEthAddr = errors.New("ethereum address not set in claim")

var field = service.NewObjectField("jwt",
	service.NewStringField(tokenExchangeIssuer).Description("Specifies issuer url for token exchange service."),
	service.NewStringField(tokenExchangeKeySetURL).Description("Specified the url that provides public keys for JWT signature validation."),
)

var zeroAddress common.Address

var connectionField = service.NewStringField(tlsSourceClassesField).
	Description("Comma-separated address=class entries that label dis_tls_requests_total by connection class. The address is matched against the client certificate CN in any letter case; unmapped CNs are counted as class other.").
	Default("")

func init() {
	io.RegisterCustomHTTPServerInput("dimo_http_connection_server", CertRoutingMiddlewareConstructor, connectionField)
	io.RegisterCustomHTTPServerInput("dimo_http_attestation_server", AttestationMiddlewareConstructor, field)
}

// CertRoutingMiddlewareConstructor builds the connection-server middleware. It
// fails, and so stops DIS at startup, on a malformed class map or a damaged
// client-CA bundle.
func CertRoutingMiddlewareConstructor(conf *service.ParsedConfig) (io.HTTPInputMiddlewareMeta, error) {
	raw, err := conf.FieldString(tlsSourceClassesField)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch %s from config: %w", tlsSourceClassesField, err)
	}
	classes, err := ParseSourceClasses(raw)
	if err != nil {
		return nil, err
	}
	if err := checkClientCAFile(conf.Namespace("tls")); err != nil {
		return nil, err
	}
	return certRoutingMiddleware(classes), nil
}

// checkClientCAFile validates tls.client_root_cas_file when TLS is enabled and
// the file is set. The fork has already loaded it into the client-CA pool with
// AppendCertsFromPEM, which skips damaged blocks silently.
func checkClientCAFile(tlsConf *service.ParsedConfig) error {
	enabled, err := tlsConf.FieldBool("enabled")
	if err != nil {
		return fmt.Errorf("failed to fetch tls.enabled from config: %w", err)
	}
	caFile, err := tlsConf.FieldString("client_root_cas_file")
	if err != nil {
		return fmt.Errorf("failed to fetch tls.client_root_cas_file from config: %w", err)
	}
	if !enabled || caFile == "" {
		return nil
	}
	return validateClientCABundle(caFile)
}

// CertRoutingMiddlewarefunc is the connection middleware with no class map:
// every connection is labelled class "other".
var CertRoutingMiddlewarefunc = certRoutingMiddleware(nil)

// certRoutingMiddleware sets the CloudEvent source to the client leaf CN, and
// labels the request with its TLS version, key-exchange group and connection
// class (the CN looked up in classes, or "other").
func certRoutingMiddleware(classes map[string]string) io.HTTPInputMiddlewareMeta {
	return func(r *http.Request) (map[string]any, error) {
		retMeta := map[string]any{}
		version, class := "other", otherClass
		if r.TLS != nil {
			version = tlsVersionLabel(r.TLS.Version)
			for _, certChain := range r.TLS.VerifiedChains {
				firstCert := certChain[0]
				retMeta[DIMOCloudEventSource] = firstCert.Subject.CommonName
				retMeta[processors.MessageContentKey] = ConnectionContent
				class = sourceClass(classes, firstCert.Subject.CommonName)
			}
		}
		retMeta[TLSVersionKey] = version
		retMeta[TLSGroupKey] = tlsGroupLabel(r.TLS)
		retMeta[TLSClassKey] = class
		return retMeta, nil
	}
}

func AttestationMiddlewareConstructor(conf *service.ParsedConfig) (io.HTTPInputMiddlewareMeta, error) {
	return attestationMiddleware(conf)
}

func attestationMiddleware(conf *service.ParsedConfig) (func(*http.Request) (map[string]any, error), error) {
	subConf := conf.Namespace("jwt")
	issuer, err := subConf.FieldString(tokenExchangeIssuer)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch token exchange issuer from config: %w", err)
	}

	jwksURI, err := subConf.FieldString(tokenExchangeKeySetURL)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch token exchange key set url from config: %w", err)
	}

	issuerURL, err := url.Parse(issuer)
	if err != nil {
		return nil, fmt.Errorf("failed to parse issuer URL: %w", err)
	}

	jwksResource, err := keyfunc.NewDefault([]string{jwksURI})
	if err != nil {
		return nil, fmt.Errorf("failed to create a keyfunc.Keyfunc from the server's URL: %w", err)
	}
	parser := jwt.NewParser(
		jwt.WithIssuer(issuerURL.String()),
		jwt.WithValidMethods([]string{"RS256"}),
	)

	return func(r *http.Request) (map[string]any, error) {
		retMeta := map[string]any{}
		authStr := r.Header.Get("Authorization")
		tokenStr := strings.TrimSpace(strings.Replace(authStr, "Bearer ", "", 1))

		var claims Claims
		if _, err := parser.ParseWithClaims(tokenStr, &claims, jwksResource.Keyfunc); err != nil {
			return retMeta, fmt.Errorf("invalid token string: %w", err)
		}

		if claims.EthereumAddress == (zeroAddress) {
			return retMeta, ErrInvalidEthAddr
		}

		retMeta[DIMOCloudEventSource] = claims.EthereumAddress.Hex()
		retMeta[processors.MessageContentKey] = AttestationContent

		return retMeta, nil
	}, nil
}

type Claims struct {
	EmailAddress    *string        `json:"email,omitempty"`
	ProviderID      *string        `json:"provider_id,omitempty"`
	EthereumAddress common.Address `json:"ethereum_address,omitempty"`
	jwt.RegisteredClaims
}
