package cloudeventconvert

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/model-garage/pkg/modules"
	"github.com/ethereum/go-ethereum/common"
)

// Connections without a registered model-garage module fall back to the
// default module, which takes subject and producer from the payload. The cert
// only proves the source (the connection). pairingChecker closes that gap: for
// such a source every event must come from a synthetic device minted under that
// connection and paired to the subject vehicle, as identity-api reports it.

const (
	pairingTTL         = 10 * time.Minute
	pairingNotFoundTTL = time.Minute
	// A positive answer older than pairingTTL is still used while identity-api
	// is failing, up to this age, so a short outage drops nothing that was
	// flowing before it.
	pairingStaleMax  = 24 * time.Hour
	pairingCacheMax  = 100_000
	identityTimeout  = 5 * time.Second
	identityMaxBody  = 1 << 20
	syntheticQuery   = `query($id: Int!) { syntheticDevice(by: {tokenId: $id}) { connection { address } vehicle { tokenId } } }`
	notFoundErrorTag = "NOT_FOUND"
)

// errPairingUnavailable marks a check that could not be completed (identity-api
// unreachable). The caller answers 500 so the sender retries; a 400 tells some
// senders the vehicle is gone.
var errPairingUnavailable = errors.New("pairing check unavailable")

type syntheticPairing struct {
	connection     common.Address
	vehicleTokenID uint64
}

type pairingEntry struct {
	pairing syntheticPairing
	found   bool
	fetched time.Time
}

type pairingChecker struct {
	identityURL   string
	client        *http.Client
	chainID       uint64
	vehicleAddr   common.Address
	syntheticAddr common.Address
	// exempt sources skip the check. Their senders are DIMO-operated and do
	// not mint a synthetic device per vehicle (the vehicle simulator).
	exempt map[common.Address]struct{}
	now    func() time.Time

	mu    sync.Mutex
	cache map[uint64]pairingEntry
}

func newPairingChecker(identityURL string, chainID uint64, vehicleAddr, syntheticAddr common.Address, exempt []common.Address) *pairingChecker {
	ex := make(map[common.Address]struct{}, len(exempt))
	for _, a := range exempt {
		ex[a] = struct{}{}
	}
	return &pairingChecker{
		identityURL:   identityURL,
		client:        &http.Client{Timeout: identityTimeout},
		chainID:       chainID,
		vehicleAddr:   vehicleAddr,
		syntheticAddr: syntheticAddr,
		exempt:        ex,
		now:           time.Now,
		cache:         make(map[uint64]pairingEntry),
	}
}

// applies reports whether events from source must pass the pairing check:
// the source uses the default module and is not exempt.
func (p *pairingChecker) applies(source string) bool {
	if _, ok := modules.CloudEventRegistry.Get(source); ok {
		return false
	}
	if common.IsHexAddress(source) {
		if _, ok := p.exempt[common.HexToAddress(source)]; ok {
			return false
		}
	}
	return true
}

// check verifies one normalized connection header.
func (p *pairingChecker) check(ctx context.Context, hdr *cloudevent.CloudEventHeader) error {
	if !common.IsHexAddress(hdr.Source) {
		return fmt.Errorf("source %q is not a connection address", hdr.Source)
	}
	source := common.HexToAddress(hdr.Source)

	subject, err := cloudevent.DecodeERC721DID(hdr.Subject)
	if err != nil {
		return fmt.Errorf("subject must be a vehicle DID: %w", err)
	}
	if subject.ChainID != p.chainID || subject.ContractAddress != p.vehicleAddr || !subject.TokenID.IsUint64() {
		return fmt.Errorf("subject %s is not a vehicle", hdr.Subject)
	}
	producer, err := cloudevent.DecodeERC721DID(hdr.Producer)
	if err != nil {
		return fmt.Errorf("producer must be a synthetic device DID: %w", err)
	}
	if producer.ChainID != p.chainID || producer.ContractAddress != p.syntheticAddr ||
		!producer.TokenID.IsUint64() || producer.TokenID.Uint64() == 0 || producer.TokenID.Uint64() > math.MaxInt32 {
		return fmt.Errorf("producer %s is not a synthetic device", hdr.Producer)
	}

	pairing, found, err := p.lookup(ctx, producer.TokenID.Uint64())
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("synthetic device %d does not exist", producer.TokenID.Uint64())
	}
	if pairing.connection != source {
		return fmt.Errorf("synthetic device %d belongs to connection %s, not %s", producer.TokenID.Uint64(), pairing.connection.Hex(), source.Hex())
	}
	if pairing.vehicleTokenID != subject.TokenID.Uint64() {
		return fmt.Errorf("synthetic device %d is paired to vehicle %d, not %d", producer.TokenID.Uint64(), pairing.vehicleTokenID, subject.TokenID.Uint64())
	}
	return nil
}

func (p *pairingChecker) lookup(ctx context.Context, tokenID uint64) (syntheticPairing, bool, error) {
	now := p.now()
	p.mu.Lock()
	entry, cached := p.cache[tokenID]
	p.mu.Unlock()
	if cached {
		ttl := pairingTTL
		if !entry.found {
			ttl = pairingNotFoundTTL
		}
		if now.Sub(entry.fetched) < ttl {
			return entry.pairing, entry.found, nil
		}
	}

	pairing, found, err := p.fetch(ctx, tokenID)
	if err != nil {
		if cached && entry.found && now.Sub(entry.fetched) < pairingStaleMax {
			return entry.pairing, true, nil
		}
		return syntheticPairing{}, false, fmt.Errorf("%w: %w", errPairingUnavailable, err)
	}

	p.mu.Lock()
	if len(p.cache) >= pairingCacheMax {
		clear(p.cache)
	}
	p.cache[tokenID] = pairingEntry{pairing: pairing, found: found, fetched: now}
	p.mu.Unlock()
	return pairing, found, nil
}

type syntheticDeviceResponse struct {
	Data struct {
		SyntheticDevice *struct {
			Connection struct {
				Address string `json:"address"`
			} `json:"connection"`
			Vehicle struct {
				TokenID uint64 `json:"tokenId"`
			} `json:"vehicle"`
		} `json:"syntheticDevice"`
	} `json:"data"`
	Errors []struct {
		Message    string `json:"message"`
		Extensions struct {
			Code string `json:"code"`
		} `json:"extensions"`
	} `json:"errors"`
}

func (p *pairingChecker) fetch(ctx context.Context, tokenID uint64) (syntheticPairing, bool, error) {
	body, err := json.Marshal(map[string]any{
		"query":     syntheticQuery,
		"variables": map[string]any{"id": tokenID},
	})
	if err != nil {
		return syntheticPairing{}, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.identityURL, bytes.NewReader(body))
	if err != nil {
		return syntheticPairing{}, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return syntheticPairing{}, false, err
	}
	defer resp.Body.Close() //nolint:errcheck
	raw, err := io.ReadAll(io.LimitReader(resp.Body, identityMaxBody))
	if err != nil {
		return syntheticPairing{}, false, err
	}
	if resp.StatusCode != http.StatusOK {
		return syntheticPairing{}, false, fmt.Errorf("identity-api status %d", resp.StatusCode)
	}
	var out syntheticDeviceResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return syntheticPairing{}, false, fmt.Errorf("identity-api response: %w", err)
	}
	if sd := out.Data.SyntheticDevice; sd != nil {
		if !common.IsHexAddress(sd.Connection.Address) {
			return syntheticPairing{}, false, fmt.Errorf("identity-api returned connection %q", sd.Connection.Address)
		}
		return syntheticPairing{
			connection:     common.HexToAddress(sd.Connection.Address),
			vehicleTokenID: sd.Vehicle.TokenID,
		}, true, nil
	}
	for _, e := range out.Errors {
		if e.Extensions.Code == notFoundErrorTag {
			return syntheticPairing{}, false, nil
		}
	}
	if len(out.Errors) > 0 {
		return syntheticPairing{}, false, fmt.Errorf("identity-api: %s", out.Errors[0].Message)
	}
	return syntheticPairing{}, false, errors.New("identity-api returned no synthetic device")
}
