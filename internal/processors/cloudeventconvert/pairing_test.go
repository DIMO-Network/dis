package cloudeventconvert

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/dis/internal/processors"
	"github.com/DIMO-Network/dis/internal/processors/httpinputserver"
	"github.com/DIMO-Network/model-garage/pkg/defaultmodule"
	"github.com/DIMO-Network/model-garage/pkg/modules"
	"github.com/ethereum/go-ethereum/common"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/stretchr/testify/require"
)

var (
	pVehicleAddr   = common.HexToAddress("0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF")
	pSyntheticAddr = common.HexToAddress("0x4804e8D1661cd1a1e5dDdE1ff458A7f878c0aC6D")
	pConnection    = common.HexToAddress("0x1111111111111111111111111111111111111111")
	pOtherConn     = common.HexToAddress("0x2222222222222222222222222222222222222222")
	pExemptConn    = common.HexToAddress("0xB8E69FDfED97Ad1aA4Ceb8139d10e5ed10ab3266")
)

// fakeIdentity serves syntheticDevice lookups from a map of token id -> (connection, vehicle).
type fakeIdentity struct {
	devices map[uint64][2]any
	down    atomic.Bool
	calls   atomic.Int64
}

func (f *fakeIdentity) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	if f.down.Load() {
		http.Error(w, "down", http.StatusBadGateway)
		return
	}
	var req struct {
		Variables struct {
			ID uint64 `json:"id"`
		} `json:"variables"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	d, ok := f.devices[req.Variables.ID]
	if !ok {
		_, _ = fmt.Fprintf(w, `{"errors":[{"message":"No synthetic device with token id %d.","extensions":{"code":"NOT_FOUND"}}],"data":{"syntheticDevice":null}}`, req.Variables.ID)
		return
	}
	_, _ = fmt.Fprintf(w, `{"data":{"syntheticDevice":{"connection":{"address":"%s"},"vehicle":{"tokenId":%d}}}}`, d[0], d[1])
}

func newTestChecker(t *testing.T, f *fakeIdentity) *pairingChecker {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return newPairingChecker(srv.URL, 137, pVehicleAddr, pSyntheticAddr, []common.Address{pExemptConn})
}

func hdr(source common.Address, sdToken, vehicleToken uint64) *cloudevent.CloudEventHeader {
	return &cloudevent.CloudEventHeader{
		Source:   source.Hex(),
		Producer: fmt.Sprintf("did:erc721:137:%s:%d", pSyntheticAddr.Hex(), sdToken),
		Subject:  fmt.Sprintf("did:erc721:137:%s:%d", pVehicleAddr.Hex(), vehicleToken),
	}
}

func TestPairingCheck(t *testing.T) {
	f := &fakeIdentity{devices: map[uint64][2]any{
		10: {pConnection.Hex(), uint64(500)},
		11: {pOtherConn.Hex(), uint64(501)},
	}}
	p := newTestChecker(t, f)
	ctx := context.Background()

	require.NoError(t, p.check(ctx, hdr(pConnection, 10, 500)), "paired device under this connection")
	require.ErrorContains(t, p.check(ctx, hdr(pConnection, 10, 999)), "paired to vehicle 500")
	require.ErrorContains(t, p.check(ctx, hdr(pConnection, 11, 501)), "belongs to connection")
	require.ErrorContains(t, p.check(ctx, hdr(pConnection, 12, 500)), "does not exist")

	aftermarket := hdr(pConnection, 10, 500)
	aftermarket.Producer = "did:erc721:137:0x9c94C395cBcBDe662235E0A9d3bB87Ad708561BA:10"
	require.ErrorContains(t, p.check(ctx, aftermarket), "not a synthetic device")

	selfSubject := hdr(pConnection, 10, 500)
	selfSubject.Subject = selfSubject.Producer
	require.ErrorContains(t, p.check(ctx, selfSubject), "not a vehicle")

	wrongChain := hdr(pConnection, 10, 500)
	wrongChain.Subject = fmt.Sprintf("did:erc721:1:%s:500", pVehicleAddr.Hex())
	require.ErrorContains(t, p.check(ctx, wrongChain), "not a vehicle")

	notDID := hdr(pConnection, 10, 500)
	notDID.Producer = "0x1111111111111111111111111111111111111111"
	require.Error(t, p.check(ctx, notDID))
}

func TestPairingAppliesOnlyToDefaultModuleSources(t *testing.T) {
	p := newTestChecker(t, &fakeIdentity{})
	require.False(t, p.applies(modules.AutoPiSource.String()), "registered module")
	require.False(t, p.applies(modules.TeslaSource.String()), "registered module")
	require.False(t, p.applies(pExemptConn.Hex()), "exempt")
	require.True(t, p.applies(pConnection.Hex()))
	require.True(t, p.applies("not-an-address"))
}

func TestPairingCacheAndOutage(t *testing.T) {
	f := &fakeIdentity{devices: map[uint64][2]any{10: {pConnection.Hex(), uint64(500)}}}
	p := newTestChecker(t, f)
	now := time.Now()
	p.now = func() time.Time { return now }
	ctx := context.Background()

	require.NoError(t, p.check(ctx, hdr(pConnection, 10, 500)))
	require.NoError(t, p.check(ctx, hdr(pConnection, 10, 500)))
	require.EqualValues(t, 1, f.calls.Load(), "second check is served from cache")

	// identity-api goes down after the entry expires: the stale positive answer is used.
	f.down.Store(true)
	now = now.Add(pairingTTL + time.Second)
	require.NoError(t, p.check(ctx, hdr(pConnection, 10, 500)))

	// A device never seen before cannot be checked: unavailable, not "not paired".
	err := p.check(ctx, hdr(pConnection, 77, 500))
	require.ErrorIs(t, err, errPairingUnavailable)

	// Past the stale limit the old answer is no longer trusted.
	now = now.Add(pairingStaleMax)
	require.ErrorIs(t, p.check(ctx, hdr(pConnection, 10, 500)), errPairingUnavailable)
}

func TestProcessConnectionMsgPairing(t *testing.T) {
	f := &fakeIdentity{devices: map[uint64][2]any{10: {pConnection.Hex(), uint64(500)}}}
	proc := &cloudeventProcessor{pairing: newTestChecker(t, f)}
	// Other tests in this package override the "" (default) entry with mocks.
	modules.CloudEventRegistry.Override("", &defaultmodule.Module{})

	run := func(source common.Address, sdToken, vehicleToken uint64) *service.Message {
		body := fmt.Sprintf(`{"id":"e1","specversion":"1.0","time":"2026-12-20T10:00:00Z","producer":"did:erc721:137:%s:%d","subject":"did:erc721:137:%s:%d","data":{"signals":[{"name":"speed","timestamp":"2026-12-20T10:00:00Z","value":1}]}}`,
			pSyntheticAddr.Hex(), sdToken, pVehicleAddr.Hex(), vehicleToken)
		msg := service.NewMessage([]byte(body))
		msg.MetaSet(httpinputserver.DIMOCloudEventSource, source.Hex())
		msg.MetaSet(processors.MessageContentKey, httpinputserver.ConnectionContent)
		out, err := proc.ProcessBatch(context.Background(), service.MessageBatch{msg})
		require.NoError(t, err)
		require.Len(t, out, 1)
		require.NotEmpty(t, out[0])
		return out[0][0]
	}

	require.NoError(t, run(pConnection, 10, 500).GetError(), "paired event passes")

	forged := run(pConnection, 10, 999)
	require.ErrorContains(t, forged.GetError(), "paired to vehicle 500")
	_, unavailable := forged.MetaGet(PairingUnavailableKey)
	require.False(t, unavailable, "a mismatch is a 400, not a retry")

	require.NoError(t, run(pExemptConn, 3, 12345).GetError(), "exempt source is not checked")

	f.down.Store(true)
	down := run(pConnection, 88, 500)
	require.True(t, errors.Is(down.GetError(), errPairingUnavailable))
	v, ok := down.MetaGet(PairingUnavailableKey)
	require.True(t, ok)
	require.Equal(t, "true", v)
}
