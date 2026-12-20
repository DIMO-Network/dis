package cloudeventconvert

import (
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	processorName               = "dimo_cloudevent_convert"
	didValuesFieldName          = "did_values"
	vehicleAddressFieldName     = "vehicle_nft_address"
	aftermarketAddressFieldName = "aftermarket_nft_address"
	syntheticAddressFieldName   = "synthetic_nft_address"
	chainIDFieldName            = "chain_id"
	rpcURLFieldName             = "rpc_url"
	identityURLFieldName        = "identity_api_url"
	pairingExemptFieldName      = "pairing_exempt_sources"
)

var configSpec = service.NewConfigSpec().
	Summary("Converts raw payloads into cloudevents").
	Field(service.NewIntField(chainIDFieldName).Description("Chain Id for the Ethereum network")).
	Field(service.NewStringField(vehicleAddressFieldName).Description("Ethereum address for the vehicles contract")).
	Field(service.NewStringField(aftermarketAddressFieldName).Description("Ethereum address for the aftermarket contract")).
	Field(service.NewStringField(syntheticAddressFieldName).Description("Ethereum address for the synthetic device contract")).
	Field(service.NewStringField(rpcURLFieldName).Description("RPC URL")).
	Field(service.NewStringField(identityURLFieldName).
		Description("identity-api GraphQL URL. When set, connections without a registered module must send events from a synthetic device minted under the connection and paired to the subject vehicle. Empty turns the check off.").
		Default("")).
	Field(service.NewStringField(pairingExemptFieldName).
		Description("Comma-separated connection addresses that skip the pairing check.").
		Default(""))

func init() {
	err := service.RegisterBatchProcessor(processorName, configSpec, ctor)
	if err != nil {
		panic(err)
	}
}

func ctor(cfg *service.ParsedConfig, mgr *service.Resources) (service.BatchProcessor, error) {
	vehicleAddress, err := cfg.FieldString(vehicleAddressFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", vehicleAddressFieldName, err)
	}
	if !common.IsHexAddress(vehicleAddress) {
		return nil, fmt.Errorf("invalid vehicle contract address: %s", vehicleAddress)
	}
	aftermarketAddress, err := cfg.FieldString(aftermarketAddressFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", aftermarketAddressFieldName, err)
	}
	if !common.IsHexAddress(aftermarketAddress) {
		return nil, fmt.Errorf("invalid aftermarket contract address: %s", aftermarketAddress)
	}
	syntheticAddress, err := cfg.FieldString(syntheticAddressFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", syntheticAddressFieldName, err)
	}
	if !common.IsHexAddress(syntheticAddress) {
		return nil, fmt.Errorf("invalid synthetic contract address: %s", syntheticAddress)
	}
	chainID, err := cfg.FieldInt(chainIDFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", chainIDFieldName, err)
	}
	rpcUrl, err := cfg.FieldString(rpcURLFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", rpcURLFieldName, err)
	}

	client, err := ethclient.Dial(rpcUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to rpc url %s: %w", rpcURLFieldName, err)
	}

	identityURL, err := cfg.FieldString(identityURLFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", identityURLFieldName, err)
	}
	exemptRaw, err := cfg.FieldString(pairingExemptFieldName)
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", pairingExemptFieldName, err)
	}
	var exempt []common.Address
	for _, a := range strings.Split(exemptRaw, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if !common.IsHexAddress(a) {
			return nil, fmt.Errorf("invalid %s entry: %q", pairingExemptFieldName, a)
		}
		exempt = append(exempt, common.HexToAddress(a))
	}
	var pairing *pairingChecker
	if identityURL != "" {
		pairing = newPairingChecker(identityURL, uint64(chainID),
			common.HexToAddress(vehicleAddress), common.HexToAddress(syntheticAddress), exempt)
	} else {
		mgr.Logger().Warn("identity_api_url is empty: connections without a registered module are not pairing-checked")
	}

	return newCloudConvertProcessor(client, mgr.Logger(), uint64(chainID),
		common.HexToAddress(vehicleAddress),
		common.HexToAddress(aftermarketAddress),
		common.HexToAddress(syntheticAddress), pairing), nil
}
