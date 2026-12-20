package cloudeventconvert

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/dis/internal/processors"
	"github.com/DIMO-Network/dis/internal/processors/httpinputserver"
	"github.com/DIMO-Network/dis/internal/ratedlogger"
	"github.com/DIMO-Network/model-garage/pkg/autopi"
	"github.com/DIMO-Network/model-garage/pkg/hashdog"
	"github.com/DIMO-Network/model-garage/pkg/kaufmann"
	"github.com/DIMO-Network/model-garage/pkg/modules"
	"github.com/DIMO-Network/model-garage/pkg/ruptela"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	cloudEventTypeKey     = "dimo_cloudevent_type"
	cloudEventProducerKey = "dimo_cloudevent_producer"
	cloudEventSubjectKey  = "dimo_cloudevent_subject"
	cloudEventIDKey       = "dimo_cloudevent_id"

	cloudEventValidContentType = "dimo_valid_cloudevent"

	// MaxHeaderBytes caps the JSON-serialized size of a CloudEvent header
	// (every field except data and data_base64). No individual header field
	// has its own length limit, so without this any string field, Tags entry,
	// or Extras value could balloon ClickHouse rows and Parquet columns
	// downstream.
	MaxHeaderBytes = 8 * 1024
)

var erc1271magicValue = [4]byte{0x16, 0x26, 0xba, 0x7e}
var validCharacters = regexp.MustCompile(`^[a-zA-Z0-9\-_/,. :]+$`)

// allowedContentTypes is the whitelist of MIME types accepted for CloudEvent data.
var allowedContentTypes = map[string]struct{}{
	"application/json": {},
	"image/png":        {},
	"image/jpeg":       {},
	"application/pdf":  {},
}

type cloudeventProcessor struct {
	logger          *service.Logger
	producerLoggers map[string]*ratedlogger.Logger
	ethClient       *ethclient.Client
	// pairing is nil when no identity-api URL is configured (tests, local).
	pairing *pairingChecker
}

// PairingUnavailableKey is set on a message whose pairing check could not run;
// the stream answers it with a 500 instead of a 400 so the sender retries.
const PairingUnavailableKey = "dimo_pairing_unavailable"

// Close to fulfill the service.Processor interface.
func (*cloudeventProcessor) Close(context.Context) error {
	return nil
}

func newCloudConvertProcessor(client *ethclient.Client, lgr *service.Logger, chainID uint64, vehicleAddr, aftermarketAddr, syntheticAddr common.Address, pairing *pairingChecker) *cloudeventProcessor {
	// AutoPi
	autoPiModule := &autopi.Module{
		AftermarketContractAddr: aftermarketAddr,
		VehicleContractAddr:     vehicleAddr,
		ChainID:                 chainID,
	}
	modules.CloudEventRegistry.Override(modules.AutoPiSource.String(), autoPiModule)

	// Ruptela
	ruptelaModule := &ruptela.Module{
		AftermarketContractAddr: aftermarketAddr,
		VehicleContractAddr:     vehicleAddr,
		ChainID:                 chainID}
	modules.CloudEventRegistry.Override(modules.RuptelaSource.String(), ruptelaModule)

	// Kaufmann — carries both Ruptela ("r/") and Queclink/Kamaleon ("kam/")
	// telemetry on one connection, routed by the event ds. AftermarketContractAddr
	// is the synthetic device contract (Kaufmann devices are synthetic devices), so
	// the producer DID resolves to the synthetic NFT as before.
	kaufmannModule := &kaufmann.Module{
		AftermarketContractAddr: syntheticAddr,
		VehicleContractAddr:     vehicleAddr,
		ChainID:                 chainID,
	}
	modules.CloudEventRegistry.Override(modules.KaufmannSource.String(), kaufmannModule)

	// HashDog
	hashDogModule := &hashdog.Module{
		AftermarketContractAddr: aftermarketAddr,
		VehicleContractAddr:     vehicleAddr,
		ChainID:                 chainID}
	modules.CloudEventRegistry.Override(modules.HashDogSource.String(), hashDogModule)

	return &cloudeventProcessor{
		logger:    lgr,
		ethClient: client,
		pairing:   pairing,
	}
}

// ProcessBatch converts a batch of messages to cloud events.
func (c *cloudeventProcessor) ProcessBatch(ctx context.Context, msgs service.MessageBatch) ([]service.MessageBatch, error) {
	retBatches := make([]service.MessageBatch, 0, len(msgs))
	for _, msg := range msgs {
		retBatches = append(retBatches, c.processMsg(ctx, msg))
	}
	return retBatches, nil
}

// untrustedInputMetadata are metadata keys later processors treat as internal
// state. The HTTP inputs copy request query parameters and cookies into
// metadata, so a caller could otherwise set them. They are deleted here, in Go,
// because a Bloblang mutation re-encodes the JSON body (sorted keys), which
// breaks attestation signatures over the original bytes.
var untrustedInputMetadata = []string{
	"dimo_blob",
	"dimo_clickhouse_cloudevent",
	"dimo_cloudevent_id",
	"dimo_cloudevent_producer",
	"dimo_cloudevent_subject",
	"dimo_cloudevent_type",
	"dimo_component",
	"dimo_data_index_key",
	"dimo_error_message",
	"dimo_pairing_unavailable",
	"dimo_parquet_count",
	"dimo_parquet_path",
	"dimo_parquet_size",
	"dimo_s3_content_type",
	"dimo_s3_upload_key",
	"dimo_voids_id",
	"error",
	"fallback_error",
	"response_status",
	"response_message",
	"cloudevent_id",
	"cloudevent_source",
}

func (c *cloudeventProcessor) processMsg(ctx context.Context, msg *service.Message) service.MessageBatch {
	for _, k := range untrustedInputMetadata {
		msg.MetaDelete(k)
	}
	msgBytes, err := msg.AsBytes()
	if err != nil {
		processors.SetError(msg, processorName, "failed to get message as bytes", err)
		return service.MessageBatch{msg}
	}
	source, ok := msg.MetaGet(httpinputserver.DIMOCloudEventSource)
	if !ok {
		processors.SetError(msg, processorName, "failed to get source from message metadata", nil)
		return service.MessageBatch{msg}
	}

	contentType, ok := msg.MetaGet(processors.MessageContentKey)
	if !ok {
		processors.SetError(msg, processorName, "failed to get content type from message metadata", nil)
		return service.MessageBatch{msg}
	}

	switch contentType {
	case httpinputserver.ConnectionContent:
		return c.processConnectionMsg(ctx, msg, msgBytes, source)
	case httpinputserver.AttestationContent:
		return c.processAttestationMsg(ctx, msg, msgBytes, source)
	default:
		processors.SetError(msg, processorName, "Internal error", errors.New("unknown content type"))
		return service.MessageBatch{msg}
	}
}

// validateHeadersAndSetDefaults validates the cloud event header and fills in defaults.
// isBase64 indicates whether the event payload arrived as data_base64 rather than data;
// it controls how the data content type is defaulted and validated.
func validateHeadersAndSetDefaults(event *cloudevent.CloudEventHeader, source, defaultID string, isBase64 bool) error {
	event.Source = source

	if event.Subject == "" {
		event.Subject = event.Producer
	}

	if event.Time.IsZero() {
		event.Time = time.Now().UTC()
	}

	if event.ID == "" {
		event.ID = defaultID
	}
	if event.SpecVersion == "" {
		event.SpecVersion = "1.0"
	}
	if err := validateAndSetContentType(event, isBase64); err != nil {
		return err
	}

	if !ValidIdentifier(event.ID) {
		return fmt.Errorf("invalid id: %s", event.ID)
	}
	if !ValidIdentifier(event.SpecVersion) {
		return fmt.Errorf("invalid specversion: %s", event.SpecVersion)
	}
	if !ValidIdentifier(event.DataContentType) {
		return fmt.Errorf("invalid data content type: %s", event.DataContentType)
	}
	if event.DataSchema != "" && !ValidIdentifier(event.DataSchema) {
		return fmt.Errorf("invalid data schema: %s", event.DataSchema)
	}
	if event.DataVersion != "" && !ValidIdentifier(event.DataVersion) {
		return fmt.Errorf("invalid data version: %s", event.DataVersion)
	}
	if event.Type != "" && !ValidIdentifier(event.Type) {
		return fmt.Errorf("invalid data type: %s", event.Type)
	}
	if event.Subject != "" && !ValidIdentifier(event.Subject) {
		return fmt.Errorf("invalid subject: %s", event.Subject)
	}
	if event.Producer != "" && !ValidIdentifier(event.Producer) {
		return fmt.Errorf("invalid producer: %s", event.Producer)
	}

	b, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal header for size check: %w", err)
	}
	if len(b) > MaxHeaderBytes {
		return fmt.Errorf("header size %d exceeds max %d", len(b), MaxHeaderBytes)
	}

	return nil
}

func setMetaData(hdr *cloudevent.CloudEventHeader, msg *service.Message) {
	msg.MetaSetMut(cloudEventTypeKey, hdr.Type)
	msg.MetaSetMut(cloudEventProducerKey, hdr.Producer)
	msg.MetaSetMut(cloudEventSubjectKey, hdr.Subject)
	msg.MetaSetMut(cloudEventIDKey, hdr.ID)
	msg.MetaSetMut(httpinputserver.DIMOCloudEventSource, hdr.Source)
}

func ValidIdentifier(str string) bool {
	return validCharacters.MatchString(str)
}

// validateAndSetContentType applies the content type rules to the event header.
//   - If the event uses data_base64, datacontenttype must be set explicitly.
//   - Otherwise the data field is treated as JSON: an empty value is defaulted to
//     application/json and any other value is rejected.
//   - In all cases, datacontenttype must be one of the whitelisted MIME types.
func validateAndSetContentType(event *cloudevent.CloudEventHeader, isBase64 bool) error {
	if isBase64 {
		if event.DataContentType == "" {
			return errors.New("datacontenttype is required for data_base64 events")
		}
	} else {
		if event.DataContentType == "" {
			event.DataContentType = "application/json"
		}
		if event.DataContentType != "application/json" {
			return fmt.Errorf("datacontenttype %q is not allowed for data events: must be application/json", event.DataContentType)
		}
	}
	if _, ok := allowedContentTypes[event.DataContentType]; !ok {
		return fmt.Errorf("datacontenttype %q is not in the allowed list", event.DataContentType)
	}
	return nil
}
