// Package edge owns the versioned observation transport of our edge devices.
// It does not own receiver authorization, persistence, or clock authority.
package edge

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gitlab.com/fightmaster1/rfid-core/ingest"
)

const (
	Version             = 1
	Protocol            = "edge_observation_v1"
	MaxFrameBytes       = 10240
	IdentityRFID        = "rfid-v1"
	IdentityLegacyPlate = "plate-legacy-v0"
	ClockOperator       = "operator_confirmed"
	ClockSynchronized   = "synchronized"
	ClockSource         = "source_timestamp"
	ClockLegacy         = "legacy_unverified"
)

func Decode(payload []byte) (ingest.Event, error) {
	if len(payload) > MaxFrameBytes {
		return ingest.Event{}, errors.New("edge frame exceeds limit")
	}
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return ingest.Event{}, errors.New("edge frame must be a JSON object")
	}
	var event ingest.Event
	if err := json.Unmarshal(trimmed, &event); err != nil {
		return ingest.Event{}, fmt.Errorf("edge JSON: %w", err)
	}
	if err := Validate(event); err != nil {
		return ingest.Event{}, err
	}
	return event, nil
}

func Encode(event ingest.Event) ([]byte, error) {
	if err := Validate(event); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(event)
	if err == nil && len(payload) > MaxFrameBytes {
		return nil, errors.New("edge frame exceeds limit")
	}
	return payload, err
}

func Validate(event ingest.Event) error {
	if event.EdgeVersion != Version {
		return errors.New("unsupported edge version")
	}
	if event.ExternalEventID <= 0 || event.ObservationVersion != ingest.ObservationVersion1 ||
		event.OriginSequence == 0 || event.OriginSequence > math.MaxInt64 {
		return errors.New("edge event binding and complete origin v1 are required")
	}
	for name, value := range map[string]string{
		"source_session_id": event.SourceSessionID, "capture_source_id": event.CaptureSourceID,
		"origin_instance_id": event.OriginInstanceID, "origin_system": event.OriginSystem,
		"clock_evidence_id": event.ClockEvidenceID,
	} {
		if !ValidToken(value) {
			return fmt.Errorf("invalid edge %s", name)
		}
	}
	// Keep the wire interoperable with the existing origin-v1 contract at all
	// recipients, rather than accepting metadata that a later hop must truncate.
	if len(event.OriginSystem) > 64 {
		return errors.New("edge origin_system exceeds 64 bytes")
	}
	if !validText(event.Board, 128, true) || !validText(event.PC, 128, false) ||
		!validText(event.DeviceType, 64, false) || !validText(event.PlateID, 128, false) {
		return errors.New("invalid edge device fields")
	}
	if len(event.EPC) < 6 || len(event.EPC) > 128 {
		return errors.New("invalid edge EPC length")
	}
	if _, err := hex.DecodeString(event.EPC); err != nil {
		return errors.New("edge EPC must contain whole hexadecimal bytes")
	}
	if event.Ant < 0 || event.Ant > 255 || event.Time <= 0 || event.Number < 0 || event.Cnt < 0 || event.CheckpointID < 0 || event.Status != 0 {
		return errors.New("invalid edge observation values")
	}
	timestamp, err := time.Parse(time.RFC3339Nano, event.RTC)
	if err != nil || timestamp.UnixMilli() != event.Time || timestamp.Nanosecond()%int(time.Millisecond) != 0 {
		return errors.New("edge RTC must agree with millisecond time")
	}
	switch event.ClockQuality {
	case ClockOperator, ClockSynchronized, ClockSource, ClockLegacy:
	default:
		return errors.New("unsupported edge clock quality")
	}
	var expectedID string
	switch event.IdentityProfile {
	case IdentityRFID:
		if event.EPC != strings.ToUpper(event.EPC) {
			return errors.New("rfid-v1 EPC must be normalized")
		}
		expectedID = ingest.RFIDReadID(event.Board, event.EPC, event.Time, event.Ant)
	case IdentityLegacyPlate:
		if event.ClockQuality != ClockLegacy {
			return errors.New("legacy plate time must remain explicitly unverified")
		}
		expectedID = ingest.LegacyPlateReadID(event.Board, event.EPC, event.Time)
	default:
		return errors.New("unsupported edge identity profile")
	}
	if event.ID != expectedID {
		return errors.New("edge observation ID does not match immutable content")
	}
	return nil
}

// ACK is called only for validated and durably accepted observations. Its
// scope prevents a legacy OK or an ACK from another session from draining work.
func ACK(event ingest.Event) []byte {
	return []byte("edge-v1 " + strconv.FormatInt(event.ExternalEventID, 10) + " " + event.SourceSessionID + " " + event.ID + "\n")
}

func ValidToken(value string) bool {
	if len(value) == 0 || len(value) > 96 {
		return false
	}
	for _, c := range value {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.ContainsRune("-_.:", c)) {
			return false
		}
	}
	return true
}

func validText(value string, limit int, required bool) bool {
	if (required && value == "") || len(value) > limit || strings.TrimSpace(value) != value || !utf8.ValidString(value) {
		return false
	}
	return strings.IndexFunc(value, unicode.IsControl) == -1
}

// SamePhysicalRead allows an identical read already received through a native
// route to remain first-writer-owned. It never authorizes overwriting metadata.
// Event authorization/matching is still the receiver's responsibility.
func SamePhysicalRead(a, b ingest.Event) bool {
	return a.ID == b.ID && a.Board == b.Board && strings.EqualFold(a.EPC, b.EPC) &&
		a.Time == b.Time && a.Ant == b.Ant && a.Number == b.Number
}
