package edge

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"gitlab.com/fightmaster1/rfid-core/ingest"
)

func golden(t *testing.T) ([]byte, ingest.Event) {
	t.Helper()
	payload, err := os.ReadFile("testdata/observation-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	event, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.TrimSpace(payload), event
}

func TestGoldenRoundTripAndScopedACK(t *testing.T) {
	payload, event := golden(t)
	encoded, err := Encode(event)
	if err != nil || !bytes.Equal(encoded, payload) {
		t.Fatalf("encoded=%s err=%v", encoded, err)
	}
	if got := string(ACK(event)); got != "edge-v1 230557 session-test d3c2a6525b360eb97fb3e1aebfb34004\n" {
		t.Fatal(got)
	}
	for _, mutate := range []func(*ingest.Event){
		func(e *ingest.Event) { e.ExternalEventID++ },
		func(e *ingest.Event) { e.SourceSessionID += "-new" },
		func(e *ingest.Event) { e.ID = strings.Repeat("a", 32) },
	} {
		other := event
		mutate(&other)
		if bytes.Equal(ACK(event), ACK(other)) {
			t.Fatal("ACK not scoped to captured binding")
		}
	}
}

func TestRefusePartialFutureOrCorruptEnvelope(t *testing.T) {
	_, event := golden(t)
	for name, mutate := range map[string]func(*ingest.Event){
		"version":          func(e *ingest.Event) { e.EdgeVersion = 2 },
		"missing_version":  func(e *ingest.Event) { e.EdgeVersion = 0 },
		"event":            func(e *ingest.Event) { e.ExternalEventID = 0 },
		"sequence":         func(e *ingest.Event) { e.OriginSequence = 0 },
		"origin":           func(e *ingest.Event) { e.OriginInstanceID = "" },
		"metadata_version": func(e *ingest.Event) { e.ObservationVersion = 0 },
		"session":          func(e *ingest.Event) { e.SourceSessionID = "" },
		"ack_injection":    func(e *ingest.Event) { e.SourceSessionID = "a\nb" },
		"long_identity":    func(e *ingest.Event) { e.OriginInstanceID = strings.Repeat("a", 97) },
		"long_system":      func(e *ingest.Event) { e.OriginSystem = strings.Repeat("a", 65) },
		"time_mismatch":    func(e *ingest.Event) { e.Time++ },
		"sub_millisecond":  func(e *ingest.Event) { e.RTC = "2026-09-10T12:00:00.123456Z" },
		"hash":             func(e *ingest.Event) { e.ID = strings.Repeat("a", 32) },
		"profile":          func(e *ingest.Event) { e.IdentityProfile = "unknown" },
		"antenna":          func(e *ingest.Event) { e.Ant = -1 },
		"status":           func(e *ingest.Event) { e.Status = 1 },
		"number":           func(e *ingest.Event) { e.Number = -1 },
		"board":            func(e *ingest.Event) { e.Board = "plate\n" },
		"epc":              func(e *ingest.Event) { e.EPC = "nothex" },
		"case":             func(e *ingest.Event) { e.EPC = strings.ToLower(e.EPC) },
		"clock":            func(e *ingest.Event) { e.ClockQuality = "unknown" },
		"clock_reference":  func(e *ingest.Event) { e.ClockEvidenceID = "" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := event
			mutate(&bad)
			if _, err := Encode(bad); err == nil {
				t.Fatal("encoded invalid event")
			}
			payload, _ := json.Marshal(bad)
			if _, err := Decode(payload); err == nil {
				t.Fatal("decoded invalid event")
			}
		})
	}
	for _, raw := range []string{"", "null", "[]", "[{}]", "{}", "{", strings.Repeat(" ", MaxFrameBytes+1)} {
		if _, err := Decode([]byte(raw)); err == nil {
			t.Fatal("accepted malformed envelope")
		}
	}
}

func TestLegacyPlateIdentityAndCaseAreNotRewritten(t *testing.T) {
	_, event := golden(t)
	event.EPC = strings.ToLower(event.EPC)
	event.IdentityProfile, event.ClockQuality = IdentityLegacyPlate, ClockLegacy
	event.ID = ingest.LegacyPlateReadID(event.Board, event.EPC, event.Time)
	payload, err := Encode(event)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(payload)
	if err != nil || !reflect.DeepEqual(got, event) {
		t.Fatalf("%+v %v", got, err)
	}
	if event.ID == ingest.RFIDReadID(event.Board, event.EPC, event.Time, event.Ant) {
		t.Fatal("legacy identity migrated implicitly")
	}
	event.ClockQuality = ClockSynchronized
	if _, err := Encode(event); err == nil {
		t.Fatal("upgraded historical clock quality")
	}
}

func TestUnknownAdditiveFieldAndEquivalentRTCOffset(t *testing.T) {
	payload, event := golden(t)
	extended := append(append([]byte{}, payload[:len(payload)-1]...), []byte(`,"future_hint":true}`)...)
	got, err := Decode(extended)
	if err != nil || got != event {
		t.Fatalf("%+v %v", got, err)
	}
	event.RTC = "2026-09-10T16:00:00.123+04:00"
	if err := Validate(event); err != nil {
		t.Fatal(err)
	}
}

func TestOriginSystemStorageBoundary(t *testing.T) {
	_, event := golden(t)
	event.OriginSystem = strings.Repeat("a", 64)
	if _, err := Encode(event); err != nil {
		t.Fatal(err)
	}
	event.OriginSystem += "a"
	if _, err := Encode(event); err == nil {
		t.Fatal("accepted origin metadata that downstream storage would truncate")
	}
}

func TestPhysicalDuplicateDoesNotTransferOrigin(t *testing.T) {
	_, event := golden(t)
	native := event
	native.EdgeVersion = 0
	native.OriginSystem = "chrono-desk"
	native.OriginInstanceID = "first-producer"
	if !SamePhysicalRead(event, native) {
		t.Fatal("native/edge physical duplicate not recognized")
	}
	native.Ant++
	if SamePhysicalRead(event, native) {
		t.Fatal("different antenna collapsed")
	}
}
