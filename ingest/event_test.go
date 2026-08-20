package ingest

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLegacyEventJSONOmitsOriginMetadata(t *testing.T) {
	payload, err := json.Marshal(Event{ID: "legacy", Board: "Feibot:U659"})
	if err != nil {
		t.Fatalf("marshal legacy event: %v", err)
	}

	encoded := string(payload)
	for _, key := range []string{
		"observation_version",
		"capture_source_id",
		"origin_system",
		"origin_instance_id",
		"origin_sequence",
	} {
		if strings.Contains(encoded, key) {
			t.Fatalf("legacy payload unexpectedly contains %q: %s", key, encoded)
		}
	}
}

func TestEventOriginMetadataJSONRoundTrip(t *testing.T) {
	want := Event{
		ID:                 "stable-observation-id",
		Board:              "checkpoint:finish",
		ObservationVersion: ObservationVersion1,
		CaptureSourceID:    "stopwatch:device-a:finish",
		OriginSystem:       "stopwatch",
		OriginInstanceID:   "device-a",
		OriginSequence:     42,
	}

	payload, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}

	var got Event
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}

	if got != want {
		t.Fatalf("round trip mismatch:\n got: %#v\nwant: %#v", got, want)
	}
}

func TestOriginMetadataDoesNotChangeObservationIdentity(t *testing.T) {
	legacy := Event{ID: "same-id", Board: "Feibot:U659", EPC: "ABC", Time: 123, Ant: 1}
	versioned := legacy
	versioned.ObservationVersion = ObservationVersion1
	versioned.CaptureSourceID = "feibot:U659:ant-1"
	versioned.OriginSystem = "rfid-hub"
	versioned.OriginInstanceID = "hub-a"
	versioned.OriginSequence = 7

	if legacy.ID != versioned.ID {
		t.Fatalf("origin metadata changed observation id: %q != %q", legacy.ID, versioned.ID)
	}
}
