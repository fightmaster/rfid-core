package tcp

import (
	"strings"
	"testing"
	"time"
)

func TestDecodeJSONStreamSkipsNonJSON(t *testing.T) {
	// Simulate a Feibot device echoing "ok\n" between two JSON messages.
	input := strings.NewReader(`{"a":1}` + "\nok\n" + `{"a":2}` + "\n")

	var got []string
	err := decodeJSONStream(input, 0, func(raw []byte) bool {
		got = append(got, string(raw))
		return true
	})
	if err != nil && err.Error() != "EOF" {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 messages, got %d: %v", len(got), got)
	}
}

func TestMyRaceNanoAdapterParseSuccess(t *testing.T) {
	adapter := MyRaceNanoAdapter{
		Location: time.FixedZone("+04", 4*60*60),
	}

	event, err := adapter.Parse([]byte("5858;20260304;072448;1;1;446365;0"))
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}

	if event.Number != 5858 {
		t.Fatalf("unexpected number: %d", event.Number)
	}
	if event.Status != 0 {
		t.Fatalf("unexpected status: %d", event.Status)
	}
	if event.Board != "MyRaceNano:446365" {
		t.Fatalf("unexpected board: %q", event.Board)
	}
	if event.EPC != "" {
		t.Fatalf("unexpected epc: %q", event.EPC)
	}
	if event.PlateID != "446365" {
		t.Fatalf("unexpected plate id: %q", event.PlateID)
	}
	if event.ExternalEventID != 1 {
		t.Fatalf("unexpected external event id: %d", event.ExternalEventID)
	}
	if event.CheckpointID != 1 {
		t.Fatalf("unexpected checkpoint id: %d", event.CheckpointID)
	}
	if event.DeviceType != "MyRaceNano" {
		t.Fatalf("unexpected device type: %q", event.DeviceType)
	}
	if event.ID == "" {
		t.Fatal("expected deterministic id")
	}
	if !strings.HasPrefix(event.RTC, "2026-03-04T07:24:48") {
		t.Fatalf("unexpected rtc: %q", event.RTC)
	}
}

func TestMyRaceNanoAdapterParseMissingFields(t *testing.T) {
	adapter := MyRaceNanoAdapter{}

	cases := []struct {
		name    string
		payload string
		want    string
	}{
		{name: "too_few_fields", payload: "5858;20260304;072448;1;1;446365", want: "expected 7 fields"},
		{name: "missing_number", payload: ";20260304;072448;1;1;446365;0", want: "missing number"},
		{name: "missing_date", payload: "5858;;072448;1;1;446365;0", want: "missing date"},
		{name: "missing_time", payload: "5858;20260304;;1;1;446365;0", want: "missing time"},
		{name: "missing_plate_id", payload: "5858;20260304;072448;1;1;;0", want: "missing plate_id"},
		{name: "missing_status", payload: "5858;20260304;072448;1;1;446365;", want: "missing status"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := adapter.Parse([]byte(tc.payload))
			if err == nil {
				t.Fatal("expected parse error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestMyRaceNanoAdapterParseInvalidFormat(t *testing.T) {
	adapter := MyRaceNanoAdapter{}

	cases := []struct {
		name    string
		payload string
		want    string
	}{
		{name: "invalid_number", payload: "abc;20260304;072448;1;1;446365;0", want: "invalid number"},
		{name: "invalid_event_id", payload: "5858;20260304;072448;abc;1;446365;0", want: "invalid event_id"},
		{name: "invalid_checkpoint_id", payload: "5858;20260304;072448;1;abc;446365;0", want: "invalid checkpoint_id"},
		{name: "invalid_plate_id", payload: "5858;20260304;072448;1;1;abc;0", want: "invalid plate_id"},
		{name: "invalid_status", payload: "5858;20260304;072448;1;1;446365;abc", want: "invalid status"},
		{name: "invalid_date", payload: "5858;20261304;072448;1;1;446365;0", want: "invalid timestamp"},
		{name: "invalid_time", payload: "5858;20260304;256199;1;1;446365;0", want: "invalid timestamp"},
		{name: "wrong_delimiter", payload: "5858,20260304,072448,1,1,446365,0", want: "expected 7 fields"},
		{name: "extra_field", payload: "5858;20260304;072448;1;1;446365;0;extra", want: "expected 7 fields"},
		{name: "empty_line", payload: "", want: "expected 7 fields"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := adapter.Parse([]byte(tc.payload))
			if err == nil {
				t.Fatal("expected parse error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestMyRaceNanoAdapterParseDeterministicID(t *testing.T) {
	adapter := MyRaceNanoAdapter{
		Location: time.UTC,
	}

	first, err := adapter.Parse([]byte("5858;20260304;072448;1;1;446365;0"))
	if err != nil {
		t.Fatalf("first parse failed: %v", err)
	}
	second, err := adapter.Parse([]byte("5858;20260304;072448;1;1;446365;0"))
	if err != nil {
		t.Fatalf("second parse failed: %v", err)
	}
	third, err := adapter.Parse([]byte("5859;20260304;072448;1;1;446365;0"))
	if err != nil {
		t.Fatalf("third parse failed: %v", err)
	}

	if first.ID != second.ID {
		t.Fatalf("expected stable id, got %q and %q", first.ID, second.ID)
	}
	if first.ID == third.ID {
		t.Fatalf("expected different id when business fields change")
	}
}

func TestFeibotAdapterParseRFID(t *testing.T) {
	adapter := FeibotAdapter{}

	event, err := adapter.Parse([]byte(`{"DeviceCode":"U659","time":"2026-04-25T13:45:14.456+03:00","epc":"e2801191a5030060acb82cbd","bat":0,"rssi":28,"channelId":2,"activeCount":0}`))
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}

	if event.Board != "Feibot:U659" {
		t.Fatalf("unexpected board: %q", event.Board)
	}
	if event.EPC != "E2801191A5030060ACB82CBD" {
		t.Fatalf("unexpected epc: %q", event.EPC)
	}
	if event.Number != 0 {
		t.Fatalf("unexpected number: %d", event.Number)
	}
	if event.Time != 1777113914456 {
		t.Fatalf("unexpected time: %d", event.Time)
	}
	if event.RTC != "2026-04-25T13:45:14.456+03:00" {
		t.Fatalf("unexpected rtc: %q", event.RTC)
	}
	if event.Ant != 2 {
		t.Fatalf("unexpected ant: %d", event.Ant)
	}
	if event.RSSI != 28 {
		t.Fatalf("unexpected rssi: %d", event.RSSI)
	}
	if event.ID != "3fced29a342bdf6cf7050320c088f951" {
		t.Fatalf("unexpected id: %q (formula must be md5(board+epc+time_ms+channelId))", event.ID)
	}
}

func TestFeibotAdapterParseHeartbeatArray(t *testing.T) {
	adapter := FeibotAdapter{}

	messages, err := adapter.ParseMessages([]byte(`[{"DeviceCode":"U659","DeviceType":"feibot F2000","batteryPercent":79,"totalTagsRead":851,"differentTagsRead":341,"eventId":2865,"Timestamp":"2026-04-25T13:42:38.980+04:00","readerChannel":"1111111111111111","ReaderType":"Passive","Latitude":1.5,"Longitude":2.5,"Height":3.5,"reader1Working":"stopped","reader1Power":30,"reader2Working":"working","reader2Power":31,"reader3Working":"stopped","reader3Power":0,"reader4Working":"stopped","reader4Power":0,"cmdId":3076}]`))
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(messages))
	}
	message := messages[0]
	if message.Publish {
		t.Fatal("heartbeat must not be published")
	}
	if string(message.AckOverride) != "ok\n" {
		t.Fatalf("unexpected ack: %q", message.AckOverride)
	}
	if message.FeibotHeartbeat == nil {
		t.Fatal("expected heartbeat")
	}
	heartbeat := message.FeibotHeartbeat
	if heartbeat.DeviceCode != "U659" {
		t.Fatalf("unexpected device: %q", heartbeat.DeviceCode)
	}
	if heartbeat.BatteryPercent != 79 || heartbeat.TotalTagsRead != 851 || heartbeat.DifferentTagsRead != 341 {
		t.Fatalf("unexpected counters: %+v", heartbeat)
	}
	if heartbeat.EventID != 2865 || heartbeat.CmdID != 3076 {
		t.Fatalf("unexpected ids: %+v", heartbeat)
	}
	if heartbeat.ReaderPower[0] != 30 || heartbeat.ReaderPower[1] != 31 {
		t.Fatalf("unexpected reader power: %+v", heartbeat.ReaderPower)
	}
	if heartbeat.ReaderWorking[0] != 0 || heartbeat.ReaderWorking[1] != 1 {
		t.Fatalf("unexpected reader state: %+v", heartbeat.ReaderWorking)
	}
}
