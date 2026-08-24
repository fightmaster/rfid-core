package tcp

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

type ChronoEventsBoardAdapter struct{}

type MyRaceNanoAdapter struct {
	Location *time.Location
}

type FeibotAdapter struct{}

func (a ChronoEventsBoardAdapter) Parse(line []byte) (ingest.Event, error) {
	if !json.Valid(line) {
		return ingest.Event{}, fmt.Errorf("invalid JSON payload")
	}

	var event ingest.Event
	if err := json.Unmarshal(line, &event); err != nil {
		return ingest.Event{}, fmt.Errorf("json decode failed: %w", err)
	}
	return event, nil
}

func (a FeibotAdapter) UseJSONStream() bool {
	return true
}

func (a FeibotAdapter) Parse(line []byte) (ingest.Event, error) {
	messages, err := a.ParseMessages(line)
	if err != nil {
		return ingest.Event{}, err
	}
	for _, message := range messages {
		if message.Publish {
			return message.Event, nil
		}
	}
	return ingest.Event{}, fmt.Errorf("feibot payload does not contain an RFID read")
}

func (a FeibotAdapter) ParseMessages(line []byte) ([]AdapterMessage, error) {
	var raw json.RawMessage
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil, fmt.Errorf("json decode failed: %w", err)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty feibot payload")
	}
	if raw[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, fmt.Errorf("feibot array decode failed: %w", err)
		}
		messages := make([]AdapterMessage, 0, len(items))
		for _, item := range items {
			message, err := a.parseObject(item)
			if err != nil {
				return nil, err
			}
			messages = append(messages, message)
		}
		return messages, nil
	}

	message, err := a.parseObject(raw)
	if err != nil {
		return nil, err
	}
	return []AdapterMessage{message}, nil
}

type feibotRFIDPayload struct {
	DeviceCode string `json:"DeviceCode"`
	Time       string `json:"time"`
	EPC        string `json:"epc"`
	Bat        int    `json:"bat"`
	RSSI       int    `json:"rssi"`
	ChannelID  int    `json:"channelId"`
}

type feibotHeartbeatPayload struct {
	DeviceCode        string   `json:"DeviceCode"`
	DeviceType        string   `json:"DeviceType"`
	BatteryPercent    *int64   `json:"batteryPercent"`
	TotalTagsRead     *int64   `json:"totalTagsRead"`
	DifferentTagsRead *int64   `json:"differentTagsRead"`
	EventID           *int64   `json:"eventId"`
	Timestamp         string   `json:"Timestamp"`
	Latitude          *float64 `json:"Latitude"`
	Longitude         *float64 `json:"Longitude"`
	Height            *float64 `json:"Height"`
	Reader1Working    string   `json:"reader1Working"`
	Reader1Power      *int64   `json:"reader1Power"`
	Reader2Working    string   `json:"reader2Working"`
	Reader2Power      *int64   `json:"reader2Power"`
	Reader3Working    string   `json:"reader3Working"`
	Reader3Power      *int64   `json:"reader3Power"`
	Reader4Working    string   `json:"reader4Working"`
	Reader4Power      *int64   `json:"reader4Power"`
	CmdID             *int64   `json:"cmdId"`
}

func (a FeibotAdapter) parseObject(raw json.RawMessage) (AdapterMessage, error) {
	var probe struct {
		EPC       string `json:"epc"`
		Time      string `json:"time"`
		Timestamp string `json:"Timestamp"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return AdapterMessage{}, fmt.Errorf("feibot object decode failed: %w", err)
	}
	if strings.TrimSpace(probe.EPC) != "" || strings.TrimSpace(probe.Time) != "" {
		return a.parseRFID(raw)
	}
	if strings.TrimSpace(probe.Timestamp) != "" {
		return a.parseHeartbeat(raw)
	}
	return AdapterMessage{}, fmt.Errorf("unknown feibot payload")
}

func (a FeibotAdapter) parseRFID(raw json.RawMessage) (AdapterMessage, error) {
	var payload feibotRFIDPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return AdapterMessage{}, fmt.Errorf("feibot RFID decode failed: %w", err)
	}
	payload.DeviceCode = strings.TrimSpace(payload.DeviceCode)
	payload.Time = strings.TrimSpace(payload.Time)
	epc := strings.ToUpper(strings.TrimSpace(payload.EPC))
	if payload.DeviceCode == "" {
		return AdapterMessage{}, fmt.Errorf("missing DeviceCode")
	}
	if payload.Time == "" {
		return AdapterMessage{}, fmt.Errorf("missing time")
	}
	if epc == "" {
		return AdapterMessage{}, fmt.Errorf("missing epc")
	}
	parsedTime, err := time.Parse(time.RFC3339Nano, payload.Time)
	if err != nil {
		return AdapterMessage{}, fmt.Errorf("invalid time: %w", err)
	}

	board := "Feibot:" + payload.DeviceCode
	timeMillis := parsedTime.UnixMilli()
	event := ingest.Event{
		ID:         md5Hash(board + epc + strconv.FormatInt(timeMillis, 10) + strconv.Itoa(payload.ChannelID)),
		Status:     0,
		Number:     0,
		Time:       timeMillis,
		RTC:        parsedTime.Format(time.RFC3339Nano),
		Cnt:        0,
		Ant:        payload.ChannelID,
		EPC:        epc,
		PC:         "",
		RSSI:       payload.RSSI,
		Board:      board,
		DeviceType: "Feibot",
	}
	return AdapterMessage{
		Event:       event,
		Publish:     true,
		AckOverride: []byte("ok\n"),
	}, nil
}

func (a FeibotAdapter) parseHeartbeat(raw json.RawMessage) (AdapterMessage, error) {
	var payload feibotHeartbeatPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return AdapterMessage{}, fmt.Errorf("feibot heartbeat decode failed: %w", err)
	}
	payload.DeviceCode = strings.TrimSpace(payload.DeviceCode)
	if payload.DeviceCode == "" {
		return AdapterMessage{}, fmt.Errorf("missing DeviceCode")
	}
	if strings.TrimSpace(payload.Timestamp) == "" {
		return AdapterMessage{}, fmt.Errorf("missing Timestamp")
	}
	parsedTime, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(payload.Timestamp))
	if err != nil {
		return AdapterMessage{}, fmt.Errorf("invalid Timestamp: %w", err)
	}

	heartbeat := telemetry.FeibotHeartbeat{
		DeviceCode: payload.DeviceCode,
		Timestamp:  parsedTime,
	}
	if payload.BatteryPercent != nil {
		heartbeat.BatteryPercent = *payload.BatteryPercent
	}
	if payload.TotalTagsRead != nil {
		heartbeat.TotalTagsRead = *payload.TotalTagsRead
	}
	if payload.DifferentTagsRead != nil {
		heartbeat.DifferentTagsRead = *payload.DifferentTagsRead
	}
	if payload.EventID != nil {
		heartbeat.EventID = *payload.EventID
	}
	if payload.CmdID != nil {
		heartbeat.CmdID = *payload.CmdID
	}
	if payload.Latitude != nil {
		heartbeat.Latitude = *payload.Latitude
	}
	if payload.Longitude != nil {
		heartbeat.Longitude = *payload.Longitude
	}
	if payload.Height != nil {
		heartbeat.Height = *payload.Height
	}
	setReaderHeartbeat(&heartbeat, 0, payload.Reader1Working, payload.Reader1Power)
	setReaderHeartbeat(&heartbeat, 1, payload.Reader2Working, payload.Reader2Power)
	setReaderHeartbeat(&heartbeat, 2, payload.Reader3Working, payload.Reader3Power)
	setReaderHeartbeat(&heartbeat, 3, payload.Reader4Working, payload.Reader4Power)

	return AdapterMessage{
		AckOverride:     []byte("ok\n"),
		FeibotHeartbeat: &heartbeat,
	}, nil
}

func (a MyRaceNanoAdapter) Parse(line []byte) (ingest.Event, error) {
	parts := strings.Split(strings.TrimSpace(string(line)), ";")
	if len(parts) != 7 {
		return ingest.Event{}, fmt.Errorf("expected 7 fields, got %d", len(parts))
	}
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}

	number, err := parseRequiredInt64(parts[0], "number")
	if err != nil {
		return ingest.Event{}, err
	}
	dateValue := parts[1]
	if dateValue == "" {
		return ingest.Event{}, fmt.Errorf("missing date")
	}
	timeValue := parts[2]
	if timeValue == "" {
		return ingest.Event{}, fmt.Errorf("missing time")
	}
	eventID, err := parseRequiredInt64(parts[3], "event_id")
	if err != nil {
		return ingest.Event{}, err
	}
	checkpointID, err := parseRequiredInt64(parts[4], "checkpoint_id")
	if err != nil {
		return ingest.Event{}, err
	}
	plateIDValue := parts[5]
	if plateIDValue == "" {
		return ingest.Event{}, fmt.Errorf("missing plate_id")
	}
	if _, err := strconv.ParseInt(plateIDValue, 10, 64); err != nil {
		return ingest.Event{}, fmt.Errorf("invalid plate_id: %w", err)
	}
	status, err := parseRequiredInt64(parts[6], "status")
	if err != nil {
		return ingest.Event{}, err
	}

	location := a.Location
	if location == nil {
		location = time.Local
	}
	parsedTime, err := time.ParseInLocation("20060102 150405", dateValue+" "+timeValue, location)
	if err != nil {
		return ingest.Event{}, fmt.Errorf("invalid timestamp: %w", err)
	}

	board := fmt.Sprintf("MyRaceNano:%s", plateIDValue)
	timeMillis := parsedTime.UnixMilli()

	return ingest.Event{
		ID:              md5Hash(board + strconv.FormatInt(number, 10) + strconv.FormatInt(timeMillis, 10)),
		Status:          int(status),
		Number:          number,
		Time:            timeMillis,
		RTC:             parsedTime.Format(time.RFC3339Nano),
		Cnt:             0,
		Ant:             0,
		EPC:             "",
		PC:              "",
		RSSI:            0,
		Board:           board,
		PlateID:         plateIDValue,
		CheckpointID:    checkpointID,
		ExternalEventID: eventID,
		DeviceType:      "MyRaceNano",
	}, nil
}

func parseRequiredInt64(value, field string) (int64, error) {
	if value == "" {
		return 0, fmt.Errorf("missing %s", field)
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", field, err)
	}
	return parsed, nil
}

func setReaderHeartbeat(heartbeat *telemetry.FeibotHeartbeat, index int, working string, power *int64) {
	if heartbeat == nil || index < 0 || index >= len(heartbeat.ReaderPower) {
		return
	}
	if power != nil {
		heartbeat.ReaderPower[index] = *power
		heartbeat.ReaderPowerValid[index] = true
	}
	working = strings.ToLower(strings.TrimSpace(working))
	switch working {
	case "working", "running", "started", "active", "on":
		heartbeat.ReaderWorking[index] = 1
		heartbeat.ReaderWorkingValid[index] = true
	case "stopped", "stop", "inactive", "off":
		heartbeat.ReaderWorking[index] = 0
		heartbeat.ReaderWorkingValid[index] = true
	}
}

func md5Hash(text string) string {
	hasher := md5.New()
	_, _ = hasher.Write([]byte(text))
	return hex.EncodeToString(hasher.Sum(nil))
}
