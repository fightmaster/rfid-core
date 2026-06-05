package ingest

type Event struct {
	ID              string `json:"id"`
	Status          int    `json:"status"`
	Number          int64  `json:"number"`
	Time            int64  `json:"time"`
	RTC             string `json:"rtc"`
	Cnt             int    `json:"cnt"`
	Ant             int    `json:"ant"`
	EPC             string `json:"epc"`
	PC              string `json:"pc"`
	RSSI            int    `json:"rssi"`
	Board           string `json:"board"`
	PlateID         string `json:"plate_id,omitempty"`
	CheckpointID    int64  `json:"checkpoint_id,omitempty"`
	ExternalEventID int64  `json:"external_event_id,omitempty"`
	DeviceType      string `json:"device_type,omitempty"`
}
