package ingest

const ObservationVersion1 = 1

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

	// Origin metadata is additive and does not participate in ID generation.
	// Zero values are omitted so legacy producers and consumers keep their
	// current JSON shape during the versioned rollout.
	ObservationVersion int    `json:"observation_version,omitempty"`
	CaptureSourceID    string `json:"capture_source_id,omitempty"`
	OriginSystem       string `json:"origin_system,omitempty"`
	OriginInstanceID   string `json:"origin_instance_id,omitempty"`
	OriginSequence     uint64 `json:"origin_sequence,omitempty"`

	// Edge v1 is an opt-in owned transport, not a change to native readers.
	EdgeVersion     int    `json:"edge_version,omitempty"`
	SourceSessionID string `json:"source_session_id,omitempty"`
	IdentityProfile string `json:"identity_profile,omitempty"`
	ClockEvidenceID string `json:"clock_evidence_id,omitempty"`
	ClockQuality    string `json:"clock_quality,omitempty"`
}
