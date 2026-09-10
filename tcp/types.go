package tcp

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

const defaultMaxLineLenBytes = 10240
const defaultReadWriteTimeout = 2 * time.Second
const defaultMaxConnections = 1024

type AckMode string

const (
	AckModeID   AckMode = "id"
	AckModeNone AckMode = "none"
	AckModeOK   AckMode = "ok"
)

type Adapter interface {
	Parse(line []byte) (ingest.Event, error)
}

type AdapterMessage struct {
	Event           ingest.Event
	Publish         bool
	AckOverride     []byte
	FeibotHeartbeat *telemetry.FeibotHeartbeat
}

type MessageAdapter interface {
	ParseMessages(line []byte) ([]AdapterMessage, error)
}

type JSONStreamAdapter interface {
	UseJSONStream() bool
}

type ListenerConfig struct {
	Name            string
	Host            string
	Port            string
	Adapter         Adapter
	AckMode         AckMode
	MaxLineLenBytes int64
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	MaxInFlight     int
	MaxConnections  int
	Metrics         *telemetry.Registry
	// FrameHandler is an alternative to Adapter/pipeline for raw captures whose
	// absolute time is not yet known. It must persist before returning, honor
	// cancellation, and copy frame bytes if retaining them after the call.
	// An error closes the connection. Raw readers must use AckModeNone.
	FrameHandler    func(context.Context, []byte) error
	FrameJSONStream bool
	// FrameBatchHandler is the NDJSON-only alternative for atomic raw capture.
	// It receives up to 100 already-buffered complete lines, without waiting
	// for more input to fill a batch. It must persist before returning and honor
	// cancellation. An error closes the connection; raw input has no ACK.
	FrameBatchHandler func(context.Context, [][]byte) error
}

type AdapterRegistry map[string]Adapter

func DefaultAdapters() AdapterRegistry {
	return AdapterRegistry{
		"chrono_events_board": ChronoEventsBoardAdapter{},
		"myrace_nano":         MyRaceNanoAdapter{Location: time.Local},
		"feibot":              FeibotAdapter{},
		"edge_observation_v1": EdgeAdapter{},
	}
}

func decodeJSONStream(reader io.Reader, maxMessageLen int64, handle func([]byte) bool) error {
	r := bufio.NewReaderSize(reader, 65536)
	if maxMessageLen <= 0 {
		maxMessageLen = defaultMaxLineLenBytes
	}
	for {
		raw, err := readJSONValue(r, maxMessageLen)
		if err != nil {
			return err
		}
		if !json.Valid(raw) {
			// Drop one bounded malformed frame, without retaining prior errors
			// or nesting readers during recovery from device echoes/junk.
			continue
		}
		if !handle(raw) {
			return nil
		}
	}
}

// readJSONValue frames objects/arrays before JSON decoding, so malformed input
// cannot make json.Decoder allocate an unbounded value or recovery-reader chain.
func readJSONValue(r *bufio.Reader, limit int64) ([]byte, error) {
	var b byte
	var err error
	for {
		b, err = r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b == '{' || b == '[' {
			break
		}
	}
	buf := make([]byte, 0, 256)
	buf = append(buf, b)
	depth := 1
	inString := false
	escaped := false
	for {
		b, err = r.ReadByte()
		if err != nil {
			return nil, err
		}
		buf = append(buf, b)
		if int64(len(buf)) > limit {
			return nil, io.ErrShortBuffer
		}
		if inString {
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				return buf, nil
			}
		}
	}
}

func withListenerDefaults(cfg ListenerConfig) ListenerConfig {
	if cfg.MaxLineLenBytes <= 0 {
		cfg.MaxLineLenBytes = defaultMaxLineLenBytes
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultReadWriteTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultReadWriteTimeout
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 1
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = defaultMaxConnections
	}
	return cfg
}
