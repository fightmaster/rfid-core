package tcp

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

const defaultMaxLineLenBytes = 10240
const defaultReadWriteTimeout = 2 * time.Second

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
	Metrics         *telemetry.Registry
}

type AdapterRegistry map[string]Adapter

func DefaultAdapters() AdapterRegistry {
	return AdapterRegistry{
		"chrono_events_board": ChronoEventsBoardAdapter{},
		"myrace_nano":         MyRaceNanoAdapter{Location: time.Local},
		"feibot":              FeibotAdapter{},
	}
}

func decodeJSONStream(reader io.Reader, maxMessageLen int64, handle func([]byte) bool) error {
	r := bufio.NewReaderSize(reader, 65536)
	dec := json.NewDecoder(r)
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			var synErr *json.SyntaxError
			if !errors.As(err, &synErr) {
				return err
			}
			// Recover bytes the decoder pre-fetched but didn't consume, then
			// skip past the non-JSON content (e.g. a device echoing "ok\n").
			leftover, _ := io.ReadAll(dec.Buffered())
			r = bufio.NewReaderSize(io.MultiReader(bytes.NewReader(leftover), r), 65536)
			if skipErr := skipToJSONStart(r); skipErr != nil {
				return skipErr
			}
			dec = json.NewDecoder(r)
			continue
		}
		if maxMessageLen > 0 && int64(len(raw)) > maxMessageLen {
			return io.ErrShortBuffer
		}
		if !handle(raw) {
			return nil
		}
	}
}

// skipToJSONStart discards bytes until '{' or '[' is found (left unread).
func skipToJSONStart(r *bufio.Reader) error {
	for {
		b, err := r.ReadByte()
		if err != nil {
			return err
		}
		if b == '{' || b == '[' {
			return r.UnreadByte()
		}
	}
}
