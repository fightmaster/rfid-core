package tcp

import (
	"gitlab.com/fightmaster1/rfid-core/edge"
	"gitlab.com/fightmaster1/rfid-core/ingest"
)

// EdgeAdapter is opt-in; it must not be substituted for a native reader port.
// The Publisher owns provisioned event/session checks and durable acceptance.
type EdgeAdapter struct{}

func (EdgeAdapter) Parse(line []byte) (ingest.Event, error) { return edge.Decode(line) }

func (a EdgeAdapter) ParseMessages(line []byte) ([]AdapterMessage, error) {
	event, err := a.Parse(line)
	if err != nil {
		return nil, err
	}
	return []AdapterMessage{{Event: event, Publish: true, AckOverride: edge.ACK(event)}}, nil
}
