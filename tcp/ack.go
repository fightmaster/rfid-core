package tcp

import "github.com/fightmaster/rfid-core/ingest"

func ackBytes(mode AckMode, event ingest.Event) []byte {
	switch mode {
	case "", AckModeID:
		return []byte(event.ID + "\n")
	case AckModeNone:
		return nil
	case AckModeOK:
		return []byte("ok\n")
	default:
		return []byte(event.ID + "\n")
	}
}
