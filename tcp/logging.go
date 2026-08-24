package tcp

import (
	"errors"
	"log"
	"net"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

func resetReadDeadline(conn net.Conn, timeout time.Duration) {
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
}

func listenerCounters(cfg ListenerConfig) *telemetry.ListenerCounters {
	if cfg.Metrics == nil {
		return nil
	}
	return cfg.Metrics.Listener(cfg.Name)
}

func enqueueStage(err error) string {
	if errors.Is(err, ingest.ErrQueueFull) {
		return "enqueue"
	}
	return "publish"
}

func logListenerError(listener, remoteAddr, stage string, err error) {
	if err == nil {
		return
	}
	log.Printf("level=error listener=%s remote_addr=%q stage=%s err=%v", listener, remoteAddr, stage, err)
}
