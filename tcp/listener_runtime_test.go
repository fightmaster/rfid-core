package tcp

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

func TestServeListenerRejectsNULAddressBeforeNetListen(t *testing.T) {
	pipeline := ingest.NewPipeline(&noopPublisherForTelemetry{}, 1, 4, time.Second)
	defer pipeline.Close()

	err := ServeListener(context.Background(), ListenerConfig{
		Name:    "invalid-address",
		Host:    "127.0.0.1\x00ignored",
		Port:    "3333",
		Adapter: ChronoEventsBoardAdapter{},
	}, pipeline)
	if err == nil || !strings.Contains(err.Error(), "must not contain NUL") {
		t.Fatalf("ServeListener() error = %v, want explicit NUL rejection", err)
	}
}

func TestServeListenerStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pipeline := ingest.NewPipeline(&noopPublisherForTelemetry{}, 1, 4, time.Second)
	defer pipeline.Close()
	metrics := telemetry.NewRegistry()

	done := make(chan error, 1)
	go func() {
		done <- ServeListener(ctx, ListenerConfig{
			Name:            "chrono-events-board",
			Host:            "127.0.0.1",
			Port:            "0",
			Adapter:         ChronoEventsBoardAdapter{},
			AckMode:         AckModeID,
			MaxLineLenBytes: defaultMaxLineLenBytes,
			ReadTimeout:     defaultReadWriteTimeout,
			WriteTimeout:    defaultReadWriteTimeout,
			Metrics:         metrics,
		}, pipeline)
	}()

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil error on shutdown, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("listener did not stop after context cancellation")
	}

	snapshots := metrics.Snapshot()
	if len(snapshots) != 1 {
		t.Fatalf("expected 1 snapshot, got %d", len(snapshots))
	}
	if snapshots[0].StateName != "stopped" {
		t.Fatalf("expected stopped listener state, got %+v", snapshots[0])
	}
}

func TestHandleConnWithContextStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pipeline := ingest.NewPipeline(&noopPublisherForTelemetry{}, 1, 4, time.Second)
	defer pipeline.Close()

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	done := make(chan struct{})
	go func() {
		HandleConnWithContext(ctx, serverConn, ListenerConfig{
			Name:            "chrono-events-board",
			Adapter:         ChronoEventsBoardAdapter{},
			AckMode:         AckModeID,
			MaxLineLenBytes: defaultMaxLineLenBytes,
			ReadTimeout:     defaultReadWriteTimeout,
			WriteTimeout:    defaultReadWriteTimeout,
		}, pipeline)
		close(done)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("connection handler did not stop after context cancellation")
	}
}
