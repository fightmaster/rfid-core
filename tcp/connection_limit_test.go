package tcp

import (
	"context"
	"net"
	"testing"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

func TestListenerDefaultsKeepHubConnectionLimit(t *testing.T) {
	for _, limit := range []int{0, -1, 7} {
		cfg := withListenerDefaults(ListenerConfig{MaxConnections: limit})
		want := limit
		if want <= 0 {
			want = 1024
		}
		if cfg.MaxConnections != want || cfg.MaxInFlight != 1 || cfg.MaxLineLenBytes != 10240 {
			t.Fatalf("defaults=%+v", cfg)
		}
	}
}

func TestListenerRejectsExcessConnectionsAndReusesSlots(t *testing.T) {
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reserved.Addr().String()
	host, port, _ := net.SplitHostPort(addr)
	_ = reserved.Close()
	pipeline := ingest.NewPipeline(&noopPublisher{}, 1, 2, time.Second)
	metrics := telemetry.NewRegistry()
	counter := metrics.Listener("limited")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ServeListener(ctx, ListenerConfig{
			Name: "limited", Host: host, Port: port, Adapter: ChronoEventsBoardAdapter{},
			MaxConnections: 1, ReadTimeout: time.Minute, Metrics: metrics,
		}, pipeline)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("listener failed to stop")
		}
		pipeline.Close()
	})
	waitCounter(t, func() bool { return counter.State.Load() == int64(telemetry.ListenerStateRunning) })
	first, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	waitCounter(t, func() bool { return counter.ActiveConnections.Load() == 1 })
	second, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	var data [1]byte
	if n, err := second.Read(data[:]); n != 0 || err == nil {
		t.Fatalf("excess connection was not closed: n=%d err=%v", n, err)
	}
	waitCounter(t, func() bool { return counter.ConnRejectedTotal.Load() == 1 })
	if snapshots := metrics.Snapshot(); len(snapshots) != 1 || snapshots[0].ConnRejectedTotal != 1 {
		t.Fatalf("rejection missing from telemetry snapshot: %+v", snapshots)
	}
	_ = first.Close()
	waitCounter(t, func() bool { return counter.ActiveConnections.Load() == 0 })
	third, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer third.Close()
	waitCounter(t, func() bool { return counter.ActiveConnections.Load() == 1 })
	if counter.ConnRejectedTotal.Load() != 1 {
		t.Fatal("freed connection slot was not reused")
	}
}

func waitCounter(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("listener state did not converge")
		}
		time.Sleep(time.Millisecond)
	}
}
