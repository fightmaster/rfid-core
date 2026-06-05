package tcp

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

type noopPublisherForTelemetry struct{}

func (p *noopPublisherForTelemetry) Publish(_ context.Context, _ ingest.Event) error {
	return nil
}

type capturePublisherForTelemetry struct {
	events chan ingest.Event
}

func (p *capturePublisherForTelemetry) Publish(_ context.Context, event ingest.Event) error {
	p.events <- event
	return nil
}

func TestHandleConnWithConfigUpdatesTelemetry(t *testing.T) {
	metrics := telemetry.NewRegistry()
	pipeline := ingest.NewPipeline(&noopPublisherForTelemetry{}, 1, 4, time.Second)
	defer pipeline.Close()

	serverConn, clientConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		HandleConnWithConfig(serverConn, ListenerConfig{
			Name:            "chrono-events-board",
			Adapter:         ChronoEventsBoardAdapter{},
			AckMode:         AckModeID,
			MaxLineLenBytes: defaultMaxLineLenBytes,
			ReadTimeout:     defaultReadWriteTimeout,
			WriteTimeout:    defaultReadWriteTimeout,
			Metrics:         metrics,
		}, pipeline)
		close(done)
	}()

	if _, err := clientConn.Write([]byte("not json\n")); err != nil {
		t.Fatalf("write invalid payload failed: %v", err)
	}

	reader := bufio.NewReader(clientConn)
	payload := `{"id":"id-1","status":0,"number":788,"time":1769455948685,"rtc":"2026-01-26T23:32:28.685+04:00","cnt":0,"ant":1,"epc":"3034F822402CF5C4E2000314","pc":"","rssi":-85,"board":"aladdin"}`
	if _, err := clientConn.Write([]byte(payload + "\n")); err != nil {
		t.Fatalf("write valid payload failed: %v", err)
	}

	ack, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read ack failed: %v", err)
	}
	if strings.TrimSpace(ack) != "id-1" {
		t.Fatalf("unexpected ack: %q", ack)
	}

	_ = clientConn.Close()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleConnWithConfig did not exit")
	}

	snapshots := metrics.Snapshot()
	if len(snapshots) != 1 {
		t.Fatalf("expected 1 listener snapshot, got %d", len(snapshots))
	}
	snapshot := snapshots[0]
	if snapshot.Name != "chrono-events-board" {
		t.Fatalf("unexpected listener name: %q", snapshot.Name)
	}
	if snapshot.ActiveConnections != 0 {
		t.Fatalf("expected zero active connections, got %d", snapshot.ActiveConnections)
	}
	if snapshot.ReceivedTotal != 2 {
		t.Fatalf("expected 2 received payloads, got %d", snapshot.ReceivedTotal)
	}
	if snapshot.ParseFailuresTotal != 1 {
		t.Fatalf("expected 1 parse failure, got %d", snapshot.ParseFailuresTotal)
	}
	if snapshot.PublishSuccessTotal != 1 {
		t.Fatalf("expected 1 publish success, got %d", snapshot.PublishSuccessTotal)
	}
	if snapshot.PublishFailuresTotal != 0 {
		t.Fatalf("expected 0 publish failures, got %d", snapshot.PublishFailuresTotal)
	}
	if snapshot.QueueFullTotal != 0 {
		t.Fatalf("expected 0 queue full count, got %d", snapshot.QueueFullTotal)
	}
	if snapshot.AckSuccessTotal != 1 {
		t.Fatalf("expected 1 ack success, got %d", snapshot.AckSuccessTotal)
	}
	if snapshot.AckFailuresTotal != 0 {
		t.Fatalf("expected 0 ack failures, got %d", snapshot.AckFailuresTotal)
	}
}

type blockingPublisherForTCP struct {
	started chan struct{}
	release chan struct{}
}

func (p *blockingPublisherForTCP) Publish(_ context.Context, _ ingest.Event) error {
	if p.started != nil {
		select {
		case p.started <- struct{}{}:
		default:
		}
	}
	if p.release != nil {
		<-p.release
	}
	return nil
}

func TestHandleConnWithConfigAllowsMultipleInFlightPublishes(t *testing.T) {
	publisher := &blockingPublisherForTCP{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	pipeline := ingest.NewPipeline(publisher, 1, 2, time.Second)
	defer pipeline.Close()

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	done := make(chan struct{})
	go func() {
		HandleConnWithConfig(serverConn, ListenerConfig{
			Name:            "chrono-events-board",
			Adapter:         ChronoEventsBoardAdapter{},
			AckMode:         AckModeNone,
			MaxLineLenBytes: defaultMaxLineLenBytes,
			ReadTimeout:     defaultReadWriteTimeout,
			WriteTimeout:    defaultReadWriteTimeout,
			MaxInFlight:     2,
		}, pipeline)
		close(done)
	}()

	firstPayload := `{"id":"id-1","status":0,"number":788,"time":1769455948685,"rtc":"2026-01-26T23:32:28.685+04:00","cnt":0,"ant":1,"epc":"3034F822402CF5C4E2000314","pc":"","rssi":-85,"board":"aladdin"}`
	secondPayload := `{"id":"id-2","status":0,"number":789,"time":1769455948686,"rtc":"2026-01-26T23:32:28.686+04:00","cnt":0,"ant":1,"epc":"3034F822402CF5C4E2000315","pc":"","rssi":-85,"board":"aladdin"}`

	if _, err := clientConn.Write([]byte(firstPayload + "\n")); err != nil {
		t.Fatalf("write first payload failed: %v", err)
	}
	select {
	case <-publisher.started:
	case <-time.After(time.Second):
		t.Fatal("first publish did not start")
	}

	secondDone := make(chan error, 1)
	go func() {
		_, err := clientConn.Write([]byte(secondPayload + "\n"))
		secondDone <- err
	}()

	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("write second payload failed: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("second payload write blocked while first publish was in flight")
	}

	close(publisher.release)
	_ = clientConn.Close()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleConnWithConfig did not exit")
	}
}

func TestHandleConnWithConfigExitsWhenPublishResultIsStillBlocked(t *testing.T) {
	publisher := &blockingPublisherForTCP{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	pipeline := ingest.NewPipeline(publisher, 1, 1, time.Hour)
	defer pipeline.Close()
	defer close(publisher.release)

	serverConn, clientConn := net.Pipe()

	done := make(chan struct{})
	go func() {
		HandleConnWithConfig(serverConn, ListenerConfig{
			Name:            "chrono-events-board",
			Adapter:         ChronoEventsBoardAdapter{},
			AckMode:         AckModeID,
			MaxLineLenBytes: defaultMaxLineLenBytes,
			ReadTimeout:     100 * time.Millisecond,
			WriteTimeout:    100 * time.Millisecond,
			MaxInFlight:     1,
		}, pipeline)
		close(done)
	}()

	payload := `{"id":"id-1","status":0,"number":788,"time":1769455948685,"rtc":"2026-01-26T23:32:28.685+04:00","cnt":0,"ant":1,"epc":"3034F822402CF5C4E2000314","pc":"","rssi":-85,"board":"aladdin"}`
	if _, err := clientConn.Write([]byte(payload + "\n")); err != nil {
		t.Fatalf("write payload failed: %v", err)
	}
	select {
	case <-publisher.started:
	case <-time.After(time.Second):
		t.Fatal("publish did not start")
	}

	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handler waited for a blocked publish result after connection close")
	}
}

func TestHandleConnWithConfigFeibotStreamPublishesAndRecordsHeartbeat(t *testing.T) {
	metrics := telemetry.NewRegistry()
	publisher := &capturePublisherForTelemetry{events: make(chan ingest.Event, 1)}
	pipeline := ingest.NewPipeline(publisher, 1, 4, time.Second)
	defer pipeline.Close()

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	done := make(chan struct{})
	go func() {
		HandleConnWithConfig(serverConn, ListenerConfig{
			Name:            "feibot",
			Adapter:         FeibotAdapter{},
			AckMode:         AckModeOK,
			MaxLineLenBytes: defaultMaxLineLenBytes,
			ReadTimeout:     500 * time.Millisecond,
			WriteTimeout:    defaultReadWriteTimeout,
			MaxInFlight:     2,
			Metrics:         metrics,
		}, pipeline)
		close(done)
	}()

	reader := bufio.NewReader(clientConn)
	heartbeat := `[{"DeviceCode":"U659","DeviceType":"feibot F2000","batteryPercent":79,"totalTagsRead":851,"differentTagsRead":341,"eventId":2865,"Timestamp":"2026-04-25T13:42:38.980+04:00","Latitude":0,"Longitude":0,"Height":0,"reader1Working":"stopped","reader1Power":30,"cmdId":3076}]`
	rfid := `{"DeviceCode":"U659","time":"2026-04-25T13:45:14.456+03:00","epc":"e2801191a5030060acb82cbd","bat":0,"rssi":28,"channelId":2,"activeCount":0}`
	writeDone := make(chan error, 1)
	go func() {
		_, err := clientConn.Write([]byte(heartbeat + rfid))
		writeDone <- err
	}()

	firstAck, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read heartbeat ack failed: %v", err)
	}
	if firstAck != "ok\n" {
		t.Fatalf("unexpected heartbeat ack: %q", firstAck)
	}
	secondAck, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read rfid ack failed: %v", err)
	}
	if secondAck != "ok\n" {
		t.Fatalf("unexpected rfid ack: %q", secondAck)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("write feibot stream failed: %v", err)
	}

	select {
	case event := <-publisher.events:
		if event.EPC != "E2801191A5030060ACB82CBD" {
			t.Fatalf("unexpected event epc: %q", event.EPC)
		}
	case <-time.After(time.Second):
		t.Fatal("rfid event was not published")
	}

	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleConnWithConfig did not exit")
	}

	heartbeats := metrics.FeibotSnapshots()
	if len(heartbeats) != 1 {
		t.Fatalf("expected 1 heartbeat snapshot, got %d", len(heartbeats))
	}
	if heartbeats[0].DeviceCode != "U659" || heartbeats[0].BatteryPercent != 79 {
		t.Fatalf("unexpected heartbeat snapshot: %+v", heartbeats[0])
	}

	snapshots := metrics.Snapshot()
	if len(snapshots) != 1 {
		t.Fatalf("expected 1 listener snapshot, got %d", len(snapshots))
	}
	if snapshots[0].ReceivedTotal != 2 {
		t.Fatalf("expected 2 received JSON values, got %d", snapshots[0].ReceivedTotal)
	}
	if snapshots[0].PublishSuccessTotal != 1 {
		t.Fatalf("expected 1 publish success, got %d", snapshots[0].PublishSuccessTotal)
	}
	if snapshots[0].AckSuccessTotal != 2 {
		t.Fatalf("expected 2 ack successes, got %d", snapshots[0].AckSuccessTotal)
	}
}
