package tcp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
)

type controlledDrainPublisher struct {
	started chan string
	result  chan error
}

func (p *controlledDrainPublisher) Publish(ctx context.Context, ev ingest.Event) error {
	p.started <- ev.ID
	select {
	case err := <-p.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type writeObservedConn struct {
	net.Conn
	started chan struct{}
	once    sync.Once
}

func (c *writeObservedConn) Write(data []byte) (int, error) {
	c.once.Do(func() { close(c.started) })
	return c.Conn.Write(data)
}

func startDrainTest(t *testing.T) (net.Conn, *controlledDrainPublisher, context.CancelFunc, <-chan struct{}, <-chan struct{}) {
	t.Helper()
	server, client := net.Pipe()
	observed := &writeObservedConn{Conn: server, started: make(chan struct{})}
	publisher := &controlledDrainPublisher{started: make(chan string, 8), result: make(chan error, 8)}
	pipeline := ingest.NewPipeline(publisher, 1, 8, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		HandleConnWithContext(ctx, observed, ListenerConfig{
			Adapter: ChronoEventsBoardAdapter{}, AckMode: AckModeID,
			ReadTimeout: time.Hour, WriteTimeout: time.Hour, MaxInFlight: 4,
		}, pipeline)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		_ = client.Close()
		_ = server.Close()
		close(publisher.result)
		awaitDrainDone(t, done)
		pipeline.Close()
	})
	return client, publisher, cancel, done, observed.started
}

func submitDrainFrame(t *testing.T, conn net.Conn, publisher *controlledDrainPublisher, id string) {
	t.Helper()
	_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := fmt.Fprintf(conn, "{\"id\":%q,\"board\":\"test\",\"time\":1}\n", id); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-publisher.started:
		if got != id {
			t.Fatalf("started %q, want %q", got, id)
		}
	case <-time.After(time.Second):
		t.Fatal("publication did not start")
	}
}

func awaitDrainDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TCP handler exceeded bounded shutdown")
	}
}

func TestShutdownAcknowledgesAnAdmittedSuccessfulPublish(t *testing.T) {
	conn, publisher, cancel, done, _ := startDrainTest(t)
	submitDrainFrame(t, conn, publisher, "shutdown-success")
	cancel()
	publisher.result <- nil
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	ack, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || ack != "shutdown-success\n" {
		t.Fatalf("shutdown ACK=%q err=%v", ack, err)
	}
	awaitDrainDone(t, done)
}

func TestShutdownDoesNotAcknowledgeFailedOrUnfinishedPublish(t *testing.T) {
	for _, finish := range []bool{true, false} {
		t.Run(fmt.Sprintf("publisher_finished_%t", finish), func(t *testing.T) {
			conn, publisher, cancel, done, _ := startDrainTest(t)
			submitDrainFrame(t, conn, publisher, "unconfirmed")
			cancel()
			if finish {
				publisher.result <- errors.New("persistence failed")
			}
			awaitDrainDone(t, done)
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			var data [32]byte
			if n, _ := conn.Read(data[:]); n != 0 {
				t.Fatalf("unconfirmed publication received ACK %q", data[:n])
			}
		})
	}
}

func TestShutdownInterruptsABlockedACKWrite(t *testing.T) {
	conn, publisher, cancel, done, writeStarted := startDrainTest(t)
	submitDrainFrame(t, conn, publisher, "blocked-write")
	publisher.result <- nil
	select {
	case <-writeStarted:
	case <-time.After(time.Second):
		t.Fatal("ACK write did not begin")
	}
	// The net.Pipe peer never reads. Its hour-long write timeout must not
	// outlive the single connection shutdown grace window.
	cancel()
	awaitDrainDone(t, done)
}

func TestDrainBudgetIsSharedByAllPendingItems(t *testing.T) {
	server, client := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	drainCtx, finish := startConnectionDrain(ctx, server)
	defer client.Close()
	defer finish()
	defer cancel()
	second := make(chan error, 1)
	cancel()
	<-drainCtx.Done()
	// An already expired connection does not get a fresh 250 ms allowance
	// for the next pending item, even if a previous one completed.
	started := time.Now()
	if err := waitPublishResult(drainCtx, second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired drain error=%v", err)
	}
	if time.Since(started) >= publishDrainGrace {
		t.Fatal("drain restarted the grace budget")
	}
}

func TestShutdownPreservesACKOrderForOutOfOrderCompletions(t *testing.T) {
	server, client := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	drainCtx, finish := startConnectionDrain(ctx, server)
	defer client.Close()
	defer finish()
	defer cancel()
	first := make(chan error, 1)
	second := make(chan error, 1)
	second <- nil
	pending := make(chan pendingPublish, 2)
	pending <- pendingPublish{publish: true, event: ingest.Event{ID: "first"}, result: first, startedAt: time.Now()}
	pending <- pendingPublish{publish: true, event: ingest.Event{ID: "second"}, result: second, startedAt: time.Now()}
	close(pending)
	done := make(chan struct{})
	go func() {
		drainPublishResults(drainCtx, server, ListenerConfig{AckMode: AckModeID, WriteTimeout: time.Second}, nil, "pipe", pending)
		close(done)
	}()
	cancel()
	first <- nil
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	reader := bufio.NewReader(client)
	for _, want := range []string{"first\n", "second\n"} {
		got, err := reader.ReadString('\n')
		if err != nil || got != want {
			t.Fatalf("ACK=%q err=%v, want %q", got, err, want)
		}
	}
	awaitDrainDone(t, done)
}
