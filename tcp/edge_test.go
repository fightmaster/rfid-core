package tcp

import (
	"bufio"
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"gitlab.com/fightmaster1/rfid-core/edge"
	"gitlab.com/fightmaster1/rfid-core/ingest"
)

type edgePublisher struct {
	entered chan ingest.Event
	result  chan error
}

func (p edgePublisher) Publish(ctx context.Context, event ingest.Event) error {
	p.entered <- event
	select {
	case err := <-p.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestEdgeACKFollowsDurablePublicationAndPreservesEnvelope(t *testing.T) {
	payload, err := os.ReadFile("../edge/testdata/observation-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	want, err := edge.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	for _, success := range []bool{false, true} {
		p := edgePublisher{entered: make(chan ingest.Event, 1), result: make(chan error, 1)}
		pipeline := ingest.NewPipeline(p, 1, 1, time.Second)
		server, client := net.Pipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			HandleConnWithContext(context.Background(), server, ListenerConfig{Adapter: EdgeAdapter{}, AckMode: AckModeNone}, pipeline)
		}()
		if _, err := client.Write(payload); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-p.entered:
			if got != want {
				t.Fatalf("metadata changed: %+v", got)
			}
		case <-time.After(time.Second):
			t.Fatal("not published")
		}
		_ = client.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
		if _, err := bufio.NewReader(client).ReadString('\n'); err == nil {
			t.Fatal("ACK before persistence")
		}
		if success {
			p.result <- nil
		} else {
			p.result <- errors.New("event/session not authorized")
		}
		_ = client.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		ack, err := bufio.NewReader(client).ReadString('\n')
		if success && (err != nil || ack != string(edge.ACK(want))) {
			t.Fatalf("ACK=%q err=%v", ack, err)
		}
		if !success && (err == nil || ack != "") {
			t.Fatalf("failed publisher acknowledged: %q", ack)
		}
		_ = client.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("listener did not stop")
		}
		pipeline.Close()
	}
}
