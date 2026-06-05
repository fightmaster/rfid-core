package ingest

import (
	"context"
	"testing"
	"time"
)

func TestConcurrencyLimitedPublisherLimitsGlobalInFlight(t *testing.T) {
	blocking := &blockingPublisher{
		started: make(chan struct{}, 2),
		release: make(chan struct{}),
	}
	limited := NewConcurrencyLimitedPublisher(blocking, 1)

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- limited.Publish(context.Background(), Event{ID: "first"})
	}()

	select {
	case <-blocking.started:
	case <-time.After(time.Second):
		t.Fatal("first publish did not start")
	}
	if got := limited.InFlight(); got != 1 {
		t.Fatalf("expected 1 in-flight publish, got %d", got)
	}
	if got := limited.Capacity(); got != 1 {
		t.Fatalf("expected limiter capacity 1, got %d", got)
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- limited.Publish(context.Background(), Event{ID: "second"})
	}()

	select {
	case <-blocking.started:
		t.Fatal("second publish started before first was released")
	case <-time.After(100 * time.Millisecond):
	}

	close(blocking.release)

	if err := <-firstDone; err != nil {
		t.Fatalf("unexpected first publish error: %v", err)
	}
	select {
	case <-blocking.started:
	case <-time.After(time.Second):
		t.Fatal("second publish did not start after release")
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("unexpected second publish error: %v", err)
	}
	if got := limited.InFlight(); got != 0 {
		t.Fatalf("expected 0 in-flight publishes after completion, got %d", got)
	}
}
