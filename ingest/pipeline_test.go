package ingest

import (
	"context"
	"errors"
	"testing"
	"time"
)

type blockingPublisher struct {
	started chan struct{}
	release chan struct{}
	err     error
}

func (p *blockingPublisher) Publish(_ context.Context, _ Event) error {
	if p.started != nil {
		select {
		case p.started <- struct{}{}:
		default:
		}
	}
	if p.release != nil {
		<-p.release
	}
	return p.err
}

func TestPipelineEnqueueQueueFull(t *testing.T) {
	publisher := &blockingPublisher{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	pipeline := NewPipeline(publisher, 1, 1, time.Second)
	defer pipeline.Close()

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- pipeline.Enqueue(context.Background(), Event{ID: "first"})
	}()

	<-publisher.started

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- pipeline.Enqueue(context.Background(), Event{ID: "second"})
	}()

	deadline := time.After(500 * time.Millisecond)
	for len(pipeline.jobs) != 1 {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for queued job")
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}

	if err := pipeline.Enqueue(context.Background(), Event{ID: "third"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected queue full error, got %v", err)
	}

	close(publisher.release)

	if err := <-firstDone; err != nil {
		t.Fatalf("unexpected first publish error: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("unexpected second publish error: %v", err)
	}
}

func TestPipelinePublishAndWaitHonorsCallerContext(t *testing.T) {
	publisher := &blockingPublisher{}
	pipeline := NewPipeline(publisher, 1, 1, 0)
	defer pipeline.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pipeline.PublishAndWait(ctx, Event{ID: "cancelled"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled error, got %v", err)
	}
}

func TestPipelineSubmitReturnsQueuedResultChannel(t *testing.T) {
	publisher := &blockingPublisher{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	pipeline := NewPipeline(publisher, 1, 1, time.Second)
	defer pipeline.Close()

	result, err := pipeline.Submit(context.Background(), Event{ID: "queued"})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	select {
	case <-publisher.started:
	case <-time.After(time.Second):
		t.Fatal("publish did not start")
	}

	close(publisher.release)
	if err := <-result; err != nil {
		t.Fatalf("unexpected publish result error: %v", err)
	}
}
