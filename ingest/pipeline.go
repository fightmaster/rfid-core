package ingest

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrQueueFull = errors.New("publish queue is full")
var ErrPipelineClosed = errors.New("publish pipeline is closed")

type Publisher interface {
	Publish(ctx context.Context, event Event) error
}

type Pipeline struct {
	sink    Publisher
	timeout time.Duration
	jobs    chan publishJob
	closed  chan struct{}
	once    sync.Once
	wg      sync.WaitGroup
}

type publishJob struct {
	ctx    context.Context
	event  Event
	result chan error
}

func NewPipeline(sink Publisher, workers, queueSize int, timeout time.Duration) *Pipeline {
	if workers < 1 {
		workers = 1
	}
	if queueSize < 1 {
		queueSize = 1
	}

	p := &Pipeline{
		sink:    sink,
		timeout: timeout,
		jobs:    make(chan publishJob, queueSize),
		closed:  make(chan struct{}),
	}

	p.start(workers)
	return p
}

func (p *Pipeline) start(workers int) {
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for job := range p.jobs {
				job.result <- p.publish(job.ctx, job.event)
			}
		}()
	}
}

func (p *Pipeline) publish(ctx context.Context, event Event) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.timeout <= 0 {
		return p.sink.Publish(ctx, event)
	}

	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	return p.sink.Publish(ctx, event)
}

func (p *Pipeline) Enqueue(ctx context.Context, event Event) error {
	return p.PublishAndWait(ctx, event)
}

func (p *Pipeline) PublishAndWait(ctx context.Context, event Event) error {
	result, err := p.Submit(ctx, event)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-result:
		return err
	}
}

func (p *Pipeline) Submit(ctx context.Context, event Event) (<-chan error, error) {
	select {
	case <-p.closed:
		return nil, ErrPipelineClosed
	default:
	}
	if ctx == nil {
		ctx = context.Background()
	}
	publishCtx := context.WithoutCancel(ctx)

	result := make(chan error, 1)
	job := publishJob{
		ctx:    publishCtx,
		event:  event,
		result: result,
	}

	select {
	case <-p.closed:
		return nil, ErrPipelineClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.jobs <- job:
	default:
		return nil, ErrQueueFull
	}
	return result, nil
}

func (p *Pipeline) Close() {
	p.once.Do(func() {
		close(p.closed)
		close(p.jobs)
		p.wg.Wait()
	})
}

func (p *Pipeline) QueueDepth() int {
	if p == nil {
		return 0
	}
	return len(p.jobs)
}

func (p *Pipeline) QueueCapacity() int {
	if p == nil {
		return 0
	}
	return cap(p.jobs)
}
