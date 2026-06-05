package ingest

import (
	"context"
	"sync/atomic"
)

type ConcurrencyLimitedPublisher struct {
	next     Publisher
	permits  chan struct{}
	inFlight atomic.Int64
}

func NewConcurrencyLimitedPublisher(next Publisher, limit int) *ConcurrencyLimitedPublisher {
	if limit < 1 {
		limit = 1
	}
	return &ConcurrencyLimitedPublisher{
		next:    next,
		permits: make(chan struct{}, limit),
	}
}

func (p *ConcurrencyLimitedPublisher) Publish(ctx context.Context, event Event) error {
	if p == nil || p.next == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.permits <- struct{}{}:
	}
	p.inFlight.Add(1)
	defer func() {
		p.inFlight.Add(-1)
		<-p.permits
	}()

	return p.next.Publish(ctx, event)
}

func (p *ConcurrencyLimitedPublisher) Capacity() int64 {
	if p == nil {
		return 0
	}
	return int64(cap(p.permits))
}

func (p *ConcurrencyLimitedPublisher) InFlight() int64 {
	if p == nil {
		return 0
	}
	return p.inFlight.Load()
}
