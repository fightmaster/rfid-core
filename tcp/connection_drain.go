package tcp

import (
	"context"
	"net"
	"time"
)

// One grace window covers the entire connection, not each queued publication.
const publishDrainGrace = 250 * time.Millisecond

// startConnectionDrain separates read cancellation from the admitted publish/ACK
// drain. The final Close also interrupts a peer which refuses to read its ACK;
// advancing only the read deadline would leave that writer stuck.
func startConnectionDrain(ctx context.Context, conn net.Conn) (context.Context, func()) {
	drainCtx, cancelDrain := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = conn.SetReadDeadline(time.Now())
		case <-done:
			return
		}
		timer := time.NewTimer(publishDrainGrace)
		defer timer.Stop()
		select {
		case <-timer.C:
			cancelDrain()
			_ = conn.Close()
		case <-done:
		}
	}()
	return drainCtx, func() {
		close(done)
		cancelDrain()
		_ = conn.Close()
		<-watcherDone
	}
}
