package tcp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"gitlab.com/fightmaster1/rfid-core/ingest"
	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

const acceptRetryBackoff = 100 * time.Millisecond

type pendingPublish struct {
	event       ingest.Event
	publish     bool
	startedAt   time.Time
	result      <-chan error
	ackOverride []byte
}

func ListenAndServe(host, port string) error {
	return ListenAndServeWithSink(context.Background(), host, port, &noopPublisher{})
}

func ListenAndServeWithSink(ctx context.Context, host, port string, publisher ingest.Publisher) error {
	if publisher == nil {
		publisher = &noopPublisher{}
	}
	pipeline := ingest.NewPipeline(publisher, 1, 1, defaultReadWriteTimeout)
	defer pipeline.Close()

	return ServeListener(ctx, ListenerConfig{
		Name:            "chrono-events-board",
		Host:            host,
		Port:            port,
		Adapter:         ChronoEventsBoardAdapter{},
		AckMode:         AckModeID,
		MaxLineLenBytes: defaultMaxLineLenBytes,
		ReadTimeout:     defaultReadWriteTimeout,
		WriteTimeout:    defaultReadWriteTimeout,
	}, pipeline)
}

func ListenAndServeListener(cfg ListenerConfig, pipeline *ingest.Pipeline) error {
	return ServeListener(context.Background(), cfg, pipeline)
}

func ServeListener(ctx context.Context, cfg ListenerConfig, pipeline *ingest.Pipeline) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if pipeline == nil {
		return errors.New("publish pipeline is required")
	}
	if cfg.Adapter == nil {
		return errors.New("adapter is required")
	}
	if strings.ContainsRune(cfg.Host, '\x00') || strings.ContainsRune(cfg.Port, '\x00') {
		return errors.New("listener host and port must not contain NUL")
	}
	if cfg.MaxLineLenBytes <= 0 {
		cfg.MaxLineLenBytes = defaultMaxLineLenBytes
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultReadWriteTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultReadWriteTimeout
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 1
	}
	counters := listenerCounters(cfg)
	if counters != nil {
		counters.SetState(telemetry.ListenerStateStarting)
	}

	addr := net.JoinHostPort(cfg.Host, cfg.Port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		if counters != nil {
			counters.SetState(telemetry.ListenerStateError)
		}
		return fmt.Errorf("failed to start listener: %w", err)
	}
	log.Printf("tcp listener %s started on %s with adapter %T", cfg.Name, addr, cfg.Adapter)
	defer func() {
		_ = lis.Close()
	}()
	if counters != nil {
		counters.SetState(telemetry.ListenerStateRunning)
	}
	defer func() {
		if counters != nil {
			counters.SetState(telemetry.ListenerStateStopped)
		}
	}()

	var wg sync.WaitGroup
	go func() {
		<-ctx.Done()
		if counters != nil {
			counters.SetState(telemetry.ListenerStateStopping)
		}
		_ = lis.Close()
	}()

	for {
		conn, err := lis.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				wg.Wait()
				return nil
			}
			if counters != nil {
				counters.AcceptFailuresTotal.Add(1)
				counters.SetState(telemetry.ListenerStateError)
			}
			logListenerError(cfg.Name, "", "accept", err)
			select {
			case <-ctx.Done():
				wg.Wait()
				return nil
			case <-time.After(acceptRetryBackoff):
			}
			if counters != nil {
				counters.SetState(telemetry.ListenerStateRunning)
			}
			continue
		}

		wg.Add(1)
		go func(conn net.Conn) {
			defer wg.Done()
			HandleConnWithContext(ctx, conn, cfg, pipeline)
		}(conn)
	}
}

func HandleConn(conn net.Conn, publisher ingest.Publisher) {
	if publisher == nil {
		publisher = &noopPublisher{}
	}
	pipeline := ingest.NewPipeline(publisher, 1, 1, defaultReadWriteTimeout)
	defer pipeline.Close()

	HandleConnWithContext(context.Background(), conn, ListenerConfig{
		Name:            "chrono-events-board",
		Adapter:         ChronoEventsBoardAdapter{},
		AckMode:         AckModeID,
		MaxLineLenBytes: defaultMaxLineLenBytes,
		ReadTimeout:     defaultReadWriteTimeout,
		WriteTimeout:    defaultReadWriteTimeout,
	}, pipeline)
}

func HandleConnWithConfig(conn net.Conn, cfg ListenerConfig, pipeline *ingest.Pipeline) {
	HandleConnWithContext(context.Background(), conn, cfg, pipeline)
}

func HandleConnWithContext(ctx context.Context, conn net.Conn, cfg ListenerConfig, pipeline *ingest.Pipeline) {
	if ctx == nil {
		ctx = context.Background()
	}
	connCtx, cancelConn := context.WithCancel(ctx)
	remoteAddr := conn.RemoteAddr().String()
	counters := listenerCounters(cfg)
	if counters != nil {
		counters.ActiveConnections.Add(1)
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-connCtx.Done():
			// Cancellation ends the connection lifecycle. Closing is stronger
			// than advancing only the read deadline: it also unblocks a pending
			// write and behaves deterministically under race instrumentation.
			_ = conn.Close()
		case <-done:
		}
	}()
	pendingResults := make(chan pendingPublish, cfg.MaxInFlight)
	var pendingWG sync.WaitGroup
	pendingWG.Add(1)
	go func() {
		defer pendingWG.Done()
		drainPublishResults(connCtx, conn, cfg, counters, remoteAddr, pendingResults)
	}()
	defer func() {
		close(done)
		cancelConn()
		_ = conn.Close()
		close(pendingResults)
		pendingWG.Wait()
		if counters != nil {
			counters.ActiveConnections.Add(-1)
		}
	}()

	_ = conn.SetReadDeadline(time.Now().Add(cfg.ReadTimeout))
	_ = conn.SetWriteDeadline(time.Now().Add(cfg.WriteTimeout))
	if streamAdapter, ok := cfg.Adapter.(JSONStreamAdapter); ok && streamAdapter.UseJSONStream() {
		handleJSONStream(connCtx, conn, cfg, pipeline, counters, remoteAddr, pendingResults)
		return
	}

	lim := &io.LimitedReader{
		R: conn,
		N: cfg.MaxLineLenBytes,
	}
	scan := bufio.NewScanner(lim)
	scan.Buffer(make([]byte, 0, 4096), int(cfg.MaxLineLenBytes))
	for scan.Scan() {
		if connCtx.Err() != nil {
			break
		}
		input := strings.TrimSpace(scan.Text())
		if input == "" {
			resetReadDeadline(conn, cfg.ReadTimeout)
			lim.N = cfg.MaxLineLenBytes
			continue
		}
		if counters != nil {
			counters.ReceivedTotal.Add(1)
		}

		if !processInput(connCtx, conn, cfg, pipeline, counters, remoteAddr, pendingResults, []byte(input)) {
			return
		}

		resetReadDeadline(conn, cfg.ReadTimeout)
		lim.N = cfg.MaxLineLenBytes
	}

	if err := scan.Err(); err != nil {
		if connCtx.Err() != nil {
			return
		}
		logListenerError(cfg.Name, remoteAddr, "scan", err)
	}
}

func handleJSONStream(ctx context.Context, conn net.Conn, cfg ListenerConfig, pipeline *ingest.Pipeline, counters *telemetry.ListenerCounters, remoteAddr string, pendingResults chan<- pendingPublish) {
	err := decodeJSONStream(conn, cfg.MaxLineLenBytes, func(raw []byte) bool {
		if ctx.Err() != nil {
			return false
		}
		if counters != nil {
			counters.ReceivedTotal.Add(1)
		}
		ok := processInput(ctx, conn, cfg, pipeline, counters, remoteAddr, pendingResults, raw)
		resetReadDeadline(conn, cfg.ReadTimeout)
		return ok
	})
	if err == nil || errors.Is(err, io.EOF) {
		return
	}
	if ctx.Err() != nil {
		return
	}
	stage := "scan"
	if errors.Is(err, io.ErrShortBuffer) {
		stage = "parse"
	}
	if counters != nil && stage == "parse" {
		counters.ParseFailuresTotal.Add(1)
	}
	logListenerError(cfg.Name, remoteAddr, stage, err)
}

func processInput(ctx context.Context, conn net.Conn, cfg ListenerConfig, pipeline *ingest.Pipeline, counters *telemetry.ListenerCounters, remoteAddr string, pendingResults chan<- pendingPublish, input []byte) bool {
	messages, err := parseAdapterMessages(cfg.Adapter, input)
	if err != nil {
		if counters != nil {
			counters.ParseFailuresTotal.Add(1)
		}
		logListenerError(cfg.Name, remoteAddr, "parse", err)
		return true
	}

	for _, message := range messages {
		if message.FeibotHeartbeat != nil {
			recordFeibotHeartbeat(cfg, *message.FeibotHeartbeat)
		}
		if message.Publish {
			publishStartedAt := time.Now()
			result, err := pipeline.Submit(ctx, message.Event)
			if err != nil {
				recordSubmitError(counters, publishStartedAt, err)
				logListenerError(cfg.Name, remoteAddr, enqueueStage(err), err)
				continue
			}

			select {
			case <-ctx.Done():
				return false
			case pendingResults <- pendingPublish{
				event:       message.Event,
				publish:     true,
				startedAt:   publishStartedAt,
				result:      result,
				ackOverride: message.AckOverride,
			}:
			}
			continue
		}
		if len(message.AckOverride) > 0 {
			select {
			case <-ctx.Done():
				return false
			case pendingResults <- pendingPublish{
				ackOverride: message.AckOverride,
			}:
			}
		}
	}
	return true
}

func parseAdapterMessages(adapter Adapter, input []byte) ([]AdapterMessage, error) {
	if messageAdapter, ok := adapter.(MessageAdapter); ok {
		return messageAdapter.ParseMessages(input)
	}
	event, err := adapter.Parse(input)
	if err != nil {
		return nil, err
	}
	return []AdapterMessage{{
		Event:   event,
		Publish: true,
	}}, nil
}

func recordFeibotHeartbeat(cfg ListenerConfig, heartbeat telemetry.FeibotHeartbeat) {
	if cfg.Metrics == nil {
		return
	}
	cfg.Metrics.ObserveFeibotHeartbeat(cfg.Name, heartbeat)
}

type noopPublisher struct{}

func (n *noopPublisher) Publish(_ context.Context, _ ingest.Event) error {
	return nil
}

func drainPublishResults(ctx context.Context, conn net.Conn, cfg ListenerConfig, counters *telemetry.ListenerCounters, remoteAddr string, pending <-chan pendingPublish) {
	for item := range pending {
		if item.publish {
			err := waitPublishResult(ctx, item.result)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				recordPublishError(counters, item.startedAt)
				logListenerError(cfg.Name, remoteAddr, enqueueStage(err), err)
				continue
			}
			recordPublishSuccess(counters, item.startedAt)
		}

		ack := item.ackOverride
		if len(ack) == 0 {
			ack = ackBytes(cfg.AckMode, item.event)
		}
		if len(ack) > 0 {
			if ctx.Err() != nil {
				return
			}
			writeAck(conn, cfg, counters, remoteAddr, ack)
		}
	}
}

func writeAck(conn net.Conn, cfg ListenerConfig, counters *telemetry.ListenerCounters, remoteAddr string, ack []byte) {
	_ = conn.SetWriteDeadline(time.Now().Add(cfg.WriteTimeout))
	if _, err := conn.Write(ack); err != nil {
		if counters != nil {
			counters.AckFailuresTotal.Add(1)
		}
		logListenerError(cfg.Name, remoteAddr, "ack_write", err)
		return
	}
	if counters != nil {
		counters.AckSuccessTotal.Add(1)
	}
}

func waitPublishResult(ctx context.Context, result <-chan error) error {
	if result == nil {
		return nil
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

func recordSubmitError(counters *telemetry.ListenerCounters, startedAt time.Time, err error) {
	if counters == nil {
		return
	}
	if errors.Is(err, ingest.ErrQueueFull) {
		counters.QueueFullTotal.Add(1)
		return
	}
	counters.ObservePublishDuration(time.Since(startedAt))
	counters.PublishFailuresTotal.Add(1)
}

func recordPublishError(counters *telemetry.ListenerCounters, startedAt time.Time) {
	if counters == nil {
		return
	}
	counters.ObservePublishDuration(time.Since(startedAt))
	counters.PublishFailuresTotal.Add(1)
}

func recordPublishSuccess(counters *telemetry.ListenerCounters, startedAt time.Time) {
	if counters == nil {
		return
	}
	counters.ObservePublishDuration(time.Since(startedAt))
	counters.PublishSuccessTotal.Add(1)
}
