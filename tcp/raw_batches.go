package tcp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"time"

	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

const maxRawBatchFrames = 100

// Only opt-in raw NDJSON uses this path. Native adapters and their ACK,
// pipeline, framing and per-listener limits are untouched.
func handleRawBatches(ctx context.Context, conn net.Conn, cfg ListenerConfig, counters *telemetry.ListenerCounters, remoteAddr string) {
	reader := bufio.NewReaderSize(conn, 65536)
	batch := make([][]byte, 0, maxRawBatchFrames)
	flush := func() bool {
		if len(batch) == 0 {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		started := time.Now()
		err := cfg.FrameBatchHandler(ctx, batch)
		if counters != nil {
			// Counts remain per frame; latency describes the atomic batch.
			counters.ObservePublishDuration(time.Since(started))
			if err != nil {
				counters.PublishFailuresTotal.Add(int64(len(batch)))
			} else {
				counters.PublishSuccessTotal.Add(int64(len(batch)))
			}
		}
		if err != nil {
			logListenerError(cfg.Name, remoteAddr, "capture", err)
			return false
		}
		clear(batch)
		batch = batch[:0]
		return true
	}
	for ctx.Err() == nil {
		// Flush before any potentially blocking read, including a partial
		// next line. Sparse input therefore has no batching timer/delay.
		buffered, _ := reader.Peek(reader.Buffered())
		if len(batch) == maxRawBatchFrames || !bytes.ContainsRune(buffered, '\n') {
			if !flush() {
				return
			}
		}
		line, err := readBoundedRawLine(reader, cfg.MaxLineLenBytes)
		if ctx.Err() != nil {
			return
		}
		if len(line) > 0 && len(bytes.TrimSpace(line)) > 0 {
			batch = append(batch, line)
			if counters != nil {
				counters.ReceivedTotal.Add(1)
			}
		}
		resetReadDeadline(conn, cfg.ReadTimeout)
		if err != nil {
			// Previously completed frames still commit before EOF/oversize/
			// read-error closes input. A partial EOF line matches ScanLines.
			if !flush() {
				return
			}
			if !errors.Is(err, io.EOF) {
				logListenerError(cfg.Name, remoteAddr, "scan", err)
			}
			return
		}
	}
}

func readBoundedRawLine(reader *bufio.Reader, limit int64) ([]byte, error) {
	var line []byte
	for {
		part, err := reader.ReadSlice('\n')
		if int64(len(line))+int64(len(part)) > limit {
			return nil, io.ErrShortBuffer
		}
		line = append(line, part...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err // Do not invent a complete frame after a read failure.
		}
		line = bytes.TrimSuffix(line, []byte{'\n'})
		line = bytes.TrimSuffix(line, []byte{'\r'})
		return line, err
	}
}
