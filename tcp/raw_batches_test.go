package tcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitlab.com/fightmaster1/rfid-core/telemetry"
)

func batchTestConnection(t *testing.T, limit int64, handler func(context.Context, [][]byte) error) (net.Conn, <-chan struct{}, *telemetry.Registry) {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	_ = client.SetDeadline(time.Now().Add(3 * time.Second))
	metrics := telemetry.NewRegistry()
	done := make(chan struct{})
	go func() {
		defer close(done)
		HandleConnWithContext(context.Background(), server, ListenerConfig{Name: "batch-test", AckMode: AckModeNone,
			FrameBatchHandler: handler, MaxLineLenBytes: limit, Metrics: metrics}, nil)
	}()
	return client, done, metrics
}

func TestRawBatchesPreserveEveryBoundaryWhitespaceAndFinalEOFLine(t *testing.T) {
	wire := " \n  {broken}  \r\n{\"RTC\":\"23:59:59.999\"}\n{\"cmd\":\"act\"}"
	want := []string{"  {broken}  ", `{"RTC":"23:59:59.999"}`, `{"cmd":"act"}`}
	for split := 1; split < len(wire); split++ {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			var got []string
			client, done, metrics := batchTestConnection(t, 1024, func(_ context.Context, frames [][]byte) error {
				for _, frame := range frames {
					got = append(got, string(frame))
				}
				return nil
			})
			if _, err := io.WriteString(client, wire[:split]); err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(client, wire[split:]); err != nil {
				t.Fatal(err)
			}
			_ = client.Close()
			awaitRawDone(t, done)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %q want %q", got, want)
			}
			counters := metrics.Listener("batch-test")
			if counters.ReceivedTotal.Load() != 3 || counters.PublishSuccessTotal.Load() != 3 || counters.AckSuccessTotal.Load() != 0 {
				t.Fatal("frame metrics or no-ACK semantics changed")
			}
		})
	}
}

func TestRawBatchFlushesBeforeWaitingForPartialOrSparseInput(t *testing.T) {
	got := make(chan string, 2)
	client, done, _ := batchTestConnection(t, 1024, func(_ context.Context, frames [][]byte) error {
		for _, frame := range frames {
			got <- string(frame)
		}
		return nil
	})
	if _, err := io.WriteString(client, "first\npar"); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-got:
		if frame != "first" {
			t.Fatal(frame)
		}
	case <-time.After(time.Second):
		t.Fatal("complete frame waited for incomplete next line")
	}
	if _, err := io.WriteString(client, "tial\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-got:
		if frame != "partial" {
			t.Fatal(frame)
		}
	case <-time.After(time.Second):
		t.Fatal("single frame waited for more input")
	}
	_ = client.Close()
	awaitRawDone(t, done)
}

func TestRawBatchBoundedAndFailureStopsWithoutACK(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			calls, frames := 0, 0
			client, done, metrics := batchTestConnection(t, 1024, func(_ context.Context, batch [][]byte) error {
				calls++
				if len(batch) > maxRawBatchFrames || len(batch) == 0 {
					t.Errorf("unbounded or empty batch: %d", len(batch))
				}
				frames += len(batch)
				if fail {
					return errors.New("synthetic disk failure")
				}
				return nil
			})
			_, _ = io.WriteString(client, strings.Repeat("{}\n", 217))
			if !fail {
				_ = client.Close()
			}
			awaitRawDone(t, done)
			counters := metrics.Listener("batch-test")
			if fail {
				var ack [1]byte
				if n, err := client.Read(ack[:]); n != 0 || err == nil || calls != 1 || counters.PublishSuccessTotal.Load() != 0 || counters.PublishFailuresTotal.Load() != int64(frames) {
					t.Fatal("failed batch was ACKed or followed by another capture")
				}
			} else if frames != 217 || calls < 3 {
				t.Fatalf("lost frames/bound: frames=%d calls=%d", frames, calls)
			}
		})
	}
}

func TestRawBatchOversizeDoesNotDiscardEarlierCompleteFrames(t *testing.T) {
	var got []string
	client, done, _ := batchTestConnection(t, 128, func(_ context.Context, frames [][]byte) error {
		for _, frame := range frames {
			got = append(got, string(frame))
		}
		return nil
	})
	_, _ = io.WriteString(client, "{}\n"+strings.Repeat("x", 129)+"\n{}\n")
	awaitRawDone(t, done)
	if !reflect.DeepEqual(got, []string{"{}"}) {
		t.Fatalf("oversize changed prior/following captures: %q", got)
	}
}

func TestRawBatchFrameAcrossReaderBufferRemainsBounded(t *testing.T) {
	frame := strings.Repeat("x", 70000)
	for _, limit := range []int64{65000, 80000} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			var got []string
			client, done, _ := batchTestConnection(t, limit, func(_ context.Context, frames [][]byte) error {
				for _, raw := range frames {
					got = append(got, string(raw))
				}
				return nil
			})
			_, _ = io.WriteString(client, frame+"\n")
			_ = client.Close()
			awaitRawDone(t, done)
			if limit < int64(len(frame)) {
				if len(got) != 0 {
					t.Fatal("oversized multi-buffer frame was captured")
				}
			} else if !reflect.DeepEqual(got, []string{frame}) {
				t.Fatal("valid multi-buffer frame was changed or lost")
			}
		})
	}
}

func TestRawBatchCancellationReachesBlockedAtomicCapture(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client := net.Pipe()
	defer client.Close()
	entered, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		HandleConnWithContext(ctx, server, ListenerConfig{AckMode: AckModeNone,
			FrameBatchHandler: func(ctx context.Context, _ [][]byte) error { close(entered); <-ctx.Done(); return ctx.Err() }}, nil)
	}()
	_, _ = io.WriteString(client, "{}\n{}\n")
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("batch capture not reached")
	}
	cancel()
	awaitRawDone(t, done)
}

func TestRawBatchRejectsMixedModesAndInventedACK(t *testing.T) {
	handler := func(context.Context, [][]byte) error { return nil }
	for _, cfg := range []ListenerConfig{
		{FrameBatchHandler: handler, AckMode: AckModeID},
		{FrameBatchHandler: handler, AckMode: AckModeOK},
		{FrameBatchHandler: handler, AckMode: AckModeNone, Adapter: FeibotAdapter{}},
		{FrameBatchHandler: handler, AckMode: AckModeNone, FrameJSONStream: true},
		{FrameBatchHandler: handler, AckMode: AckModeNone, FrameHandler: func(context.Context, []byte) error { return nil }},
	} {
		if err := ServeListener(context.Background(), cfg, nil); err == nil {
			t.Fatal("invalid batch configuration accepted")
		}
	}
}
