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
)

func TestRawFramesSurviveEveryTCPBoundary(t *testing.T) {
	frames := []string{`{"RTC":"23:59:59.999","EPC":"000001"}`, `{"cmd":"act","param":"inventory"}`}
	for _, stream := range []bool{false, true} {
		wire := strings.Join(frames, "\n") + "\n"
		for split := 1; split < len(wire); split++ {
			t.Run(fmt.Sprintf("stream=%t/split=%d", stream, split), func(t *testing.T) {
				var got []string
				client, done := rawTestConnection(t, stream, 1024, func(_ context.Context, frame []byte) error {
					got = append(got, string(frame))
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
				if !reflect.DeepEqual(got, frames) {
					t.Fatalf("got %q, want %q", got, frames)
				}
			})
		}
	}
}

func TestRawNDJSONPreservesMalformedFrameForApplicationDiagnostics(t *testing.T) {
	var got []string
	client, done := rawTestConnection(t, false, 1024, func(_ context.Context, frame []byte) error {
		got = append(got, string(frame))
		return nil
	})
	_, err := io.WriteString(client, "  {broken}  \n{\"RTC\":\"12:00:00\"}\n")
	if err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	awaitRawDone(t, done)
	if len(got) != 2 || got[0] != "  {broken}  " {
		t.Fatalf("frames: %q", got)
	}
}

func TestRawPersistenceFailureClosesWithoutACKOrNextCapture(t *testing.T) {
	calls := 0
	client, done := rawTestConnection(t, false, 1024, func(context.Context, []byte) error {
		calls++
		return errors.New("disk full")
	})
	_, _ = io.WriteString(client, "{\"RTC\":\"12:00:00\"}\n{\"RTC\":\"12:00:01\"}\n")
	awaitRawDone(t, done)
	var ack [1]byte
	if n, err := client.Read(ack[:]); n != 0 || err == nil {
		t.Fatalf("unexpected ACK: %q %v", ack[:n], err)
	}
	if calls != 1 {
		t.Fatalf("captured %d frames after persistence failure", calls)
	}
}

func TestRawOversizedFramesAreNotDelivered(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, limit := range []int64{128, 8192} {
			t.Run(fmt.Sprintf("%t/%d", stream, limit), func(t *testing.T) {
				calls := 0
				client, done := rawTestConnection(t, stream, limit, func(context.Context, []byte) error { calls++; return nil })
				_, _ = io.WriteString(client, `{"RTC":"`+strings.Repeat("0", int(limit)+1)+`"}`+"\n")
				awaitRawDone(t, done)
				if calls != 0 {
					t.Fatal("oversized frame escaped the bound")
				}
			})
		}
	}
}

func TestRawCancellationReachesBlockedCapture(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client := net.Pipe()
	defer client.Close()
	entered := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		HandleConnWithContext(ctx, server, ListenerConfig{
			AckMode:      AckModeNone,
			FrameHandler: func(ctx context.Context, _ []byte) error { close(entered); <-ctx.Done(); return ctx.Err() },
		}, nil)
	}()
	_, _ = io.WriteString(client, "{}\n")
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("capture not reached")
	}
	cancel()
	awaitRawDone(t, done)
}

func TestRawConfigurationRejectsInventedACKAndMixedInput(t *testing.T) {
	handler := func(context.Context, []byte) error { return nil }
	for _, cfg := range []ListenerConfig{
		{FrameHandler: handler, AckMode: AckModeID},
		{FrameHandler: handler, AckMode: AckModeOK},
		{FrameHandler: handler, AckMode: AckModeNone, Adapter: FeibotAdapter{}},
		{FrameJSONStream: true},
	} {
		if err := ServeListener(context.Background(), cfg, nil); err == nil {
			t.Fatal("invalid configuration accepted")
		}
	}
}

func rawTestConnection(t *testing.T, stream bool, limit int64, handler func(context.Context, []byte) error) (net.Conn, <-chan struct{}) {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	_ = client.SetDeadline(time.Now().Add(3 * time.Second))
	done := make(chan struct{})
	go func() {
		defer close(done)
		HandleConnWithContext(context.Background(), server, ListenerConfig{
			Name: "raw-test", AckMode: AckModeNone, FrameHandler: handler,
			FrameJSONStream: stream, MaxLineLenBytes: limit,
		}, nil)
	}()
	return client, done
}

func awaitRawDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("raw connection did not stop")
	}
}
