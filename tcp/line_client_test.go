package tcp

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestLineClientPreservesFrameAndValidatesBoundedACK(t *testing.T) {
	const expected = "edge-v1 230557 session observation"
	for _, tc := range []struct {
		name, reply string
		valid       bool
	}{
		{"scoped", expected + "\n", true},
		{"legacy CRLF", " \tok\r\n", true},
		{"wrong session", "edge-v1 230557 another observation\n", false},
		{"legacy is not scoped", "ok\n", false},
		{"missing newline", expected, false},
		{"oversized", strings.Repeat("x", MaxClientACKBytes) + "\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientConn, server := net.Pipe()
			client := &LineClient{conn: clientConn, reader: bufio.NewReaderSize(clientConn, MaxClientACKBytes), Timeout: time.Second}
			defer client.Close()
			wire := []byte(`{"opaque":"original", "sequence":42}`)
			got := make(chan string, 1)
			go func() {
				defer server.Close()
				frame, _ := bufio.NewReader(server).ReadString('\n')
				got <- frame
				_, _ = io.WriteString(server, tc.reply)
			}()
			ack := expected
			if tc.name == "legacy CRLF" {
				ack = "ok"
			}
			err := client.Send(context.Background(), wire, ack)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%t err=%v", tc.valid, err)
			}
			if frame := <-got; frame != string(wire)+"\n" {
				t.Fatalf("frame changed: %q", frame)
			}
			if err != nil && client.conn != nil {
				t.Fatal("failed exchange retained connection")
			}
			if tc.name == "wrong session" && strings.Contains(err.Error(), "another") {
				t.Fatal("remote reply leaked through diagnostic")
			}
		})
	}
}

func TestLineClientCancellationInterruptsBlockedACK(t *testing.T) {
	clientConn, server := net.Pipe()
	defer server.Close()
	client := &LineClient{conn: clientConn, reader: bufio.NewReaderSize(clientConn, MaxClientACKBytes), Timeout: time.Hour}
	defer client.Close()
	received := make(chan struct{})
	go func() { _, _ = bufio.NewReader(server).ReadString('\n'); close(received) }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- client.Send(ctx, []byte(`{}`), "ok") }()
	<-received
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled ACK accepted")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for one-hour timeout")
	}
	if err := client.Send(ctx, []byte(`{}`), "ok"); err != context.Canceled {
		t.Fatalf("cancelled client attempted another frame: %v", err)
	}
}

func TestLineClientCancellationInterruptsBlockedWrite(t *testing.T) {
	clientConn, server := net.Pipe()
	defer server.Close()
	client := &LineClient{conn: clientConn, reader: bufio.NewReaderSize(clientConn, MaxClientACKBytes), Timeout: time.Hour}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := client.Send(ctx, []byte(`{}`), "ok"); err == nil {
		t.Fatalf("blocked write did not honor context deadline: %v", err)
	}
}

func TestLineClientLostACKAndReusedConnectionRecovery(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	frames := make(chan string, 3)
	go func() {
		defer close(frames)
		for i := 0; i < 3; i++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			frame, _ := bufio.NewReader(conn).ReadString('\n')
			frames <- frame
			if i != 0 {
				_, _ = io.WriteString(conn, "ok\n")
			}
			_ = conn.Close()
		}
	}()
	client := &LineClient{Endpoint: "tcp://" + listener.Addr().String(), Timeout: time.Second}
	defer client.Close()
	payload := []byte(`{"id":"unchanged"}`)
	if err := client.Send(context.Background(), payload, "ok"); err == nil {
		t.Fatal("lost ACK was successful")
	}
	for i := 0; i < 2; i++ {
		if err := client.Send(context.Background(), payload, "ok"); err != nil {
			t.Fatal(err)
		}
	}
	count := 0
	for frame := range frames {
		count++
		if frame != string(payload)+"\n" {
			t.Fatalf("retry changed payload: %q", frame)
		}
	}
	if count != 3 {
		t.Fatalf("frames=%d", count)
	}
}

type shortLineWrite struct {
	net.Conn
	zero bool
}

func (c shortLineWrite) Write(p []byte) (int, error) {
	if c.zero {
		return 0, nil
	}
	if len(p) > 3 {
		p = p[:3]
	}
	return c.Conn.Write(p)
}

func TestLineClientHandlesPartialAndZeroProgressWrites(t *testing.T) {
	for _, zero := range []bool{false, true} {
		clientConn, server := net.Pipe()
		client := &LineClient{conn: shortLineWrite{Conn: clientConn, zero: zero}, reader: bufio.NewReaderSize(clientConn, MaxClientACKBytes), Timeout: time.Second}
		done := make(chan string, 1)
		go func() {
			defer server.Close()
			frame, _ := bufio.NewReader(server).ReadString('\n')
			done <- frame
			_, _ = io.WriteString(server, "ok\n")
		}()
		payload := []byte(`{"long":"unchanged bytes"}`)
		err := client.Send(context.Background(), payload, "ok")
		_ = client.Close()
		got := <-done
		if zero && (err == nil || got != "") {
			t.Fatalf("zero write: %q %v", got, err)
		}
		if !zero && (err != nil || got != string(payload)+"\n") {
			t.Fatalf("partial write: %q %v", got, err)
		}
	}
}

func TestLineClientRejectsInvalidFramingBeforeDial(t *testing.T) {
	client := &LineClient{Endpoint: "invalid"}
	for _, tc := range []struct{ payload, ack string }{
		{"", "ok"}, {"{}\n{}", "ok"}, {"{}\r", "ok"}, {"{}", ""},
		{"{}", "ok\n"}, {"{}", strings.Repeat("a", MaxClientACKBytes)},
	} {
		if err := client.Send(context.Background(), []byte(tc.payload), tc.ack); err == nil || !strings.Contains(err.Error(), "invalid single-line") {
			t.Fatalf("invalid frame dialed: %v", err)
		}
	}
}
