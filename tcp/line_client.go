package tcp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"time"
)

const MaxClientACKBytes = 256

// LineClient sends one immutable frame at a time and waits for its expected
// acknowledgement. It does not own persistence, protocol encoding or retries
// after uncertain delivery. Callers must supply idempotent frames and retain
// them until Send succeeds. A stale reused socket gets one immediate retry.
//
// A client has one goroutine owner. Configure fields before the first Send;
// cancel and join that owner before Close or reconfiguration. Payload size and
// destination authorization belong to the calling codec/application.
type LineClient struct {
	Endpoint string
	Timeout  time.Duration
	conn     net.Conn
	reader   *bufio.Reader
}

func (c *LineClient) Send(ctx context.Context, payload []byte, expectedACK string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(payload) == 0 || bytes.ContainsAny(payload, "\r\n") || expectedACK == "" ||
		strings.TrimSpace(expectedACK) != expectedACK || strings.ContainsAny(expectedACK, "\r\n") || len(expectedACK) >= MaxClientACKBytes {
		return errors.New("invalid single-line payload or acknowledgement expectation")
	}
	reused := c.conn != nil
	err := c.sendOnce(ctx, payload, expectedACK)
	if err != nil && reused && staleClientConnection(err) && ctx.Err() == nil {
		_ = c.Close()
		return c.sendOnce(ctx, payload, expectedACK)
	}
	return err
}

func (c *LineClient) sendOnce(ctx context.Context, payload []byte, expectedACK string) error {
	if err := c.ensureConn(ctx); err != nil {
		return err
	}
	conn := c.conn
	cancelDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		_ = conn.SetDeadline(time.Now())
	})
	defer func() {
		if !stop() {
			<-cancelDone
		}
	}()
	deadline := time.Now().Add(c.timeout())
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		_ = c.Close()
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = c.Close()
		return err
	}
	frame := append(append(make([]byte, 0, len(payload)+1), payload...), '\n')
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			_ = c.Close()
			return err
		}
		if n == 0 {
			_ = c.Close()
			return errors.New("tcp write made no progress")
		}
		frame = frame[n:]
	}
	ack, err := c.reader.ReadSlice('\n')
	if err != nil {
		_ = c.Close()
		if errors.Is(err, bufio.ErrBufferFull) {
			return fmt.Errorf("ack exceeds %d bytes", MaxClientACKBytes)
		}
		return err
	}
	if strings.TrimSpace(string(ack)) != expectedACK {
		_ = c.Close()
		// The remote peer may reply with unrelated/sensitive content. Do not
		// propagate that raw body into application logs or UI diagnostics.
		return errors.New("unexpected acknowledgement")
	}
	return nil
}

func staleClientConnection(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)
}

func (c *LineClient) Close() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	c.reader = nil
	return err
}

func (c *LineClient) ensureConn(ctx context.Context) error {
	if c.conn != nil {
		return nil
	}
	dialer := net.Dialer{Timeout: c.timeout()}
	conn, err := dialer.DialContext(ctx, "tcp", strings.TrimPrefix(c.Endpoint, "tcp://"))
	if err != nil {
		return err
	}
	c.conn = conn
	c.reader = bufio.NewReaderSize(conn, MaxClientACKBytes)
	return nil
}

func (c *LineClient) timeout() time.Duration {
	if c.Timeout <= 0 {
		return 2 * time.Second
	}
	return c.Timeout
}
