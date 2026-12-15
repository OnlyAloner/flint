// Package client implements an engine session over the Flint wire protocol:
// dial, Hello handshake, a coalescing writer, typed event callbacks and a
// reconnecting Session.
package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Errors returned by the send methods.
var (
	ErrClosed       = errors.New("client: connection closed")
	ErrNotConnected = errors.New("client: not connected to the engine")
	ErrBackpressure = errors.New("client: write buffer full")
)

// Handler receives engine events. Callbacks run on the connection's read
// goroutine, one at a time and in wire order; they must not block for long.
// Messages are passed by value so that dispatch does not allocate.
// Embed NopHandler to implement only the callbacks you need.
type Handler interface {
	OnHelloAck(wire.HelloAck)
	OnAck(wire.Ack)
	OnReject(wire.Reject)
	OnFill(wire.Fill)
	OnCancelled(wire.Cancelled)
	OnModified(wire.Modified)
	OnTrade(wire.Trade)
	OnBookLevel(wire.BookLevel)
	OnSnapshotEnd(wire.SnapshotEnd)
	OnStats(wire.Stats)
}

// NopHandler ignores every event.
type NopHandler struct{}

func (NopHandler) OnHelloAck(wire.HelloAck)       {}
func (NopHandler) OnAck(wire.Ack)                 {}
func (NopHandler) OnReject(wire.Reject)           {}
func (NopHandler) OnFill(wire.Fill)               {}
func (NopHandler) OnCancelled(wire.Cancelled)     {}
func (NopHandler) OnModified(wire.Modified)       {}
func (NopHandler) OnTrade(wire.Trade)             {}
func (NopHandler) OnBookLevel(wire.BookLevel)     {}
func (NopHandler) OnSnapshotEnd(wire.SnapshotEnd) {}
func (NopHandler) OnStats(wire.Stats)             {}

// maxPending bounds the bytes queued for the socket. A producer that outruns
// the engine gets ErrBackpressure instead of unbounded memory growth.
const maxPending = 4 << 20

// Conn is a single engine connection. Send methods are safe for concurrent
// use; frames from concurrent senders are coalesced into large writes by a
// dedicated flusher goroutine, so a burst of N orders costs ~1 syscall.
type Conn struct {
	nc       net.Conn
	rd       *wire.Reader
	helloAck wire.HelloAck

	mu      sync.Mutex
	pending []byte // frames waiting for the flusher
	spare   []byte // Flush's second buffer
	err     error  // first write error; sticky
	wake    chan struct{}
	done    chan struct{}
	once    sync.Once
	manual  atomic.Bool // sends only queue; the owner calls Flush
	// coalesce: when the read buffer runs dry, wait this long before the
	// next read(2) so it returns many frames at once. For consumers that
	// act in ticks anyway; 0 = read as soon as data arrives.
	coalesce atomic.Int64
}

// SetReadCoalesce sets the read coalescing delay (see Conn.coalesce).
func (c *Conn) SetReadCoalesce(d time.Duration) { c.coalesce.Store(int64(d)) }

// Dial connects to the engine and performs the Hello handshake. Events that
// arrive after HelloAck (e.g. the book snapshot) are left for Serve.
func Dial(ctx context.Context, addr string, flags uint32) (*Conn, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c, err := handshake(ctx, nc, flags)
	if err != nil {
		nc.Close()
		return nil, err
	}
	return c, nil
}

func handshake(ctx context.Context, nc net.Conn, flags uint32) (*Conn, error) {
	deadline := time.Now().Add(5 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = nc.SetDeadline(deadline)
	hello := wire.Hello{Flags: flags}
	if _, err := nc.Write(hello.AppendTo(nil)); err != nil {
		return nil, fmt.Errorf("send Hello: %w", err)
	}
	c := &Conn{
		nc:   nc,
		rd:   wire.NewReader(nc, 0),
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	for {
		f, err := c.rd.Next()
		if err != nil {
			return nil, fmt.Errorf("await HelloAck: %w", err)
		}
		switch wire.TypeOf(f) {
		case wire.TypeHelloAck:
			if err := c.helloAck.Decode(f); err != nil {
				return nil, err
			}
			_ = nc.SetDeadline(time.Time{})
			go c.flushLoop()
			return c, nil
		case wire.TypeReject:
			var r wire.Reject
			_ = r.Decode(f)
			return nil, fmt.Errorf("hello rejected: %v", r.Reason)
		}
		// Anything else before HelloAck is unexpected but harmless: skip it.
	}
}

// HelloAck returns the engine's answer to our Hello.
func (c *Conn) HelloAck() wire.HelloAck { return c.helloAck }

// LocalAddr returns the local socket address.
func (c *Conn) LocalAddr() net.Addr { return c.nc.LocalAddr() }

// Serve reads frames until the connection fails and dispatches them to h.
// It always returns a non-nil error and closes the connection.
func (c *Conn) Serve(h Handler) error {
	err := c.serve(h)
	c.Close()
	return err
}

func (c *Conn) serve(h Handler) error {
	for {
		if d := c.coalesce.Load(); d > 0 && c.rd.Buffered() < 8 {
			time.Sleep(time.Duration(d))
		}
		f, err := c.rd.Next()
		if err != nil {
			return err
		}
		if err := Dispatch(f, h); err != nil {
			return err
		}
	}
}

// Dispatch decodes one frame and calls the matching Handler method. Unknown
// message types are skipped, as the protocol requires. It does not allocate.
func Dispatch(f []byte, h Handler) error {
	var err error
	switch wire.TypeOf(f) {
	case wire.TypeAck:
		var m wire.Ack
		if err = m.Decode(f); err == nil {
			h.OnAck(m)
		}
	case wire.TypeFill:
		var m wire.Fill
		if err = m.Decode(f); err == nil {
			h.OnFill(m)
		}
	case wire.TypeBookLevel:
		var m wire.BookLevel
		if err = m.Decode(f); err == nil {
			h.OnBookLevel(m)
		}
	case wire.TypeTrade:
		var m wire.Trade
		if err = m.Decode(f); err == nil {
			h.OnTrade(m)
		}
	case wire.TypeCancelled:
		var m wire.Cancelled
		if err = m.Decode(f); err == nil {
			h.OnCancelled(m)
		}
	case wire.TypeModified:
		var m wire.Modified
		if err = m.Decode(f); err == nil {
			h.OnModified(m)
		}
	case wire.TypeReject:
		var m wire.Reject
		if err = m.Decode(f); err == nil {
			h.OnReject(m)
		}
	case wire.TypeStats:
		var m wire.Stats
		if err = m.Decode(f); err == nil {
			h.OnStats(m)
		}
	case wire.TypeSnapshotEnd:
		var m wire.SnapshotEnd
		if err = m.Decode(f); err == nil {
			h.OnSnapshotEnd(m)
		}
	case wire.TypeHelloAck:
		var m wire.HelloAck
		if err = m.Decode(f); err == nil {
			h.OnHelloAck(m)
		}
	}
	return err
}

// NewOrder queues a NewOrder frame.
func (c *Conn) NewOrder(m wire.NewOrder) error {
	c.mu.Lock()
	if err := c.admit(); err != nil {
		c.mu.Unlock()
		return err
	}
	c.pending = m.AppendTo(c.pending)
	c.mu.Unlock()
	c.kick()
	return nil
}

// Cancel queues a Cancel frame.
func (c *Conn) Cancel(m wire.Cancel) error {
	c.mu.Lock()
	if err := c.admit(); err != nil {
		c.mu.Unlock()
		return err
	}
	c.pending = m.AppendTo(c.pending)
	c.mu.Unlock()
	c.kick()
	return nil
}

// Modify queues a Modify frame.
func (c *Conn) Modify(m wire.Modify) error {
	c.mu.Lock()
	if err := c.admit(); err != nil {
		c.mu.Unlock()
		return err
	}
	c.pending = m.AppendTo(c.pending)
	c.mu.Unlock()
	c.kick()
	return nil
}

// admit must be called with c.mu held.
func (c *Conn) admit() error {
	if c.err != nil {
		return c.err
	}
	if len(c.pending) > maxPending {
		return ErrBackpressure
	}
	return nil
}

func (c *Conn) kick() {
	if c.manual.Load() {
		return
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// SetManualFlush switches the connection to caller-driven writes: sends
// only queue frames and nothing reaches the socket until Flush. An agent that
// acts in ticks then pays one write(2) per tick instead of waking the flusher
// goroutine for every frame.
func (c *Conn) SetManualFlush(on bool) { c.manual.Store(on) }

// Flush writes every queued frame now, on the caller's goroutine.
func (c *Conn) Flush() error {
	c.mu.Lock()
	if c.err != nil || len(c.pending) == 0 {
		err := c.err
		c.mu.Unlock()
		return err
	}
	out := c.pending
	c.pending = c.spare[:0]
	c.mu.Unlock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := c.nc.Write(out)
	c.mu.Lock()
	c.spare = out
	if err != nil && c.err == nil {
		c.err = fmt.Errorf("client: write: %w", err)
	}
	err = c.err
	c.mu.Unlock()
	if err != nil {
		c.nc.Close() // unblocks Serve
	}
	return err
}

// flushLoop swaps the pending buffer out under the lock and writes it
// without holding the lock, so senders never wait on the socket.
func (c *Conn) flushLoop() {
	var out []byte
	for {
		select {
		case <-c.done:
			return
		case <-c.wake:
		}
		c.mu.Lock()
		out, c.pending = c.pending, out[:0]
		c.mu.Unlock()
		if len(out) == 0 {
			continue
		}
		_ = c.nc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := c.nc.Write(out); err != nil {
			c.mu.Lock()
			if c.err == nil {
				c.err = fmt.Errorf("client: write: %w", err)
			}
			c.mu.Unlock()
			c.nc.Close() // unblocks Serve
			return
		}
	}
}

// Close closes the connection. Pending frames that were not yet written are
// dropped. Close is idempotent.
func (c *Conn) Close() error {
	var err error
	c.once.Do(func() {
		c.mu.Lock()
		if c.err == nil {
			c.err = ErrClosed
		}
		c.mu.Unlock()
		close(c.done)
		err = c.nc.Close()
	})
	return err
}
