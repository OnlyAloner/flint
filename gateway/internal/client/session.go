package client

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Config configures a reconnecting Session.
type Config struct {
	Addr         string
	Flags        uint32        // Hello flags (wire.Flag*)
	DialTimeout  time.Duration // per attempt; default 3s
	MinBackoff   time.Duration // default 100ms
	MaxBackoff   time.Duration // default 5s
	Logger       *slog.Logger  // default slog.Default()
	ManualFlush  bool          // see Conn.SetManualFlush; call Session.Flush
	ReadCoalesce time.Duration // see Conn.SetReadCoalesce
}

// Lifecycle is optionally implemented by a Handler that wants to know when
// the session connects and disconnects. OnConnect runs on the read goroutine
// before any event of the new connection is dispatched.
type Lifecycle interface {
	OnConnect(c *Conn)
	OnDisconnect(err error)
}

// Session keeps one logical engine session alive across TCP failures:
// it redials with jittered exponential backoff and re-sends Hello. Orders
// are not replayed; with FlagCancelOnDisconnect the engine cancels them.
type Session struct {
	cfg        Config
	h          Handler
	conn       atomic.Pointer[Conn]
	reconnects atomic.Uint64
	connected  atomic.Bool
}

// NewSession returns a Session; call Run to start it.
func NewSession(cfg Config, h Handler) *Session {
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 3 * time.Second
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = max(5*time.Second, cfg.MinBackoff)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Session{cfg: cfg, h: h}
}

// Run connects and serves until ctx is cancelled. It returns ctx.Err().
func (s *Session) Run(ctx context.Context) error {
	backoff := s.cfg.MinBackoff
	first := true
	for {
		dctx, cancel := context.WithTimeout(ctx, s.cfg.DialTimeout)
		c, err := Dial(dctx, s.cfg.Addr, s.cfg.Flags)
		cancel()
		if err == nil {
			if !first {
				s.reconnects.Add(1)
			}
			first = false
			started := time.Now()
			err = s.serve(ctx, c)
			if time.Since(started) > 10*time.Second {
				backoff = s.cfg.MinBackoff // it was a healthy connection
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.cfg.Logger.Warn("engine session down", "addr", s.cfg.Addr, "err", err, "retry_in", backoff)
		// Full jitter avoids reconnect storms when many sessions drop at once.
		sleep := backoff/2 + rand.N(backoff/2+1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sleep):
		}
		backoff = min(2*backoff, s.cfg.MaxBackoff)
	}
}

func (s *Session) serve(ctx context.Context, c *Conn) error {
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()

	c.SetManualFlush(s.cfg.ManualFlush)
	c.SetReadCoalesce(s.cfg.ReadCoalesce)
	lc, _ := s.h.(Lifecycle)
	ack := c.HelloAck()
	s.cfg.Logger.Info("engine session up", "addr", s.cfg.Addr, "session", ack.SessionID,
		"symbols", ack.SymbolCount, "max_price", ack.MaxPriceTicks)
	if lc != nil {
		lc.OnConnect(c)
	}
	s.h.OnHelloAck(ack)
	s.conn.Store(c)
	s.connected.Store(true)

	err := c.Serve(s.h)

	s.connected.Store(false)
	s.conn.CompareAndSwap(c, nil)
	if lc != nil {
		lc.OnDisconnect(err)
	}
	return err
}

// Conn returns the live connection, or nil while disconnected.
func (s *Session) Conn() *Conn { return s.conn.Load() }

// Connected reports whether a live connection exists.
func (s *Session) Connected() bool { return s.connected.Load() }

// Reconnects returns how many times the session re-established a connection.
func (s *Session) Reconnects() uint64 { return s.reconnects.Load() }

// NewOrder sends on the live connection or returns ErrNotConnected.
func (s *Session) NewOrder(m wire.NewOrder) error {
	if c := s.conn.Load(); c != nil {
		return translate(c.NewOrder(m))
	}
	return ErrNotConnected
}

// Cancel sends on the live connection or returns ErrNotConnected.
func (s *Session) Cancel(m wire.Cancel) error {
	if c := s.conn.Load(); c != nil {
		return translate(c.Cancel(m))
	}
	return ErrNotConnected
}

// Flush writes queued frames of the live connection (ManualFlush mode).
func (s *Session) Flush() error {
	if c := s.conn.Load(); c != nil {
		return c.Flush()
	}
	return ErrNotConnected
}

// Modify sends on the live connection or returns ErrNotConnected.
func (s *Session) Modify(m wire.Modify) error {
	if c := s.conn.Load(); c != nil {
		return translate(c.Modify(m))
	}
	return ErrNotConnected
}

func translate(err error) error {
	if err != nil && !errors.Is(err, ErrBackpressure) {
		return ErrNotConnected
	}
	return err
}
