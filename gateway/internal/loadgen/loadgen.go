// Package loadgen measures engine throughput and round-trip latency: K
// connections send a pipelined NewOrder/Cancel mix (open-loop at a target
// rate, or as fast as a bounded in-flight window allows) and time every
// request to its first response.
package loadgen

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Config describes one run.
type Config struct {
	Addr        string
	Conns       int
	Duration    time.Duration
	Warmup      time.Duration // excluded from the latency histogram
	Rate        float64       // total requests/s; 0 = unlimited (window-bound)
	Window      int           // max in-flight requests per connection
	CancelRatio float64       // share of requests that cancel a resting order
	Symbols     []Symbol
	Seed        uint64
	// OnSecond, if set, receives a per-second sample while the run lasts.
	OnSecond func(Second)
}

// Symbol is a symbol id and the price the generated orders cluster around.
type Symbol struct {
	ID  uint32
	Mid int64
}

// Second is a one-second sample of client and engine counters.
type Second struct {
	T                   int
	Sent, Recv, Fills   uint64
	Engine              wire.Stats
	EngineStatsReceived bool
}

// Result summarises a run.
type Result struct {
	Elapsed            time.Duration
	Sent, Responses    uint64
	Acks, Rejects      uint64
	Cancels, Fills     uint64
	RTT                *hist.Histogram
	Engine             []wire.Stats // one per second, from a STATS session
	CoordinatedOmitted bool         // rate mode measures from the intended send time
}

const ring = 1 << 20 // per-connection tag ring; far larger than any window

// conn is one load connection: a writer goroutine generates requests and
// the read goroutine times their responses.
type conn struct {
	client.NopHandler
	c          *client.Conn
	sentAt     []atomic.Int64  // by request tag
	cancelOf   []atomic.Uint64 // by order tag: tag of the Cancel sent for it
	filled     []atomic.Bool   // by order tag: fully filled, not worth cancelling
	tokens     chan struct{}   // in-flight window
	resting    chan resting    // acked orders available for cancelling
	lat        *hist.Histogram // read goroutine only
	recordFrom int64

	sent, recv, acks, rejects, cancels, fills atomic.Uint64
}

type resting struct {
	id, tag uint64
	sym     uint32
}

func (c *conn) done(tag uint64) {
	t := c.sentAt[tag%ring].Swap(0)
	if t == 0 {
		return
	}
	now := time.Now().UnixNano()
	if t >= c.recordFrom {
		c.lat.Record(uint64(max(now-t, 0)))
	}
	c.recv.Add(1)
	select {
	case <-c.tokens:
	default:
	}
}

func (c *conn) OnAck(m wire.Ack) {
	c.acks.Add(1)
	c.done(m.ClientTag)
	select {
	case c.resting <- resting{m.OrderID, m.ClientTag, m.Symbol}:
	default: // plenty to cancel already
	}
}

func (c *conn) OnReject(m wire.Reject) {
	c.rejects.Add(1)
	c.done(m.ClientTag)
}

func (c *conn) OnCancelled(m wire.Cancelled) {
	if m.Reason != wire.CancelUser {
		return
	}
	c.cancels.Add(1)
	if ct := c.cancelOf[m.ClientTag%ring].Swap(0); ct != 0 {
		c.done(ct)
	}
}

func (c *conn) OnFill(m wire.Fill) {
	c.fills.Add(1)
	if m.Leaves == 0 {
		c.filled[m.ClientTag%ring].Store(true)
	}
}

// Run executes the load test.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if cfg.Conns <= 0 || cfg.Window <= 0 || len(cfg.Symbols) == 0 {
		return nil, fmt.Errorf("loadgen: need conns, window and symbols")
	}
	start := time.Now()
	recordFrom := start.Add(cfg.Warmup).UnixNano()
	conns := make([]*conn, cfg.Conns)
	var serveWG sync.WaitGroup
	for i := range conns {
		c, err := client.Dial(ctx, cfg.Addr, wire.FlagCancelOnDisconnect)
		if err != nil {
			for _, p := range conns[:i] {
				p.c.Close()
			}
			return nil, err
		}
		lc := &conn{c: c, sentAt: make([]atomic.Int64, ring), cancelOf: make([]atomic.Uint64, ring),
			filled: make([]atomic.Bool, ring),
			tokens: make(chan struct{}, cfg.Window), resting: make(chan resting, 8192),
			lat: hist.New(), recordFrom: recordFrom}
		conns[i] = lc
		serveWG.Go(func() { _ = c.Serve(lc) })
	}

	// Engine-side view from a separate STATS session.
	var statsMu sync.Mutex
	var stats []wire.Stats
	statsConn, err := client.Dial(ctx, cfg.Addr, wire.FlagStats)
	if err == nil {
		serveWG.Go(func() {
			_ = statsConn.Serve(statsHandler(func(s wire.Stats) {
				statsMu.Lock()
				stats = append(stats, s)
				statsMu.Unlock()
			}))
		})
	}

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()
	var writers sync.WaitGroup
	for i, c := range conns {
		writers.Go(func() { c.write(runCtx, cfg, i, start) })
	}

	// Per-second samples.
	tick := time.NewTicker(time.Second)
	sec, lastSent, lastRecv, lastFills := 0, uint64(0), uint64(0), uint64(0)
loop:
	for {
		select {
		case <-runCtx.Done():
			break loop
		case <-tick.C:
			sec++
			s := Second{T: sec}
			for _, c := range conns {
				s.Sent += c.sent.Load()
				s.Recv += c.recv.Load()
				s.Fills += c.fills.Load()
			}
			s.Sent, s.Recv, s.Fills, lastSent, lastRecv, lastFills =
				s.Sent-lastSent, s.Recv-lastRecv, s.Fills-lastFills, s.Sent, s.Recv, s.Fills
			statsMu.Lock()
			if n := len(stats); n > 0 {
				s.Engine, s.EngineStatsReceived = stats[n-1], true
			}
			statsMu.Unlock()
			if cfg.OnSecond != nil {
				cfg.OnSecond(s)
			}
		}
	}
	tick.Stop()
	writers.Wait()
	elapsed := time.Since(start)

	// Let in-flight requests drain before tearing down.
	drain := time.Now().Add(2 * time.Second)
	for time.Now().Before(drain) {
		inflight := 0
		for _, c := range conns {
			inflight += len(c.tokens)
		}
		if inflight == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, c := range conns {
		c.c.Close()
	}
	if statsConn != nil {
		statsConn.Close()
	}
	serveWG.Wait()

	res := &Result{Elapsed: elapsed, RTT: hist.New(), CoordinatedOmitted: cfg.Rate > 0}
	for _, c := range conns {
		res.Sent += c.sent.Load()
		res.Responses += c.recv.Load()
		res.Acks += c.acks.Load()
		res.Rejects += c.rejects.Load()
		res.Cancels += c.cancels.Load()
		res.Fills += c.fills.Load()
		res.RTT.Merge(c.lat)
	}
	statsMu.Lock()
	res.Engine = stats
	statsMu.Unlock()
	return res, nil
}

// write generates this connection's requests until ctx ends.
func (c *conn) write(ctx context.Context, cfg Config, idx int, start time.Time) {
	r := rand.New(rand.NewPCG(cfg.Seed, uint64(idx)))
	var interval time.Duration
	if cfg.Rate > 0 {
		interval = time.Duration(float64(time.Second) * float64(cfg.Conns) / cfg.Rate)
	}
	next := start
	var tag uint64
	for ctx.Err() == nil {
		stamp := time.Now()
		if interval > 0 {
			// Open loop: requests are due on a fixed schedule; latency is
			// measured from when a request was due, not when it went out,
			// so a stall is charged to every request it delayed.
			if wait := time.Until(next); wait > 0 {
				// Timer sleeps overshoot by up to ~1ms, which an open-loop
				// test would charge as latency: sleep coarsely, spin finely.
				if wait > 2*time.Millisecond {
					time.Sleep(wait - 1500*time.Microsecond)
				} else {
					runtime.Gosched()
				}
				continue
			}
			stamp = next
			next = next.Add(interval)
		}
		select {
		case c.tokens <- struct{}{}:
		case <-ctx.Done():
			return
		}
		tag++
		var err error
		cancelNow := false
		var victim resting
		if len(c.resting) > 4096 || r.Float64() < cfg.CancelRatio {
		pick:
			for {
				select {
				case victim = <-c.resting:
					if c.filled[victim.tag%ring].Swap(false) {
						continue // traded away since its Ack
					}
					cancelNow = true
				default:
				}
				break pick
			}
		}
		if cancelNow {
			c.cancelOf[victim.tag%ring].Store(tag)
			c.sentAt[tag%ring].Store(stamp.UnixNano())
			err = c.c.Cancel(wire.Cancel{ClientTag: tag, OrderID: victim.id, Symbol: victim.sym})
		} else {
			s := cfg.Symbols[r.IntN(len(cfg.Symbols))]
			side := wire.Side(r.IntN(2))
			// Mostly passive prices with ~1 in 8 crossing the spread.
			off := int64(r.IntN(40)) - 5
			price := s.Mid - off
			if side == wire.Sell {
				price = s.Mid + off
			}
			c.filled[tag%ring].Store(false)
			c.sentAt[tag%ring].Store(stamp.UnixNano())
			err = c.c.NewOrder(wire.NewOrder{ClientTag: tag, Price: price, Qty: uint64(1 + r.IntN(100)),
				Symbol: s.ID, Side: side})
		}
		if err != nil {
			c.sentAt[tag%ring].Store(0)
			<-c.tokens
			if err == client.ErrBackpressure {
				time.Sleep(50 * time.Microsecond)
				continue
			}
			return
		}
		c.sent.Add(1)
	}
}

type statsHandler func(wire.Stats)

func (statsHandler) OnHelloAck(wire.HelloAck)       {}
func (statsHandler) OnAck(wire.Ack)                 {}
func (statsHandler) OnReject(wire.Reject)           {}
func (statsHandler) OnFill(wire.Fill)               {}
func (statsHandler) OnCancelled(wire.Cancelled)     {}
func (statsHandler) OnModified(wire.Modified)       {}
func (statsHandler) OnTrade(wire.Trade)             {}
func (statsHandler) OnBookLevel(wire.BookLevel)     {}
func (statsHandler) OnSnapshotEnd(wire.SnapshotEnd) {}
func (f statsHandler) OnStats(s wire.Stats)         { f(s) }
